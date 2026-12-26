"""
stark/execution_guard.py - STARK v2 실행 레이어 (룰 기반 안전장치 + KIS 실주문 집행)

dashboard/main.py의 jarvis_signal(구 6081행)에서 두 부분을 이관했다:
1. precheck(): AI 판단 호출 "전에" 먼저 거르는 안전장치 — 당일 잔고없음 매도 억제
   (구 6106~6112행), 당일 2회 이상 손절 시 신규 매수 차단(구 6114~6129행). AI를 부르기 전에
   차단해서 불필요한 LLM 호출 비용을 막는 최적화를 그대로 유지한다.
2. execute(): stark/decision_engine.decide()가 EXECUTE/EXECUTE_SMALL로 판단한 신호를
   실제 KIS 주문으로 집행 + 매매기록/텔레그램 보고(구 6263~6407행 중 주식 경로만).
   코인(crypto_trader) 경로는 STARK_PLAN상 폐기 예정이라 이 모듈로 옮기지 않고
   dashboard/main.py의 jarvis_signal에 그대로 남겨둔다.

STARK_PLAN 4번 원칙("판단(AI)과 실행(룰)을 코드 레벨로 분리")의 실행 절반 — 이 모듈은
LLM을 호출하지 않는다. execute()는 decision_engine이 이미 내린 판단(decision dict)을
그대로 신뢰하고 집행만 담당한다.
"""
import asyncio
import json
import logging
import os
import re
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Optional

from common.config import config
from common.fill_recording import partial_fill_note, resolve_fill_price, resolve_filled_quantity
from common.overfill_alert import overfill_fill_extra, report_overfill
from common.decision_fill_link import link_fill
from common.late_fill_tracker import register_partial_fill
from common.market_calendar import is_trading_day
from common.position_sizing import compute_projected_weight_pct, max_qty_within_cap
from common import protective_rules

logger = logging.getLogger("stark.execution_guard")

KST = timezone(timedelta(hours=9))

# 악재성 공시 키워드 — 매칭되면 투자경고 종목 차단과 동일한 수준으로 신규·추가매수를
# 기계적으로 차단한다(AI 판단에 맡기지 않음). 조정이 필요하면 이 목록만 고치면 된다.
BAD_DISCLOSURE_KEYWORDS = [
    "관리종목 지정",
    "상장폐지",
    "감사의견 거절",
    "감사의견 한정",
    "횡령",
    "배임",
    "불성실공시",
    "거래정지",
]


class AsyncRLock:
    """비동기 재진입 가능 Lock. 동일 태스크 내 중첩 진입을 허용하고 다른 태스크는 대기시킨다."""
    def __init__(self):
        self._lock = asyncio.Lock()
        self._owner: Optional[asyncio.Task] = None
        self._count = 0

    async def acquire(self, timeout: Optional[float] = None) -> bool:
        """timeout(초) 안에 못 얻으면 False를 반환한다(None이면 무제한 대기).

        타임아웃 래핑은 내부 asyncio.Lock().acquire()만 감싼다 — asyncio.wait_for()는
        코루틴을 받으면 내부적으로 새 Task로 스케줄링하므로, 이 메서드 전체를 wait_for로
        감싸면 current_task()가 바깥 태스크가 아닌 wait_for가 만든 임시 태스크를 가리키게
        되어 owner가 잘못 기록되고(릴리스 시 "Cannot release un-acquired lock") 터진다.
        asyncio.Lock 자체는 소유자 개념이 없어 내부 acquire만 감싸는 건 안전하다."""
        me = asyncio.current_task()
        if self._owner == me:
            self._count += 1
            return True
        if timeout is None:
            await self._lock.acquire()
        else:
            try:
                await asyncio.wait_for(self._lock.acquire(), timeout=timeout)
            except asyncio.TimeoutError:
                return False
        self._owner = me
        self._count = 1
        return True

    async def release(self) -> None:
        me = asyncio.current_task()
        if self._owner != me:
            raise RuntimeError("Cannot release un-acquired lock")
        self._count -= 1
        if self._count == 0:
            self._owner = None
            self._lock.release()

    async def __aenter__(self):
        await self.acquire()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.release()


_buy_lock: Optional[AsyncRLock] = None


def get_buy_lock() -> AsyncRLock:
    global _buy_lock
    if _buy_lock is None:
        _buy_lock = AsyncRLock()
    return _buy_lock


def reset_buy_lock() -> None:
    """테스트 또는 이벤트루프 격리용 lock 리셋"""
    global _buy_lock
    _buy_lock = None


class BuyLockTimeout(Exception):
    """매수 락 획득 대기 시간 초과 — 다른 매수가 이미 처리 중이니 호출부는 주문을 보류해야
    한다([AT] fix/buy-lock-chat-path)."""


# 채팅 직접매수·제안 승인 매수가 락 획득을 무한정 기다리지 않도록 두는 상한(초). KIS 주문
# 타임아웃(10s) + 토큰 만료 시 강제 재발급 후 1회 재시도(추가 최대 10s)를 합친 최악의 집행
# 시간을 버틸 수 있도록 여유를 둔다.
CHAT_BUY_LOCK_WAIT_SEC = 25.0


@asynccontextmanager
async def buy_lock_scope(active: bool, timeout: Optional[float] = None):
    """매수 경로(신호·채팅 직접매수·제안 승인)가 공유하는 get_buy_lock() 진입 범위.

    active=False(매도 등)면 락을 전혀 잡지 않는다 — 매도는 매수 처리와 무관하게 즉시
    진행돼야 한다(손절·익절이 매수 락 대기 때문에 지연되면 안 됨).
    timeout을 주면 그 시간 안에 못 얻었을 때 BuyLockTimeout을 던진다(None이면 신호 경로처럼
    매수 판단을 절대 건너뛰면 안 되는 경로용으로 무제한 대기한다)."""
    if not active:
        yield
        return
    lock = get_buy_lock()
    if not await lock.acquire(timeout=timeout):
        raise BuyLockTimeout()
    try:
        yield
    finally:
        await lock.release()


async def _get_max_positions(pool: Any, default: int = 5) -> int:
    """strategy_config에서 stock_trader의 max_positions 조회 (실패 시 기본값 반환)."""
    if pool is None:
        return default
    try:
        async with pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT params FROM strategy_config
                WHERE bot='stock_trader' AND is_active=TRUE
                LIMIT 1
            """)
            if row and row.get("params"):
                params = row["params"]
                if isinstance(params, str):
                    params = json.loads(params)
                if isinstance(params, dict) and "max_positions" in params:
                    return int(params["max_positions"])
    except Exception as e:
        logger.warning(f"max_positions 조회 실패 (기본값 {default} 사용): {e}")
    return default


async def _check_averaging_down_guard(pool: Any, bot: str, symbol: str, price: float) -> Optional[str]:
    """이미 보유 중인 종목에 대한 추가매수(물타기) 정책 검사.

    정책: 원칙적으로 금지. 예외 — 최초 매수가 대비 현재가가 -3% 이내인 경우에 한해
    종목당 평생 1회만 허용(trade_history 전체 이력 기준, 보유 기간과 무관).
    반환: 허용 시 None, 차단 시 사유 코드 문자열."""
    try:
        async with pool.acquire() as conn:
            buys = await conn.fetch("""
                SELECT price FROM trade_history
                WHERE bot=$1 AND symbol=$2 AND side='BUY'
                ORDER BY ts ASC
            """, bot, symbol)
    except Exception as e:
        logger.error(f"물타기 정책 확인 실패(안전을 위해 매수 차단): {e}")
        return "averaging_down_check_failed"

    if not buys:
        # KIS 잔고상 보유 중인데 trade_history에 매수 이력이 없음(시스템 밖 매수 등) —
        # 최초 매수가를 확인할 수 없어 조건 (b)를 검증할 수 없으므로 보수적으로 차단
        return "averaging_down_no_entry_history"

    if len(buys) >= 2:
        return "averaging_down_already_used"

    first_price = float(buys[0]["price"] or 0)
    if first_price <= 0:
        return "averaging_down_check_failed"

    drift_pct = (float(price) - first_price) / first_price * 100
    if drift_pct < -3.0:
        return "averaging_down_price_drop_exceeded"

    return None


# 물타기(추가매수) 정책 위반 사유 코드 → 사람이 읽을 문구. execute()의 신호 경로와 채팅
# 직접매수 경로(buy_gate)가 동일 문구를 쓰도록 공용으로 둔다.
_AVERAGING_DOWN_REASON_TEXT = {
    "averaging_down_already_used": "물타기 정책: 종목당 평생 1회 한도 이미 사용",
    "averaging_down_price_drop_exceeded": "물타기 정책: 최초 매수가 대비 -3% 초과 하락",
    "averaging_down_no_entry_history": "물타기 정책: 최초 매수 이력 확인 불가",
    "averaging_down_check_failed": "물타기 정책 확인 실패로 매수 보류",
}


async def _fetch_recent_closes(pool: Any, symbol: str, limit: int) -> tuple:
    """symbol의 최근 일봉 종가(stock_daily_ohlcv.close)를 날짜 오름차순으로 최대 limit개
    조회한다(모멘텀 게이트 전용). change_rate 컬럼은 쓰지 않고 close로 직접 수익률을
    계산한다 — change_rate가 항상 0.00으로 기록되는 별도 이슈와 무관하게 정확한 값을
    쓰기 위함.

    반환: (closes, latest_date) — latest_date는 조회된 가장 최근 일봉의 date(신선도 검사용,
    [AT] fix/momentum-gate-data). ts 컬럼이 없는 행(테스트 더블 등)만 있으면 None이 되고,
    이 경우 신선도 검사는 건너뛴다(판단 불가 상태를 stale로 오판하지 않음)."""
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT close, ts FROM (
                SELECT close, ts FROM stock_daily_ohlcv WHERE symbol=$1 ORDER BY ts DESC LIMIT $2
            ) sub ORDER BY ts ASC
        """, symbol, limit)
    closes = [float(r["close"]) for r in rows if r["close"] is not None]
    latest_date = None
    for r in reversed(rows):
        ts_val = r.get("ts")
        if ts_val is not None:
            latest_date = ts_val.date() if hasattr(ts_val, "date") else ts_val
            break
    return closes, latest_date


# 모멘텀 게이트 DB 일봉 신선도 기준(거래일) — 이보다 오래된 마지막 일봉이면 DB 값을 쓰지
# 않고 KIS 대체 조회로 넘어간다([AT] fix/momentum-gate-data).
MOMENTUM_GATE_STALE_TRADING_DAYS = 3
MOMENTUM_GATE_KIS_TIMEOUT_SEC = 3.0
MOMENTUM_GATE_KIS_CACHE_TTL_SEC = 6 * 60 * 60  # 6시간


def _is_recent_trading_bar(latest_date: date, today: date, max_trading_days_back: int) -> bool:
    """latest_date가 today 기준 max_trading_days_back거래일(common/market_calendar 기준)
    이내인지 판정한다. today 당일은 항상 신선으로 취급하고(당일 일봉이 아직 없어도 다른
    이유로 부족한 것뿐), 그 이전은 거래일만 세어 가장 가까운 max_trading_days_back개의
    거래일 중 하나라도 latest_date 이하이면(즉 latest_date가 그 범위 안이면) 신선하다."""
    if latest_date >= today:
        return True
    d = today
    counted = 0
    while counted < max_trading_days_back:
        d -= timedelta(days=1)
        if is_trading_day(d):
            counted += 1
        if latest_date >= d:
            return True
    return False


async def _fetch_kis_fallback_closes(symbol: str, limit: int) -> Optional[list]:
    """DB 종가가 부족하거나 stale일 때 KIS 일봉(FHKST03010100, stock_trader.kis_trader.
    KISTrader.get_daily_ohlcv 재사용)으로 최근 limit개 종가(날짜 오름차순)를 대체 조회한다
    ([AT] fix/momentum-gate-data).

    타임아웃 3초, 조회 자체가 실패/타임아웃/데이터 부족이면 None — 호출부(check_momentum)가
    기존 동작(게이트 미적용)을 유지하도록 예외를 삼킨다(fail-open 원칙 변경 없음).
    EGW00201 레이트리밋 시 1회 재시도는 KISTrader.get_daily_ohlcv 자체가 처리한다.

    KIS 앱키/시크릿이 설정되지 않은 환경(단위 테스트 등)에서는 실제 네트워크 호출을
    시도하지 않고 즉시 None을 반환한다 — 어차피 토큰 발급이 실패할 호출을 매번 타임아웃
    대기(최대 3초)까지 거치게 하지 않기 위함."""
    if not config.kis_app_key or not config.kis_app_secret:
        logger.debug(f"모멘텀 게이트 KIS 대체 조회 건너뜀(KIS 키 미설정) [{symbol}]")
        return None
    try:
        from stock_trader.kis_trader import KISTrader

        async def _fetch() -> list:
            trader = KISTrader()
            await trader._get_token()
            if not trader.access_token:
                raise RuntimeError("KIS 토큰 발급 실패")
            today = datetime.now(KST).date()
            start = today - timedelta(days=max(14, limit * 3))
            return await trader.get_daily_ohlcv(
                symbol, start.strftime("%Y%m%d"), today.strftime("%Y%m%d"))

        candles = await asyncio.wait_for(_fetch(), timeout=MOMENTUM_GATE_KIS_TIMEOUT_SEC)
    except asyncio.TimeoutError:
        logger.warning(
            f"모멘텀 게이트 KIS 대체 조회 타임아웃({MOMENTUM_GATE_KIS_TIMEOUT_SEC}초, "
            f"기존 동작 유지) [{symbol}]")
        return None
    except Exception as e:
        logger.warning(f"모멘텀 게이트 KIS 대체 조회 실패(기존 동작 유지) [{symbol}]: {e}")
        return None

    candles = sorted(
        (c for c in candles if c.get("date") and c.get("close")),
        key=lambda c: c["date"],
    )
    closes = [float(c["close"]) for c in candles]
    if len(closes) < limit:
        return None
    return closes[-limit:]


async def _fetch_closes_with_kis_fallback(
    symbol: str, limit: int, redis: Optional[Any],
) -> Optional[list]:
    """KIS 대체 조회(_fetch_kis_fallback_closes)에 종목별 6시간 Redis 캐시를 적용한다
    ([AT] fix/momentum-gate-data). redis가 없으면(기존 호출부 호환) 캐시 없이 바로 조회."""
    cache_key = f"stark:momentum_gate:kis_fallback:{symbol}:{limit}"
    if redis is not None:
        try:
            cached = await redis.get(cache_key)
            if cached:
                raw = cached if isinstance(cached, str) else cached.decode()
                return json.loads(raw)
        except Exception as e:
            logger.warning(f"모멘텀 게이트 KIS 대체 조회 캐시 조회 실패(무시) [{symbol}]: {e}")

    closes = await _fetch_kis_fallback_closes(symbol, limit)
    if closes is not None and redis is not None:
        try:
            await redis.setex(cache_key, MOMENTUM_GATE_KIS_CACHE_TTL_SEC, json.dumps(closes))
        except Exception as e:
            logger.warning(f"모멘텀 게이트 KIS 대체 조회 캐시 저장 실패(무시) [{symbol}]: {e}")
    return closes


def _compute_momentum_pct(closes: list, lookback_days: int) -> Optional[float]:
    """closes: 날짜 오름차순 종가 리스트. 최근 종가 대비 lookback_days거래일 전 종가 수익률(%).
    데이터가 lookback_days+1개 미만이거나 기준 종가가 0 이하이면 계산 불가(None)."""
    if len(closes) < lookback_days + 1:
        return None
    past = closes[-1 - lookback_days]
    latest = closes[-1]
    if past <= 0:
        return None
    return (latest - past) / past * 100


async def check_momentum(
    symbol: str, *, pool: Any, redis: Optional[Any] = None,
    lookback_days: Optional[int] = None,
    drop_threshold_pct: Optional[float] = None,
    shadow_threshold_pct: Optional[float] = None,
) -> Dict[str, Any]:
    """모멘텀 게이트 — 직전 N거래일 수익률(종가 기준, 최근 종가 대비 N거래일 전 종가)을
    계산해 판정 정보를 반환한다. AI 자동매수 경로(execute())와 채팅/제안승인 매수 경로
    (router/handlers/order_handler.py)가 공용으로 쓴다([AT] feat/momentum-gate) — 전자는
    이 결과로 매수 차단 여부를 결정하고, 후자는 차단하지 않고 경고 문구만 첨부한다.

    임계값은 strategy_config 조회 없이 common/config.py의 환경변수 설정값을 쓴다(인자로
    넘기면 그 값이 우선).

    DB 일봉은 watchlist(is_active=TRUE)인 동안만 수집되므로, 신규 등록 종목(일봉 거의
    없음)이나 수집이 멈춘 종목(오래된 마지막 일봉)에서 게이트가 사실상 무력화되는 문제가
    있었다([AT] fix/momentum-gate-data). 이를 보강한다:
      1) DB에서 조회한 가장 최근 일봉이 "오늘 기준 MOMENTUM_GATE_STALE_TRADING_DAYS거래일
         (common/market_calendar 기준) 이내"가 아니면 그 DB 값을 쓰지 않는다(stale).
      2) DB 값이 부족하거나(행 수 미달) stale이면 KIS 일봉 조회(stock_trader.kis_trader.
         KISTrader.get_daily_ohlcv)로 대체 계산한다 — 타임아웃 3초, Redis 6시간 캐시
         (redis 인자가 있을 때만 캐시 적용). 대체 조회도 실패하면 기존 동작 그대로
         "게이트를 적용하지 않고 기존 동작을 유지"한다 — pct=None이면 호출부는 반드시
         차단하지 않아야 한다(fail-open 원칙 변경 없음). 경고 로그만 남긴다.

    반환: {
        "pct": float | None, "insufficient_data": bool,
        "is_drop": bool,    # pct < drop_threshold_pct (pct가 None이면 항상 False)
        "is_shadow": bool,  # pct >= shadow_threshold_pct (pct가 None이면 항상 False)
        "lookback_days": int, "drop_threshold_pct": float, "shadow_threshold_pct": float,
        "stale_reason": str | None,  # pct 계산이 DB stale 때문에 막혔을 때만 채워짐
    }"""
    lookback = lookback_days if lookback_days is not None else config.MOMENTUM_GATE_LOOKBACK_DAYS
    drop_th = (drop_threshold_pct if drop_threshold_pct is not None
               else config.MOMENTUM_GATE_DROP_THRESHOLD_PCT)
    shadow_th = (shadow_threshold_pct if shadow_threshold_pct is not None
                 else config.MOMENTUM_GATE_SHADOW_THRESHOLD_PCT)

    pct = None
    stale_reason = None
    try:
        closes, latest_date = await _fetch_recent_closes(pool, symbol, lookback + 1)
        if latest_date is not None and not _is_recent_trading_bar(
            latest_date, datetime.now(KST).date(), MOMENTUM_GATE_STALE_TRADING_DAYS,
        ):
            stale_reason = f"stale_bars: 마지막 일봉 {latest_date.isoformat()}"
            logger.warning(f"모멘텀 게이트: DB 일봉 stale [{symbol}] — {stale_reason}")
        else:
            pct = _compute_momentum_pct(closes, lookback)
    except Exception as e:
        logger.warning(f"모멘텀 게이트 종가 조회 실패(DB, KIS 대체 조회 시도) [{symbol}]: {e}")
        pct = None

    if pct is None:
        fallback_closes = await _fetch_closes_with_kis_fallback(symbol, lookback + 1, redis)
        if fallback_closes is not None:
            pct = _compute_momentum_pct(fallback_closes, lookback)
            if pct is not None:
                stale_reason = None  # KIS 대체 조회로 정상 계산됨 — stale 사유 해제

    if pct is None:
        reason_suffix = f" ({stale_reason})" if stale_reason else ""
        logger.warning(
            f"모멘텀 게이트: 종가 데이터 부족으로 게이트 미적용(기존 동작 유지) "
            f"[{symbol}]{reason_suffix}")

    return {
        "pct": pct,
        "insufficient_data": pct is None,
        "is_drop": pct is not None and pct < drop_th,
        "is_shadow": pct is not None and pct >= shadow_th,
        "lookback_days": lookback,
        "drop_threshold_pct": drop_th,
        "shadow_threshold_pct": shadow_th,
        "stale_reason": stale_reason,
    }


SURGE_BLOCK_BARS = 7  # 오늘 봉이 섞여 있어도 직전 5거래일 종가를 확보하기 위한 조회 개수
SURGE_KIS_TIMEOUT_DEFAULT_SEC = 6.0
SURGE_KIS_ATTEMPTS = 2  # 첫 시도 + 실패 시 1회 재시도
SURGE_DATA_UNAVAILABLE = "surge_data_unavailable"


def surge_kis_timeout_sec() -> float:
    """env SURGE_KIS_TIMEOUT_SEC(기본 6초). 값이 숫자가 아니거나 0 이하면 기본값."""
    try:
        v = float(os.getenv("SURGE_KIS_TIMEOUT_SEC", ""))
        return v if v > 0 else SURGE_KIS_TIMEOUT_DEFAULT_SEC
    except (TypeError, ValueError):
        return SURGE_KIS_TIMEOUT_DEFAULT_SEC


def surge_fail_closed_enabled() -> bool:
    """env SURGE_FAIL_CLOSED(기본 true). 0/false/no/off면 데이터 없음 시 기존 fail-open."""
    v = os.getenv("SURGE_FAIL_CLOSED")
    if v is None or not v.strip():
        return True
    return v.strip().lower() not in ("0", "false", "no", "off")


class _SurgeTokenError(Exception):
    pass


async def _fetch_kis_bars_for_surge(symbol: str, limit: int, get_kis_token_fn: Optional[Any] = None) -> tuple:
    """DB 일봉이 부족/stale일 때 KIS 일봉으로 (closes, latest_date, reason) 대체 조회한다.
    reason: "ok" | "timeout" | "token" | "exception" | "insufficient".
    - 토큰: get_kis_token_fn(dashboard 공유 토큰, Redis 캐시)이 있으면 그것을 쓴다. 호출마다 KISTrader로
      신규 발급하면 dashboard에서는 cache.client가 None이라 매번 발급으로 빠져 모의투자 분당 1회 제한에
      걸린다([AT] fix/surge-block-data-reliability). 없으면 기존처럼 KISTrader._get_token()(테스트·폴백).
    - 타임아웃 SURGE_KIS_TIMEOUT_SEC(기본 6초), 실패 시 1회 재시도.
    - 이 함수는 캐시를 쓰지 않는다(오늘 봉이 섞이면 장중 가격이 굳으므로). 종목별 '오늘 이전 완성 종가'
      캐시는 check_surge_block이 prior_closes() 적용 후에 한다. 예외는 던지지 않는다."""
    if not config.kis_app_key or not config.kis_app_secret:
        return [], None, "token"
    timeout = surge_kis_timeout_sec()
    last_reason = "exception"
    for attempt in range(SURGE_KIS_ATTEMPTS):
        if attempt:
            await asyncio.sleep(0.5)
        try:
            from stock_trader.kis_trader import KISTrader

            async def _fetch() -> list:
                trader = KISTrader()
                if get_kis_token_fn is not None:
                    token = await get_kis_token_fn()
                    if not token:
                        raise _SurgeTokenError("공유 KIS 토큰 없음")
                    trader.access_token = token
                else:
                    await trader._get_token()
                    if not trader.access_token:
                        raise _SurgeTokenError("KIS 토큰 발급 실패")
                today = datetime.now(KST).date()
                start = today - timedelta(days=max(14, limit * 3))
                return await trader.get_daily_ohlcv(
                    symbol, start.strftime("%Y%m%d"), today.strftime("%Y%m%d"))

            candles = await asyncio.wait_for(_fetch(), timeout=timeout)
        except asyncio.TimeoutError:
            last_reason = "timeout"
            logger.warning(f"surge_block KIS 대체 조회 타임아웃({timeout:g}초, {attempt + 1}/{SURGE_KIS_ATTEMPTS}) [{symbol}]")
            continue
        except _SurgeTokenError as e:
            last_reason = "token"
            logger.warning(f"surge_block KIS 대체 조회 토큰 실패({attempt + 1}/{SURGE_KIS_ATTEMPTS}) [{symbol}]: {e}")
            continue
        except Exception as e:
            last_reason = "exception"
            logger.warning(f"surge_block KIS 대체 조회 실패({attempt + 1}/{SURGE_KIS_ATTEMPTS}) [{symbol}]: {e}")
            continue
        try:
            candles = sorted((c for c in candles if c.get("date") and c.get("close")), key=lambda c: c["date"])
            candles = candles[-limit:]
            closes = [float(c["close"]) for c in candles]
            d = candles[-1]["date"] if candles else None
            latest = datetime.strptime(str(d), "%Y%m%d").date() if d else None
        except Exception as e:
            last_reason = "exception"
            logger.warning(f"surge_block KIS 응답 해석 실패 [{symbol}]: {e}")
            continue
        if not closes:
            last_reason = "insufficient"
            continue
        return closes, latest, "ok"
    return [], None, last_reason


def _surge_cache_key(symbol: str, today: date) -> str:
    # 날짜를 키에 넣어 다음 거래일에는 자동으로 무효화된다(오늘 이전 완성 종가만 담는다).
    return f"stark:surge_block:prior_closes:{symbol}:{today.isoformat()}"


async def _surge_cache_get(redis: Optional[Any], symbol: str, today: date) -> Optional[list]:
    if redis is None:
        return None
    try:
        cached = await redis.get(_surge_cache_key(symbol, today))
        if cached:
            vals = json.loads(cached if isinstance(cached, str) else cached.decode())
            if isinstance(vals, list) and len(vals) >= 5:
                return [float(v) for v in vals]
    except Exception as e:
        logger.warning(f"surge_block 캐시 조회 실패(무시) [{symbol}]: {e}")
    return None


async def _surge_cache_set(redis: Optional[Any], symbol: str, today: date, base: list) -> None:
    if redis is None or len(base) < 5:
        return
    try:
        await redis.setex(_surge_cache_key(symbol, today), MOMENTUM_GATE_KIS_CACHE_TTL_SEC, json.dumps(base))
    except Exception as e:
        logger.warning(f"surge_block 캐시 저장 실패(무시) [{symbol}]: {e}")


async def check_surge_block(symbol: str, price: Any, *, pool: Any,
                            th5: Optional[float] = None, th1: Optional[float] = None,
                            redis: Optional[Any] = None, get_kis_token_fn: Optional[Any] = None,
                            fail_closed: bool = False,
                            diag_out: Optional[Dict[str, Any]] = None) -> Optional[Dict[str, Any]]:
    """급등주 진입 차단 판정. 현재가(price)가 5거래일 전 종가 대비 +th5% 이상이거나 직전 거래일 종가 대비
    +th1% 이상이면 {"blocked": "surge_block", ...}. 오늘 날짜 봉(장중 수집분)은 제외하고 '직전까지 완성된
    종가'만 기준으로 쓴다.

    반환 형식은 기존과 호환된다: 차단 아님/판단 불가(fail-open)는 None, 차단은 dict.
    - diag_out(dict)을 넘기면 진단이 채워진다(관찰 전용): pct5, pct1, source("db"|"kis"|"none"),
      reason("ok"|"stale"|"insufficient"|"exception"|"timeout"|"token"), cache(KIS 종가 캐시 적중 여부),
      db_reason(DB 경로가 못 쓰인 이유, 있을 때만). pct5·pct1 중 하나라도 계산되면 reason="ok".
    - fail_closed=True이고 pct5·pct1을 둘 다 계산할 수 없으면 {"blocked": "surge_data_unavailable"}를
      돌려준다. 기본 False(기존 fail-open) — execute()가 env SURGE_FAIL_CLOSED로 정해 넘긴다."""
    diag: Dict[str, Any] = {"pct5": None, "pct1": None, "source": "none", "reason": "exception", "cache": False}
    result: Optional[Dict[str, Any]] = None
    try:
        today = datetime.now(KST).date()
        closes, latest = [], None
        db_reason = None
        try:
            closes, latest = await _fetch_recent_closes(pool, symbol, SURGE_BLOCK_BARS)
            if latest is not None and not _is_recent_trading_bar(latest, today, MOMENTUM_GATE_STALE_TRADING_DAYS):
                closes = []
                db_reason = "stale"
        except Exception as e:
            logger.warning(f"surge_block 일봉 조회 실패(DB) [{symbol}]: {e}")
            closes = []
            db_reason = "exception"
        base = protective_rules.prior_closes(closes, latest, today)
        source, final_reason = "db", "ok"
        if len(base) < 5:
            db_reason = db_reason or "insufficient"
            diag["db_reason"] = db_reason
            cached = await _surge_cache_get(redis, symbol, today)
            if cached is not None:
                base, source = cached, "kis"
                diag["cache"] = True
            else:
                res = await _fetch_kis_bars_for_surge(symbol, SURGE_BLOCK_BARS, get_kis_token_fn) \
                    if get_kis_token_fn is not None else await _fetch_kis_bars_for_surge(symbol, SURGE_BLOCK_BARS)
                # 호환: 2-tuple (closes, latest)을 돌려주는 대체 구현/테스트 더블도 허용한다.
                closes, latest = res[0], res[1]
                kis_reason = res[2] if len(res) > 2 else ("ok" if closes else "insufficient")
                base = protective_rules.prior_closes(closes, latest, today)
                source = "kis" if base else "none"
                if base:
                    await _surge_cache_set(redis, symbol, today, base)
                else:
                    final_reason = kis_reason if kis_reason != "ok" else "insufficient"
        pct5, pct1 = protective_rules.surge_pcts(base, price)
        diag.update(pct5=pct5, pct1=pct1, source=source)
        if pct5 is None and pct1 is None:
            diag["reason"] = final_reason if final_reason != "ok" else (db_reason or "insufficient")
            if source == "db":  # DB 경로인데 계산 불가 = 가격 인자 이상 등
                diag["reason"] = "exception"
        else:
            diag["reason"] = "ok"
        result = protective_rules.evaluate_surge(pct5, pct1, th5, th1)
        if result is None and pct5 is None and pct1 is None:
            logger.info(f"surge_block: 일봉 데이터 없음 [{symbol}] reason={diag['reason']} "
                        f"({'fail-closed 차단' if fail_closed else '차단 안 함(fail-open)'})")
    except Exception as e:
        logger.warning(f"surge_block 판정 오류 [{symbol}]: {e}")
        diag["reason"] = "exception"
        result = None

    unavailable = diag["pct5"] is None and diag["pct1"] is None
    logger.info(
        f"surge_block 판정 [{symbol}] pct5={diag['pct5'] if diag['pct5'] is None else round(diag['pct5'], 2)} "
        f"pct1={diag['pct1'] if diag['pct1'] is None else round(diag['pct1'], 2)} "
        f"source={diag['source']} reason={diag['reason']} cache={diag['cache']} "
        f"-> {'surge_block' if result else (SURGE_DATA_UNAVAILABLE if (unavailable and fail_closed) else 'pass')}")
    if diag_out is not None:
        diag_out.update(diag)
    if result is not None:
        result = dict(result, diag=dict(diag))
        return result
    if unavailable and fail_closed:
        reason = f"{SURGE_DATA_UNAVAILABLE}: 급등 판정용 일봉 데이터를 구하지 못함({diag['reason']}) — 신규 매수 차단"
        return {"blocked": SURGE_DATA_UNAVAILABLE, "pct5": None, "pct1": None, "reason": reason,
                "diag": dict(diag), "alert_key": f"{SURGE_DATA_UNAVAILABLE}:{symbol}",
                "alert_text": (f"🛡 <b>급등 판정 데이터 없음 — 매수 차단</b>\n{symbol} · 사유 {diag['reason']}\n"
                               f"(같은 종목은 오늘 다시 알리지 않습니다)")}
    return None


# 진입위험 관찰(shadow) 기준 — 차단 없음, 매수는 그대로 진행하고 trade_journal에 플래그만
# 남긴다([AT] feat/entry-risk-shadow, PM 승인). EDITH 41건 매수 분석: 저가주(<5,000원)
# 8/8 손실, 직전 5거래일 +20% 이상 급등 후 매수 7/9 손실 — 둘 다 아직 차단 근거로 쓸 만큼
# 검증되지 않아 관찰만 한다. ENTRY_RISK_SHADOW_LOOKBACK_DAYS는 모멘텀 게이트의
# MOMENTUM_GATE_LOOKBACK_DAYS(환경변수로 바뀔 수 있음)와 별개로 항상 5거래일로 고정한다.
ENTRY_RISK_SHADOW_LOOKBACK_DAYS = 5
ENTRY_RISK_SHADOW_SURGE_THRESHOLD_PCT = 20.0
ENTRY_RISK_SHADOW_LOW_PRICE_THRESHOLD = 5000


async def check_entry_risk_shadow(symbol: str, price: Any, *, pool: Any, redis: Optional[Any] = None) -> Dict[str, Any]:
    """저가주(low_price)/단기급등(surge_5d) 관찰 플래그. 차단하지 않는다 — 호출부는 반환값을
    로그·trade_journal 기록에만 쓰고 매수 흐름을 바꾸면 안 된다.

    surge_5d는 check_momentum()과 동일한 종가 조회 경로(_fetch_recent_closes →
    실패/stale 시 _fetch_closes_with_kis_fallback)를 그대로 재사용한다 — 모멘텀 게이트가
    이미 KIS 레이트리밋 회피, 6시간 Redis 캐시, DB stale 대체 조회를 검증해 둔 로직이라
    새로 만들지 않는다. 계산 실패/데이터 부족 시 fail-open(False) — 예외를 올리지 않는다."""
    low_price = False
    try:
        low_price = float(price) < ENTRY_RISK_SHADOW_LOW_PRICE_THRESHOLD
    except Exception:
        low_price = False

    pct = None
    try:
        closes, _latest_date = await _fetch_recent_closes(pool, symbol, ENTRY_RISK_SHADOW_LOOKBACK_DAYS + 1)
        pct = _compute_momentum_pct(closes, ENTRY_RISK_SHADOW_LOOKBACK_DAYS)
    except Exception as e:
        logger.warning(f"entry_risk_shadow 종가 조회 실패(DB, KIS 대체 조회 시도) [{symbol}]: {e}")
        pct = None

    if pct is None:
        try:
            fallback_closes = await _fetch_closes_with_kis_fallback(
                symbol, ENTRY_RISK_SHADOW_LOOKBACK_DAYS + 1, redis)
            if fallback_closes is not None:
                pct = _compute_momentum_pct(fallback_closes, ENTRY_RISK_SHADOW_LOOKBACK_DAYS)
        except Exception as e:
            logger.warning(f"entry_risk_shadow KIS 대체 조회 실패(무시) [{symbol}]: {e}")
            pct = None

    surge_5d = pct is not None and pct >= ENTRY_RISK_SHADOW_SURGE_THRESHOLD_PCT
    return {"low_price": low_price, "surge_5d": surge_5d, "surge_5d_pct": pct}


async def _resolve_held_and_inflight_symbols(redis: Any, get_positions_fn) -> tuple:
    """KIS 실제 보유 종목 + 접수됐지만 잔고에 아직 안 나타난 in-flight 매수 기록의 합집합을
    구한다. 반환: (합집합 set 또는 None, 조회실패 여부). 조회 자체가 실패/예외/stale이면
    (None, True)로 fail-closed를 알린다(호출부는 이 경우 매수를 차단해야 한다)."""
    try:
        pos_res = await get_positions_fn()
        if not isinstance(pos_res, dict) or not pos_res.get("success", False) or pos_res.get("stale", False):
            return None, True
        positions = pos_res.get("data") or []
    except Exception as e:
        logger.error(f"보유 종목수 조회 예외(fail-closed 적용): {e}")
        return None, True

    kis_held_symbols = {
        p.get("symbol") for p in positions
        if isinstance(p, dict) and p.get("symbol")
    }

    inflight_symbols = set()
    if redis is not None:
        try:
            keys = await redis.keys("stark:inflight_buy:*")
            for k in (keys or []):
                k_str = k.decode() if isinstance(k, bytes) else str(k)
                inflight_symbols.add(k_str.split(":")[-1])
        except Exception as e:
            logger.warning(f"inflight buy keys 조회 실패: {e}")

    # KIS 잔고에 나타나면 in-flight 기록 삭제
    if redis is not None and inflight_symbols and kis_held_symbols:
        resolved = inflight_symbols & kis_held_symbols
        for s in resolved:
            try:
                await redis.delete(f"stark:inflight_buy:{s}")
            except Exception:
                pass
            inflight_symbols.discard(s)

    return kis_held_symbols | inflight_symbols, False


# [AT] feat/same-day-reentry-block: 오늘(KST) 같은 bot·종목을 이미 매도했으면 매수를 차단한다
# (전략명 무관 — '수동지시'·'자동AI매도'·손절·익절 모두 포함). 11/9 006360처럼 수동 전량 매도 85초 뒤
# 신호 매수가 다시 들어가는 재진입을 막는다. 환경변수 REENTRY_SAME_DAY_BLOCK(기본 true)로 끈다.
REENTRY_BLOCK_CODE = "reentry_same_day"
REENTRY_BLOCK_REASON = f"{REENTRY_BLOCK_CODE}: 오늘 이미 매도한 종목이라 당일 재매수를 차단했습니다"


def reentry_block_enabled() -> bool:
    return os.getenv("REENTRY_SAME_DAY_BLOCK", "true").strip().lower() not in ("0", "false", "no", "off")


async def _sold_today(pool: Any, bot: str, symbol: str) -> bool:
    """오늘(KST) trade_history에 같은 bot·종목 SELL이 있으면 True. 조회 실패는 False(fail-open)+경고."""
    if pool is None:
        logger.warning(f"당일 재진입 차단 확인 불가(pool 없음, 통과) [{symbol}]")
        return False
    try:
        async with pool.acquire() as conn:
            row = await conn.fetchval("""
                SELECT 1 FROM trade_history
                WHERE bot=$1 AND symbol=$2 AND side='SELL'
                  AND DATE(ts AT TIME ZONE 'Asia/Seoul') = (NOW() AT TIME ZONE 'Asia/Seoul')::date
                LIMIT 1
            """, bot, symbol)
        return bool(row)
    except Exception as e:
        logger.warning(f"당일 재진입 차단 확인 실패(fail-open, 통과) [{symbol}]: {e}")
        return False


async def _record_reentry_block(
    symbol: str, price: float, *, pool: Any, redis: Any, send_telegram_fn: Optional[Any],
    log_decision_row: bool, name: Optional[str], strategy: Optional[str], qty: Optional[float],
) -> None:
    """차단 사실 기록: stark_decisions SKIP(헬스리포트 c) 집계 대상), 텔레그램은 종목·규칙별 일 1회."""
    logger.info(f"⛔ 당일 재진입 차단 [{symbol}] {REENTRY_BLOCK_CODE}")
    if log_decision_row:
        try:
            from stark.decision_logger import log_decision
            await log_decision(
                pool, symbol, "SKIP", name=name, reason=REENTRY_BLOCK_REASON,
                rationale="실행 레이어 안전장치: 당일 매도 종목 재매수 차단(reentry_same_day)",
                strategy=strategy, source="execution_guard", executed=False, order_success=None,
                price=float(price), quantity=float(qty) if qty is not None else None)
        except Exception as e:
            logger.warning(f"재진입 차단 stark_decisions 기록 실패(무시) [{symbol}]: {e}")
    if send_telegram_fn is None:
        return
    day = datetime.now(timezone(timedelta(hours=9))).strftime("%Y%m%d")
    key = f"alert:{REENTRY_BLOCK_CODE}:{symbol}:{day}"
    try:
        if redis is not None and await redis.get(key):
            return
    except Exception:
        pass
    try:
        await send_telegram_fn(
            f"⛔ {name or symbol}({symbol}) 매수 차단 — 오늘 이미 매도한 종목입니다({REENTRY_BLOCK_CODE})")
    except Exception as e:
        logger.warning(f"재진입 차단 알림 실패(무시) [{symbol}]: {e}")
        return
    if redis is not None:
        try:
            await redis.setex(key, 24 * 3600, "1")
        except Exception:
            pass


async def check_buy_position_limits(
    symbol: str, price: float, *, pool: Any, redis: Any, bot: str,
    get_positions_fn, max_positions: Optional[int] = None,
    send_telegram_fn: Optional[Any] = None, name: Optional[str] = None,
    strategy: Optional[str] = None, qty: Optional[float] = None, log_reentry_decision: bool = True,
) -> Optional[Dict[str, str]]:
    """보유 종목수 한도(fail-closed) + 이미 보유 중인 종목의 추가매수(물타기) 정책을 한
    곳에서 검사한다. 신호 경로(execute())와 채팅 직접매수 경로(buy_gate())가 공용으로 쓴다
    (PM 지시: 코드를 복사하지 말고 기존 함수를 재사용·추출). 반환: 통과 시 None. 차단 시
    {"blocked": 사유코드, "reason": 사람이 읽을 문구}(max_positions_limit은 "limit" 키도 포함)."""
    # 당일 재진입 차단([AT] feat/same-day-reentry-block) — 신호(execute)·채팅(buy_gate)·제안승인
    # 세 경로가 모두 이 함수를 지나므로 여기 한 곳에서 검사한다. 조회 실패는 통과(fail-open).
    if reentry_block_enabled() and await _sold_today(pool, bot, symbol):
        await _record_reentry_block(
            symbol, price, pool=pool, redis=redis, send_telegram_fn=send_telegram_fn,
            log_decision_row=log_reentry_decision, name=name, strategy=strategy, qty=qty)
        return {"blocked": REENTRY_BLOCK_CODE, "reason": REENTRY_BLOCK_REASON}

    total_held_symbols, check_failed = await _resolve_held_and_inflight_symbols(redis, get_positions_fn)
    if check_failed:
        return {"blocked": "positions_check_failed", "reason": "보유 종목수 확인 불가"}

    is_already_held = symbol in total_held_symbols

    # 이미 보유 중인 종목에 대한 추가매수(물타기) 정책 강제 — (a) 종목당 평생 1회 한도,
    # (b) 최초 매수가 대비 -3% 이내 조건 중 하나라도 위반하면 차단한다.
    if is_already_held:
        block_reason = await _check_averaging_down_guard(pool, bot, symbol, price)
        if block_reason:
            reason_text = _AVERAGING_DOWN_REASON_TEXT.get(block_reason, "물타기 정책 위반")
            return {"blocked": block_reason, "reason": reason_text}

    limit = max_positions
    if limit is None:
        limit = await _get_max_positions(pool, default=5)

    # 신규 종목 매수인데 합집합이 max_positions 이상이면 차단
    if not is_already_held and len(total_held_symbols) >= limit:
        reason_text = f"최대 보유 종목수 한도 초과 ({len(total_held_symbols)}/{limit})"
        return {"blocked": "max_positions_limit", "reason": reason_text, "limit": limit}

    return None


async def check_single_stock_cap(
    symbol: str, price: float, qty: float, *, get_positions_fn, max_pct: Optional[float] = None,
) -> Optional[Dict[str, Any]]:
    """종목당 비중 상한 검사 — 매수 후 예상 비중 = (해당 종목 현재 평가금액 + 이번 매수금액)
    ÷ 총자산(KIS 계좌 총평가, get_positions_fn 결과의 account.total_eval) ([AT]
    feat/single-stock-cap, PM 지시: 207940 삼성바이오로직스를 채팅 수동매수로 총자산의
    약 59% 담아 손절한 사고 재발 방지).

    AI 자동매수 경로(execute())에서만 쓴다 — 총자산 조회 실패 시 차단하지 않고 경고
    로그만 남기고 기존 동작을 유지한다(check_momentum()과 동일한 fail-open 원칙, PM 지시:
    AI 자동매수를 새로 막지 말 것). 수동 채팅매수·제안승인 매수는 조회 실패 시 보류하는 다른
    정책을 쓰므로 router/handlers/order_handler.py(_apply_manual_buy_cap)에 별도로 구현돼 있다 —
    수량 축소 규칙(resolve_single_stock_cap_qty)과 계산 로직은 공유한다.

    반환: 통과(또는 조회 실패로 미적용) 시 None. 차단 시 {"blocked": "single_stock_cap",
    "reason": 사람이 읽을 문구, "projected_pct": float}."""
    if get_positions_fn is None:
        return None
    limit = max_pct if max_pct is not None else config.SINGLE_STOCK_MAX_PCT
    try:
        pos_res = await get_positions_fn()
    except Exception as e:
        logger.warning(f"종목당 비중 상한 확인 실패(미적용, 기존 동작 유지) [{symbol}]: {e}")
        return None
    if not isinstance(pos_res, dict) or not pos_res.get("success", False) or pos_res.get("stale", False):
        logger.warning(f"종목당 비중 상한: 총자산 조회 실패/stale (미적용, 기존 동작 유지) [{symbol}]")
        return None
    equity = float((pos_res.get("account") or {}).get("total_eval", 0) or 0)
    pos_row = next(
        (p for p in (pos_res.get("data") or [])
         if isinstance(p, dict) and p.get("symbol") == symbol), None,
    )
    current_value = 0.0
    if pos_row:
        current_value = float(pos_row.get("qty", 0) or 0) * float(pos_row.get("cur_price", 0) or 0)
    projected_pct = compute_projected_weight_pct(current_value, float(price) * float(qty), equity)
    if projected_pct is None:
        logger.warning(f"종목당 비중 상한: 총자산 0 이하 (미적용, 기존 동작 유지) [{symbol}]")
        return None
    if projected_pct > limit:
        reason_text = f"single_stock_cap: 예상 비중 {projected_pct:.1f}% > 상한 {limit:.1f}%"
        return {"blocked": "single_stock_cap", "reason": reason_text, "projected_pct": projected_pct}
    return None


async def resolve_single_stock_cap_qty(
    symbol: str, price: float, qty: float, *, get_positions_fn, max_pct: Optional[float] = None,
) -> Optional[Dict[str, Any]]:
    """종목당 비중 상한 초과 시 차단 대신 수량을 상한 안으로 줄인다([AT]
    fix/sizing-exceeds-single-stock-cap, PM 지시). 한도(SINGLE_STOCK_MAX_PCT)와 기존 보유
    평가금액을 포함해 계산한다.

    반환: 조정이 필요 없거나(상한 이내) 총자산 조회 실패/stale로 미적용이면 None
    (check_single_stock_cap과 동일한 fail-open). 조정이 필요하면
    {"qty": 줄인 수량, "original_qty": 원래 수량, "projected_pct": 원래 수량 기준 예상 비중,
     "limit": 한도, "current_value": 기존 보유 평가금액, "equity": 총자산}.
    줄인 수량이 1 미만이면 qty=0 — 호출부가 size_below_one_share로 차단해야 한다."""
    if get_positions_fn is None:
        return None
    limit = max_pct if max_pct is not None else config.SINGLE_STOCK_MAX_PCT
    try:
        pos_res = await get_positions_fn()
    except Exception as e:
        logger.warning(f"종목당 비중 상한 확인 실패(미적용, 기존 동작 유지) [{symbol}]: {e}")
        return None
    if not isinstance(pos_res, dict) or not pos_res.get("success", False) or pos_res.get("stale", False):
        logger.warning(f"종목당 비중 상한: 총자산 조회 실패/stale (미적용, 기존 동작 유지) [{symbol}]")
        return None
    equity = float((pos_res.get("account") or {}).get("total_eval", 0) or 0)
    pos_row = next(
        (p for p in (pos_res.get("data") or [])
         if isinstance(p, dict) and p.get("symbol") == symbol), None,
    )
    current_value = 0.0
    if pos_row:
        current_value = float(pos_row.get("qty", 0) or 0) * float(pos_row.get("cur_price", 0) or 0)
    projected_pct = compute_projected_weight_pct(current_value, float(price) * float(qty), equity)
    if projected_pct is None:
        logger.warning(f"종목당 비중 상한: 총자산 0 이하 (미적용, 기존 동작 유지) [{symbol}]")
        return None
    if projected_pct <= limit:
        return None
    allowed = max_qty_within_cap(current_value, float(price), equity, limit)
    if allowed is None:
        return None
    return {
        "qty": min(int(allowed), int(qty)), "original_qty": qty,
        "projected_pct": projected_pct, "limit": limit,
        "current_value": current_value, "equity": equity,
    }


# 주문 응답이 불명(uncertain)일 때 재확인 대기로 같은 종목·방향 중복 주문을 막는 TTL(초)
ORDER_UNCERTAIN_BLOCK_TTL = 180


async def check_order_uncertain_block(symbol: str, is_buy: bool, redis: Any) -> bool:
    """직전 같은 종목·같은 방향 주문이 결과 불명(uncertain)으로 끝나 재확인 대기 중인지 확인.
    True면 호출부가 신규 주문을 보류해야 한다(중복 주문 방지)."""
    if redis is None:
        return False
    side = "buy" if is_buy else "sell"
    try:
        return bool(await redis.get(f"order_uncertain:{symbol}:{side}"))
    except Exception:
        return False


async def get_held_qty(symbol: str, get_positions_fn) -> Optional[float]:
    """get_positions_fn() 결과에서 특정 종목의 보유 수량을 조회. 조회 실패/stale이면
    None(호출부는 판단 불가 상태로 처리해야 한다 — fail-closed)."""
    if get_positions_fn is None:
        return None
    try:
        pos_res = await get_positions_fn()
    except Exception as e:
        logger.warning(f"보유 수량 조회 실패(fail-closed) [{symbol}]: {e}")
        return None
    if not isinstance(pos_res, dict) or not pos_res.get("success", False) or pos_res.get("stale", False):
        return None
    pos_row = next(
        (p for p in (pos_res.get("data") or [])
         if isinstance(p, dict) and p.get("symbol") == symbol),
        None,
    )
    return float(pos_row.get("qty", 0) or 0) if pos_row else 0.0


async def reconcile_uncertain_order(
    symbol: str, is_buy: bool, *, pre_qty: Optional[float],
    get_positions_fn=None, invalidate_cache_fn=None, redis: Any = None,
    wait_sec: float = 4.0,
    bot: str = "", name: str = "", qty: float = 0, price: float = 0,
    strategy: str = "", reason: str = "", reply: str = "",
    order_no: Optional[str] = None, pre_avg_price: Optional[float] = None,
    decision_id: Optional[int] = None,
) -> Dict[str, Any]:
    """_kis_stock_order가 uncertain(응답 불명) 결과를 반환했을 때, 주문 전 보유 수량(pre_qty)과
    wait_sec 후 재조회한 보유 수량을 비교해 실제 체결 여부를 판정한다. 캐시(메모리+redis)를
    무효화한 뒤 조회하므로 반드시 최신 KIS 잔고를 기준으로 판정한다.

    반환: {"status": "filled", "qty_diff": 변동 수량} 또는 {"status": "unknown"}
    (조회 자체가 실패해도 "unknown"으로 묶는다 — 호출부는 재시도하지 말고 사람에게 확인을 요청해야 한다).
    status != "filled"이면 같은 종목·방향 중복 주문 차단 키를 ORDER_UNCERTAIN_BLOCK_TTL초 동안 건다.

    bot/name을 넘겨준 호출부는 status != "filled"일 때 common.uncertain_order_tracker에
    백그라운드 재확인(+30초/+90초/+180초, 보유수량을 pre_qty와 재비교)도 등록한다 —
    이 4초 확인 1회로 끝나던 재확인 범위를 넓혀 늦게 들어오는 체결을 잡아낸다([AT]
    fix/uncertain-order-recheck). bot/name을 안 넘기는 호출부(order_handler.py 등 아직
    미연동)는 기존처럼 이 1회 확인으로 끝난다."""
    post_qty = None
    if get_positions_fn is not None and pre_qty is not None:
        await asyncio.sleep(wait_sec)
        if invalidate_cache_fn:
            try:
                if asyncio.iscoroutinefunction(invalidate_cache_fn):
                    await invalidate_cache_fn()
                else:
                    invalidate_cache_fn()
            except Exception:
                pass
        if redis is not None:
            try:
                await redis.delete("cache:positions:stock")
            except Exception:
                pass
        post_qty = await get_held_qty(symbol, get_positions_fn)

    if pre_qty is None or post_qty is None:
        status = "unknown"
    else:
        diff = post_qty - pre_qty
        status = "filled" if (diff > 0 if is_buy else diff < 0) else "unknown"

    side = "buy" if is_buy else "sell"
    if status != "filled" and redis is not None:
        try:
            await redis.setex(f"order_uncertain:{symbol}:{side}", ORDER_UNCERTAIN_BLOCK_TTL, "1")
        except Exception:
            pass
        if bot and name:
            from common.uncertain_order_tracker import register_uncertain_order
            await register_uncertain_order(
                redis, symbol=symbol, name=name, is_buy=is_buy, bot=bot,
                pre_qty=pre_qty, qty=qty, price=price, strategy=strategy,
                reason=reason, reply=reply, order_no=order_no,
                pre_avg_price=pre_avg_price, decision_id=decision_id,
            )

    result: Dict[str, Any] = {"status": status}
    if status == "filled":
        result["qty_diff"] = abs(post_qty - pre_qty)
    return result


# 매수 실패 사유 중 몇 초~몇 분이면 풀리는 일시적 오류로 보고 짧게 재시도할 키워드
# (stock_trader/main.py._STOP_LOSS_TRANSIENT_MARKERS와 동일 원칙을 매수 쪽에도 적용)
BUY_FAIL_TRANSIENT_MARKERS = ("초당", "거래건수", "체결 0주", "체결수량 0", "미체결", "rate", "Rate")


def _format_suppress_sec(sec: int) -> str:
    if sec < 60:
        return f"{sec}초간"
    return f"{sec // 60}분간"


async def _compute_buy_fail_suppress_sec(symbol: str, err_msg: str, redis: Any) -> tuple:
    """매수 실패 사유별 재시도 억제 시간 계산.
    stock_trader/main.py._compute_stop_loss_suppress_sec()과 동일한 원칙:
    - "초당 거래건수" 등 속도제한/일시 오류로 보이는 사유: 60~90초 뒤 재시도
    - 같은 사유로 3회 이상 연속 실패: 5분 → 15분 → 30분으로 점진 확대(그 이상은 30분 고정)
    - 그 외 사유(잔고 부족 등): 기존과 동일하게 30분 억제
    반환: (suppress_sec, 연속 실패 횟수)"""
    from common.alert_throttle import normalize_cause
    norm_reason = normalize_cause(err_msg)
    streak_key = f"buy_fail_streak:{symbol}"
    streak = None
    try:
        raw = await redis.get(streak_key)
        if raw:
            streak = json.loads(raw)
    except Exception:
        pass

    fail_count = 1
    if streak and streak.get("reason") == norm_reason:
        fail_count = int(streak.get("count", 0)) + 1

    try:
        await redis.setex(
            streak_key, 3600,
            json.dumps({"reason": norm_reason, "count": fail_count}),
        )
    except Exception:
        pass

    if fail_count >= 3:
        tier = min(fail_count - 2, 3)
        suppress_sec = {1: 300, 2: 900, 3: 1800}[tier]
    elif any(marker in err_msg for marker in BUY_FAIL_TRANSIENT_MARKERS):
        suppress_sec = 90
    else:
        suppress_sec = 1800

    return suppress_sec, fail_count


async def precheck(symbol: str, action: str, bot: str, *, pool: Any, redis: Any) -> Optional[Dict[str, str]]:
    """AI 판단 호출 전 룰 기반 사전 차단.

    반환: 통과 시 None. 차단 시 {"blocked": 사유} (정상 차단) 또는 {"error": 메시지}
    (안전장치 확인 자체가 실패해서 보수적으로 막은 경우 — 호출부는 success=False로 응답해야 함)."""
    if action in ("sell", "SELL"):
        try:
            if await redis.get(f"sell_fail_suppress:{symbol}"):
                logger.info(f"⏸️ 매도 신호 무시 (매도 실패 억제 중): {symbol}")
                return {"blocked": "sell_fail_suppress"}
        except Exception:
            pass

    if action in ("buy", "BUY"):
        try:
            if await redis.get(f"buy_fail_suppress:{symbol}"):
                logger.info(f"⏸️ 매수 신호 무시 (매수 실패 억제 중): {symbol}")
                return {"blocked": "buy_fail_suppress"}
        except Exception:
            pass

    # 악재성 공시(관리종목 지정·상장폐지·감사의견 거절/한정·횡령·배임·불성실공시·거래정지) →
    # 투자경고 종목 차단(stock_trader/main.py)과 동일한 수준으로 신규·추가매수 강제 차단
    if bot == "stock_trader" and action in ("buy", "BUY"):
        try:
            async with pool.acquire() as conn:
                rows = await conn.fetch("""
                    SELECT report_name FROM stock_disclosure
                    WHERE symbol=$1
                    ORDER BY rcept_dt DESC LIMIT 20
                """, symbol)
            for row in rows:
                title = row["report_name"] if isinstance(row, dict) else row[0]
                if any(kw in (title or "") for kw in BAD_DISCLOSURE_KEYWORDS):
                    logger.info(f"🛑 악재성 공시({title}) — 신규 매수 강제 차단: {symbol}")
                    return {"blocked": "bad_disclosure"}
        except Exception as e:
            logger.error(f"공시 확인 실패(안전을 위해 매수 보류): {e}")
            return {"error": "공시 확인 실패로 매수 보류"}

    # 당일 2회 이상 손절 → 신규 매수 강제 차단 (예전엔 프롬프트 텍스트로만 존재해 AI 판단에만
    # 의존했던 안전장치를 코드 레벨 강제 집행으로 전환한 부분 — 그대로 유지)
    if bot == "stock_trader" and action in ("buy", "BUY"):
        try:
            async with pool.acquire() as conn:
                sc = await conn.fetchval("""
                    SELECT COUNT(*) FROM trade_history
                    WHERE bot='stock_trader' AND side='SELL' AND strategy LIKE '%손절%'
                      AND DATE(ts AT TIME ZONE 'Asia/Seoul') = (NOW() AT TIME ZONE 'Asia/Seoul')::date
                """)
            if int(sc or 0) >= 2:
                logger.info(f"🛑 당일 손절 {sc}회 — 신규 매수 강제 차단: {symbol}")
                return {"blocked": "daily_stop_loss_limit"}
        except Exception as e:
            logger.error(f"당일 손절횟수 확인 실패(안전을 위해 매수 차단): {e}")
            return {"error": "안전장치 확인 실패로 매수 보류"}

    return None


_SECRET_URL_RE = re.compile(r"https?://\S+")
_SECRET_BOT_TOKEN_RE = re.compile(r"bot\d+:[A-Za-z0-9_\-]+")


def _safe_exc_text(e: BaseException) -> str:
    """부가 후처리 예외를 로그에 남길 때 쓴다 — 예외 문구에 URL(텔레그램 봇 토큰이 경로에 들어간다)·
    토큰이 섞일 수 있어 URL/봇 토큰 패턴을 가리고 길이를 제한한다([AT] fix/late-fill-journal-and-finalize-guard)."""
    msg = _SECRET_BOT_TOKEN_RE.sub("bot<masked>", str(e))
    msg = _SECRET_URL_RE.sub("<url>", msg)
    return f"{type(e).__name__}: {msg[:120]}"


async def _finalize_filled_order(
    *, symbol: str, name: str, bot: str, action: str, action_kr: str, price: float, qty: float,
    strategy: str, reason: str, is_buy: bool, is_small: bool, reply: str,
    pre_avg_price: Optional[float], pool: Any, redis: Any, send_telegram_fn, log_journal_fn,
    save_trade_memory_fn, invalidate_cache_fn, label: str = "완료",
    send_channel_fn: Optional[Any] = None, requested_qty: Optional[float] = None,
    order_no: Optional[str] = None, avg_fill_price: Optional[float] = None,
    low_price: bool = False, surge_5d: bool = False, decision_id: Optional[int] = None,
    fill_extra: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """체결이 확인된 주문(정상 성공 또는 응답불명→보유수량 재확인으로 체결 확정)의 공통
    후처리: in-flight 기록, pnl 계산, trade_history/매매일지 기록, 텔레그램 보고, 캐시 무효화.

    qty는 항상 "실제 체결 수량"이어야 한다(주문 수량이 아님) — 호출부가 kis_order_fn
    결과에서 common.fill_recording.resolve_filled_quantity()로 미리 판정해 넘긴다.
    requested_qty(원래 주문 수량)가 qty보다 크면 부분체결이므로 "완료" 대신 "일부 체결
    N/M주 (미체결 K주)"로 보고한다([AT] fix/record-filled-qty).

    price도 마찬가지로 "실제 체결평균가"여야 한다(신호가/주문가가 아님) — kis_order_fn
    결과의 avg_fill_price를 common.fill_recording.resolve_fill_price()로 판정해 price를
    덮어쓴다. 조회 실패 등으로 avg_fill_price가 없으면 기존처럼 주문가(price)를 그대로
    쓰고 로그에 남긴다([AT] record-fill-price)."""
    price, _used_order_price_fallback = resolve_fill_price(avg_fill_price, price)
    if _used_order_price_fallback:
        logger.info(f"체결평균가 없음 — 주문가 대체 기록 [{symbol}] {price:,.0f}원")
    if requested_qty is None:
        requested_qty = qty
    if is_buy and bot == "stock_trader" and redis is not None:
        try:
            await redis.setex(f"stark:inflight_buy:{symbol}", 120, "1")
        except Exception as e:
            logger.warning(f"inflight_buy 등록 실패: {e}")

    pnl = None
    pnl_rate = None
    pnl_text = ""
    if not is_buy and bot == "stock_trader" and pre_avg_price:
        pnl = (price - pre_avg_price) * qty
        pnl_rate = (price - pre_avg_price) / pre_avg_price * 100
        pnl_text = f"\n손익 {pnl:+,.0f}원 ({pnl_rate:+.1f}%)"

    # 체결 수량이 0이면(판정 불가 등) trade_history에 체결 행을 만들지 않는다.
    if pool and qty > 0:
        async with pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO trade_history (bot,asset_type,symbol,side,price,quantity,amount,strategy,pnl)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
            """, bot, "stock", symbol, action.upper(), float(price), float(qty), float(price * qty), strategy, pnl)

    fill_note = partial_fill_note(qty, requested_qty)
    # [AT] fix/late-fill-journal-and-finalize-guard: 아래 부가 처리(추적 등록·결정 연결·텔레그램·메모리·매매일지)는
    # 각각 예외를 삼키고 로그만 남긴다 — 하나가 실패해도 이후 단계(상태 정리·후속 흐름)를 막지 않는다.
    if fill_note and order_no and redis is not None:
        try:
            await register_partial_fill(
                redis, order_no=order_no, symbol=symbol, side=action.upper(), bot=bot,
                requested_qty=requested_qty, recorded_qty=qty, strategy=strategy,
                price=price, cost_basis_avg_price=pre_avg_price if not is_buy else None,
                decision_id=decision_id if is_buy else None,
                name=name, journal_source="auto",  # 원 체결 journal(log_journal_fn 기본 source)과 같은 값
            )
        except Exception as e:
            logger.warning(f"부분체결 추적 등록 실패(무시) [{symbol}]: {_safe_exc_text(e)}")
    if is_buy and decision_id and pool is not None and qty > 0:
        # [AT] feat/decision-fill-link: 체결 결과를 원 결정 행(features_json.fill)에 연결. 예외를 던지지 않는다.
        try:
            await link_fill(
                pool, symbol=symbol, side="buy", strategy=strategy, decision_id=decision_id,
                filled_qty=qty, avg_price=price, late=False,
                source="immediate" if label == "완료" else "recon",
                extra_fill=fill_extra)
        except Exception as e:
            logger.warning(f"체결→결정 연결 실패(무시) [{symbol}]: {_safe_exc_text(e)}")
    label_text = "일부 체결" if fill_note else label
    emoji = "📈" if action == "buy" else "📉"
    msg = (
        f"{emoji} <b>{name} {action_kr} {label_text}</b>\n"
        f"가격: {price:,}원 × {qty:.0f}주\n"
        f"금액: {price*qty:,.0f}원{pnl_text}\n"
        + (f"{fill_note}\n" if fill_note else "")
        + f"전략: {strategy}\n"
        f"한강뷰매니저 판단: {reply[:80]}"
    )
    try:
        await send_telegram_fn(msg)
    except Exception as e:
        logger.warning(f"체결 알림 전송 실패(무시) [{symbol}]: {_safe_exc_text(e)}")
    from common.telegram import CHANNEL_SLIM  # 지연 임포트(테스트 환경에 aiohttp 없어도 동작)
    if send_channel_fn and not CHANNEL_SLIM:
        # 매수·매도 체결 알림(개별)은 개인방+채널 둘 다 — 채널엔 한 줄 요약만(금액 없이
        # 가격·%만, [AT] feat/telegram-routing). CHANNEL_SLIM=True면 채널 요약은 보내지 않고
        # 개인방 알림(위 send_telegram_fn)은 그대로 유지한다([AT] feat/channel-slim).
        try:
            channel_line = f"{emoji} {name}({symbol}) {action_kr} {qty:.0f}주 @ {price:,.0f}원"
            if pnl_rate is not None:
                channel_line += f" ({pnl_rate:+.1f}%)"
            await send_channel_fn(channel_line)
        except Exception as e:
            logger.warning(f"채널 체결 요약 전송 실패: {_safe_exc_text(e)}")
    logger.info(f"✅ Jarvis 자동 {action_kr}({label_text}): {symbol} {price:,}원 × {qty}주")
    try:
        for k in ("cache:positions:stock", "cache:account:stock"):
            await redis.delete(k)
        if is_buy:
            await redis.delete(f"buy_fail_streak:{symbol}")
    except Exception:
        pass

    if invalidate_cache_fn:
        try:
            if asyncio.iscoroutinefunction(invalidate_cache_fn):
                await invalidate_cache_fn()
            else:
                invalidate_cache_fn()
        except Exception:
            pass

    if is_buy and bot == "stock_trader" and qty > 0 and pool is not None:
        # 매수 체결 확정 종목을 watchlist에 활성화([AT] fix/holdings-daily-collect) —
        # 채팅 수동매수 등으로 담은 종목이 watchlist에 없으면 일봉 수집 대상에서 빠져
        # 보유 중인데도 수집이 끊기는 사고로 이어진다. 실패해도 매수 기록·주문 흐름은
        # 막지 않는다(경고 로그만).
        try:
            from router.handlers import watchlist_handler
            await watchlist_handler.add_symbol(pool, symbol, name)
        except Exception as e:
            logger.warning(f"매수 체결 종목 watchlist 활성화 실패(무시) [{symbol}]: {e}")

    if save_trade_memory_fn:
        try:
            await save_trade_memory_fn(symbol=symbol, action=action_kr, price=float(price),
                                        amount=float(price * qty), result="성공", reason=reason)
        except Exception as e:
            logger.warning(f"매매 메모리 저장 실패(무시) [{symbol}]: {_safe_exc_text(e)}")
    try:
        await log_journal_fn(bot, symbol, name, action, strategy, reason,
                              "EXECUTE_SMALL" if is_small else "EXECUTE",
                              reply, True, True, price, qty,
                              low_price=low_price, surge_5d=surge_5d)
    except Exception as e:
        logger.warning(f"매매일지 기록 실패(무시) [{symbol}]: {_safe_exc_text(e)}")
    result = {"success": True, "executed": True, "jarvis_reply": reply}
    if pnl is not None:
        result["pnl"] = pnl
        result["pnl_rate"] = pnl_rate
    if fill_note:
        result["partial"] = True
        result["filled_qty"] = qty
        result["requested_qty"] = requested_qty
    return result


async def _alert_once_per_day(redis: Any, code: str, send_telegram_fn, text: str) -> None:
    """보호 규칙 차단 텔레그램을 하루 1회만 보낸다(Redis 키, 실패해도 조용히 무시)."""
    if redis is None or send_telegram_fn is None:
        return
    key = f"protective_alert:{code}:{datetime.now(timezone(timedelta(hours=9))).date().isoformat()}"
    try:
        if await redis.get(key):
            return
        await redis.setex(key, 36 * 3600, "1")
        await send_telegram_fn(text)
    except Exception as e:
        logger.warning(f"보호 규칙 알림 실패(무시) [{code}]: {e}")


def _record_surge_diag(signal: Dict[str, Any], diag: Dict[str, Any]) -> None:
    """surge_block 판정 진단(pct5/pct1/source/reason)을 signal["shadow_features"]에 덧붙인다(관찰 전용).
    shadow_features는 stark_decisions.features_json으로 저장된다. 매매 판단에는 쓰지 않는다."""
    try:
        feats = signal.get("shadow_features")
        if not isinstance(feats, dict):
            feats = {}
        feats = dict(feats)
        feats["surge_diag"] = {
            "pct5": None if diag.get("pct5") is None else round(float(diag["pct5"]), 2),
            "pct1": None if diag.get("pct1") is None else round(float(diag["pct1"]), 2),
            "source": diag.get("source"), "reason": diag.get("reason"), "cache": bool(diag.get("cache")),
        }
        signal["shadow_features"] = feats
    except Exception as e:
        logger.debug(f"surge 진단 기록 실패(무시): {e}")


async def _block_by_protective_rule(blocked: Dict[str, Any], *, signal: Dict[str, Any], decision: Dict[str, Any],
                                    pool: Any, redis: Any, send_telegram_fn, log_journal_fn) -> Dict[str, Any]:
    """daily_loss_limit / market_gate / surge_block 차단 공통 처리: stark_decisions + 매매일지 SKIP 기록, 텔레그램 1회/일."""
    symbol = signal["symbol"]
    name = signal.get("name") or symbol
    bot, action = signal.get("bot", "stock_trader"), signal.get("action", "buy")
    strategy, reason = signal.get("strategy", ""), signal.get("reason", "")
    price, qty = signal.get("price", 0), signal.get("qty", 0)
    reason_text = blocked["reason"]
    logger.info(f"⏭️ {reason_text} — 매수 SKIP: {symbol} ({name})")
    from stark.decision_logger import log_decision
    await log_decision(
        pool, symbol, "SKIP", name=name, confidence=decision.get("confidence", 0.0),
        reason=reason_text, rationale=f"실행 레이어 보호 규칙: {blocked['blocked']}",
        strategy=strategy, source="execution_guard", features=signal.get("shadow_features"),
        executed=False, order_success=None, price=float(price), quantity=float(qty),
    )
    if log_journal_fn:
        await log_journal_fn(bot, symbol, name, action, strategy, reason,
                             "SKIP", reason_text, False, False, price, qty)
    await _alert_once_per_day(
        redis, blocked.get("alert_key") or blocked["blocked"], send_telegram_fn,
        blocked.get("alert_text") or
        f"🛡 <b>보호 규칙 발동</b>\n{reason_text}\n(오늘 같은 규칙의 추가 차단은 알리지 않습니다)")
    return {"success": True, "executed": False, "skipped": True, "blocked": blocked["blocked"],
            "reason": reason_text, "jarvis_reply": decision.get("reply", "")}


async def execute(
    signal: Dict[str, Any],
    decision: Dict[str, Any],
    *,
    pool: Any,
    redis: Any,
    kis_order_fn,
    send_telegram_fn,
    log_journal_fn,
    save_trade_memory_fn,
    code_to_name_fn,
    get_positions_fn: Optional[Any] = None,
    max_positions: Optional[int] = None,
    invalidate_cache_fn: Optional[Any] = None,
    send_channel_fn: Optional[Any] = None,
    get_market_index_fn: Optional[Any] = None,
    get_kis_token_fn: Optional[Any] = None,
) -> Dict[str, Any]:
    """decision_engine이 EXECUTE/EXECUTE_SMALL로 승인한 신호를 실제 KIS 주문으로 집행.
    signal["qty"]는 호출부가 이미 EXECUTE_SMALL 절반 수량 보정을 마친 값이어야 한다
    (코인 경로와 수량 보정 로직을 공유해야 해서 dashboard/main.py 쪽에서 한 번만 수행)."""
    symbol = signal["symbol"]
    name = signal.get("name") or symbol
    bot = signal.get("bot", "stock_trader")
    action = signal.get("action", "buy")
    action_kr = "매수" if action == "buy" else "매도"
    price = signal.get("price", 0)
    qty = signal.get("qty", 0)
    strategy = signal.get("strategy", "")
    reason = signal.get("reason", "")
    is_small = decision.get("is_small", False)
    reply = decision.get("reply", "")
    is_buy = action in ("buy", "BUY")
    # 진입위험 관찰(shadow) 플래그 — 매수·stock_trader가 아니면 기본값(False) 그대로 둔다
    # ([AT] feat/entry-risk-shadow, 차단 없음).
    entry_risk = {"low_price": False, "surge_5d": False}

    # (2) 매수 판단과 주문을 하나의 Lock으로 직렬화 — 매도는 이 락과 무관하게 즉시 진행된다
    # (손절·익절이 매수 처리 대기 때문에 지연되면 안 됨, [AT] fix/buy-lock-chat-path).
    async with buy_lock_scope(is_buy):
        # (0) 직전 같은 종목·같은 방향 주문이 응답불명(uncertain) 상태로 끝나 재확인 대기
        # 중이면 중복 주문을 막는다 ([AT] order-result-reconcile)
        if redis is not None and await check_order_uncertain_block(symbol, is_buy, redis):
            reason_text = "직전 주문 결과 확인 중"
            logger.info(f"⏸️ {reason_text} — 주문 보류: {symbol}")
            if log_journal_fn:
                await log_journal_fn(bot, symbol, name, action, strategy, reason,
                                     "SKIP", reason_text, False, False, price, qty)
            return {
                "success": True,
                "executed": False,
                "skipped": True,
                "blocked": "order_uncertain_pending",
                "reason": reason_text,
                "jarvis_reply": reply,
            }

        # (1) 매수 경로에서 주문 직전에 보유 종목수 한도(fail-closed) + 물타기 정책을
        # 한 곳에서 검사 (check_buy_position_limits — buy_gate()와 공용)
        if is_buy and bot == "stock_trader" and get_positions_fn is not None:
            limit = max_positions
            if limit is None:
                limit = signal.get("max_positions")
            blocked = await check_buy_position_limits(
                symbol, price, pool=pool, redis=redis, bot=bot,
                get_positions_fn=get_positions_fn, max_positions=limit,
                send_telegram_fn=send_telegram_fn, name=name, strategy=strategy, qty=qty,
                log_reentry_decision=False,  # 아래 공통 SKIP 기록이 남기므로 중복 방지
            )
            if blocked:
                block_code = blocked["blocked"]
                reason_text = blocked["reason"]
                logger.info(f"⏭️ {reason_text} — 매수 SKIP: {symbol} ({name})")

                if block_code == "positions_check_failed":
                    rationale = "실행 레이어 안전장치: KIS 보유 종목수 확인 실패/예외/stale 상태로 매수 차단(fail-closed)"
                elif block_code == "max_positions_limit":
                    rationale = f"실행 레이어 안전장치: 최대 보유 종목수({blocked.get('limit')}) 도달로 인한 매수 차단"
                elif block_code == REENTRY_BLOCK_CODE:
                    rationale = "실행 레이어 안전장치: 당일 매도 종목 재매수 차단(reentry_same_day)"
                else:
                    rationale = f"실행 레이어 안전장치: 보유중 종목 추가매수(물타기) 정책 위반({block_code})"

                from stark.decision_logger import log_decision
                await log_decision(
                    pool, symbol, "SKIP",
                    name=name,
                    confidence=decision.get("confidence", 0.0),
                    reason=reason_text,
                    rationale=rationale,
                    strategy=strategy,
                    source="execution_guard",
                    features=signal.get("shadow_features"),
                    executed=False,
                    order_success=None,
                    price=float(price),
                    quantity=float(qty),
                )

                if log_journal_fn:
                    await log_journal_fn(bot, symbol, name, action, strategy, reason,
                                         "SKIP", reason_text, False, False, price, qty)

                return {
                    "success": True,
                    "executed": False,
                    "skipped": True,
                    "blocked": block_code,
                    "reason": reason_text,
                    "jarvis_reply": reply,
                }

        # (1-0) 보호 규칙 ([AT] feat/protective-rules, PM 승인): 일일 손실 한도 -> 시장 게이트 -> 급등주 차단 순.
        # 조회 실패는 모두 fail-open(차단 안 함) — protective_rules가 보장한다.
        if is_buy and bot == "stock_trader":
            _surge_diag: Dict[str, Any] = {}
            for _check in (
                lambda: protective_rules.check_daily_loss_limit(pool, get_positions_fn),
                lambda: protective_rules.check_market_gate(get_market_index_fn),
                lambda: check_surge_block(
                    symbol, price, pool=pool, redis=redis, get_kis_token_fn=get_kis_token_fn,
                    fail_closed=surge_fail_closed_enabled(), diag_out=_surge_diag),
            ):
                try:
                    _blocked = await _check()
                except Exception as e:
                    logger.warning(f"보호 규칙 검사 오류(fail-open): {e}")
                    _blocked = None
                if _surge_diag:
                    _record_surge_diag(signal, _surge_diag)
                if _blocked:
                    return await _block_by_protective_rule(
                        _blocked, signal=signal, decision=decision, pool=pool, redis=redis,
                        send_telegram_fn=send_telegram_fn, log_journal_fn=log_journal_fn)

        # (1a) 종목당 비중 상한 — 매수 후 예상 비중(기존 보유분 포함)이 상한을 넘으면 AI
        # 자동매수를 차단하지 않고 수량을 상한 안으로 줄여 진행한다([AT]
        # fix/sizing-exceeds-single-stock-cap, PM 지시). 줄인 결과가 1주 미만이면
        # size_below_one_share로 차단한다. 한도 값은 변경하지 않는다. 총자산 조회 실패 시에는
        # 조정하지 않고 경고만 남긴다(resolve_single_stock_cap_qty()가 보장, fail-open).
        if is_buy and bot == "stock_trader" and get_positions_fn is not None:
            cap_adj = await resolve_single_stock_cap_qty(
                symbol, price, qty, get_positions_fn=get_positions_fn,
            )
            if cap_adj and cap_adj["qty"] >= 1:
                orig_qty, new_qty = cap_adj["original_qty"], cap_adj["qty"]
                note = (
                    f"size_reduced_to_cap: 종목당 비중 상한 {cap_adj['limit']:.1f}% 적용 "
                    f"수량 {orig_qty}주 -> {new_qty}주 (원래 예상 비중 {cap_adj['projected_pct']:.1f}%, "
                    f"기존 보유 {cap_adj['current_value']:,.0f}원)"
                )
                logger.info(f"📉 {note}: {symbol} ({name})")
                from stark.decision_logger import log_decision
                await log_decision(
                    pool, symbol, "SIZE_REDUCED",
                    name=name,
                    confidence=decision.get("confidence", 0.0),
                    reason=note,
                    rationale="실행 레이어 안전장치: 종목당 비중 상한 초과분을 차단하지 않고 수량 축소",
                    strategy=strategy,
                    source="execution_guard",
                    features=signal.get("shadow_features"),
                    executed=False,
                    order_success=None,
                    price=float(price),
                    quantity=float(new_qty),
                )
                qty = new_qty
                signal["qty"] = new_qty
                reason = f"{reason} | {note}" if reason else note
            elif cap_adj:
                reason_text = (
                    f"size_below_one_share: 종목당 비중 상한 {cap_adj['limit']:.1f}% 안에서 "
                    f"살 수 있는 수량이 1주 미만 (원래 {cap_adj['original_qty']}주, "
                    f"예상 비중 {cap_adj['projected_pct']:.1f}%, 기존 보유 {cap_adj['current_value']:,.0f}원)"
                )
                logger.info(f"⏭️ {reason_text} — 매수 SKIP: {symbol} ({name})")

                from stark.decision_logger import log_decision
                await log_decision(
                    pool, symbol, "SKIP",
                    name=name,
                    confidence=decision.get("confidence", 0.0),
                    reason=reason_text,
                    rationale=(
                        "실행 레이어 안전장치: 사이징(size_below_one_share) — 종목당 비중 상한 "
                        "안으로 수량을 줄이면 1주 미만이라 매수 차단"
                    ),
                    strategy=strategy,
                    source="execution_guard",
                    features=signal.get("shadow_features"),
                    executed=False,
                    order_success=None,
                    price=float(price),
                    quantity=float(cap_adj["original_qty"]),
                )

                if log_journal_fn:
                    await log_journal_fn(bot, symbol, name, action, strategy, reason,
                                         "SKIP", reason_text, False, False, price, qty)

                return {
                    "success": True,
                    "executed": False,
                    "skipped": True,
                    "blocked": "size_below_one_share",
                    "reason": reason_text,
                    "jarvis_reply": reply,
                }

        # (1b) 모멘텀 게이트 — 직전 N거래일 수익률(종가 기준)이 임계값(기본 0%) 미달이면
        # AI 자동매수를 차단한다(가격 하한 필터는 데이터로 뒷받침되지 않아 제외, PM 지시).
        # 수동 채팅매수·제안승인 매수는 여기를 지나지 않고 차단하지 않는다(경고만 붙음,
        # router/handlers/order_handler.py 쪽 처리). 종가 데이터 부족/조회 실패 시에는
        # 기존 동작을 유지한다(새로 차단하지 않음) — check_momentum()이 이를 보장한다.
        if is_buy and bot == "stock_trader":
            momentum = await check_momentum(symbol, pool=pool, redis=redis)
            if momentum["is_drop"]:
                reason_text = (
                    f"momentum_gate: 직전 {momentum['lookback_days']}거래일 수익률 "
                    f"{momentum['pct']:.2f}% (< {momentum['drop_threshold_pct']:.2f}%)"
                )
                logger.info(f"⏭️ {reason_text} — 매수 SKIP: {symbol} ({name})")

                from stark.decision_logger import log_decision
                await log_decision(
                    pool, symbol, "SKIP",
                    name=name,
                    confidence=decision.get("confidence", 0.0),
                    reason=reason_text,
                    rationale=(
                        "실행 레이어 안전장치: 모멘텀 게이트(momentum_gate) — "
                        f"직전 {momentum['lookback_days']}거래일 수익률이 음수(또는 기준 미달)라 "
                        "자동매수 차단"
                    ),
                    strategy=strategy,
                    source="execution_guard",
                    features=signal.get("shadow_features"),
                    executed=False,
                    order_success=None,
                    price=float(price),
                    quantity=float(qty),
                )

                if log_journal_fn:
                    await log_journal_fn(bot, symbol, name, action, strategy, reason,
                                         "SKIP", reason_text, False, False, price, qty)

                return {
                    "success": True,
                    "executed": False,
                    "skipped": True,
                    "blocked": "momentum_gate",
                    "reason": reason_text,
                    "jarvis_reply": reply,
                }
            if momentum["is_shadow"]:
                # 차단하지 않음 — 과열 사후평가용 shadow 로그만 남긴다.
                logger.info(
                    f"🔥 모멘텀 과열 shadow [{symbol}] 직전 {momentum['lookback_days']}거래일 "
                    f"수익률 {momentum['pct']:.2f}% (>= {momentum['shadow_threshold_pct']:.2f}%) "
                    f"— 매수는 정상 진행"
                )

            # 진입위험 관찰(shadow) — 차단하지 않음([AT] feat/entry-risk-shadow). 계산 자체가
            # 예외를 던져도 매수 흐름을 막지 않도록 한 번 더 감싼다(fail-open 이중 보장).
            try:
                entry_risk = await check_entry_risk_shadow(symbol, price, pool=pool, redis=redis)
            except Exception as e:
                logger.warning(f"entry_risk_shadow 계산 실패(무시, 매수 영향 없음) [{symbol}]: {e}")
                entry_risk = {"low_price": False, "surge_5d": False, "surge_5d_pct": None}
            if entry_risk["low_price"] or entry_risk["surge_5d"]:
                logger.info(
                    f"🔎 진입위험 관찰 shadow [{symbol}] low_price={entry_risk['low_price']} "
                    f"surge_5d={entry_risk['surge_5d']}"
                    + (f"(직전 5거래일 수익률 {entry_risk['surge_5d_pct']:.2f}%)"
                       if entry_risk.get("surge_5d_pct") is not None else "")
                    + " — 매수는 정상 진행(차단 없음)"
                )

        # 주문 전 보유 현황 사전 조회 — (a) 매도 손익(pnl) 계산용 평단가: 주문 성공 후에
        # 조회하면 전량 매도 시 이미 보유 목록에서 빠져 avg_price를 못 구해 pnl=None이 되므로
        # 주문 전에 미리 조회해 둔다. (b) 보유 수량(pre_qty): 주문 응답이 불명(uncertain)일 때
        # 체결 여부를 판정할 기준값([AT] order-result-reconcile). 조회 실패/미보유 시 None으로
        # 두고 주문 자체는 그대로 진행(안전 우선 원칙).
        pre_avg_price = None
        pre_qty = None
        if bot == "stock_trader" and get_positions_fn is not None:
            try:
                pos_res = await get_positions_fn()
                if isinstance(pos_res, dict) and pos_res.get("success", False):
                    pos_row = next(
                        (p for p in (pos_res.get("data") or [])
                         if isinstance(p, dict) and p.get("symbol") == symbol),
                        None,
                    )
                    pre_qty = float(pos_row.get("qty", 0) or 0) if pos_row else 0.0
                    if not is_buy:
                        pre_avg_price = float(pos_row.get("avg_price", 0) or 0) if pos_row else 0.0
            except Exception as e:
                logger.warning(f"주문 전 보유 현황 조회 실패 [{symbol}]: {e}")

        order = await kis_order_fn(symbol, int(price), int(qty), is_buy)

        if order.get("success") and not order.get("fill_unconfirmed"):
            filled_qty = resolve_filled_quantity(order, qty)
            # [AT] fix/overfill-detection: 체결 수량이 주문 수량보다 크면 감지·경고만 한다(기록값은 그대로).
            # 로그·알림 실패는 report_overfill 안에서 격리되고, 결정 행 표시는 fill_extra로 link_fill에 전달한다.
            _fill_extra = None
            try:
                await report_overfill(symbol=symbol, name=name, side=action, requested_qty=qty,
                                      filled_qty=filled_qty, order_no=order.get("order_no"),
                                      redis=redis, send_telegram_fn=send_telegram_fn, source="자동매매")
                _fill_extra = overfill_fill_extra(filled_qty, qty)
            except Exception as e:
                logger.warning(f"과다 체결 감지 실패(무시) [{symbol}]: {_safe_exc_text(e)}")
            return await _finalize_filled_order(
                symbol=symbol, name=name, bot=bot, action=action, action_kr=action_kr,
                price=price, qty=filled_qty, requested_qty=qty, strategy=strategy, reason=reason,
                is_buy=is_buy, is_small=is_small, reply=reply, pre_avg_price=pre_avg_price,
                pool=pool, redis=redis, send_telegram_fn=send_telegram_fn,
                log_journal_fn=log_journal_fn, save_trade_memory_fn=save_trade_memory_fn,
                invalidate_cache_fn=invalidate_cache_fn, send_channel_fn=send_channel_fn,
                order_no=order.get("order_no"), avg_fill_price=order.get("avg_fill_price"),
                low_price=entry_risk["low_price"], surge_5d=entry_risk["surge_5d"],
                decision_id=(decision or {}).get("decision_id"), fill_extra=_fill_extra,
            )

        if order.get("uncertain") or order.get("fill_unconfirmed"):
            # fill_unconfirmed(주문은 접수됐으나 체결조회 API 자체가 실패해 수량 판정 불가)도
            # uncertain과 동일하게 보유수량 재확인으로 실제 체결 여부를 판정한다 — 체결 수량을
            # 모르는 채로 주문 수량을 그대로 "체결 완료"로 단정하면 안 된다([AT] fix/record-filled-qty).
            logger.warning(f"⚠️ 주문 응답 불명 [{symbol}] — 보유 수량 재확인 시작: {order.get('error')}")
            recon = await reconcile_uncertain_order(
                symbol, is_buy, pre_qty=pre_qty, get_positions_fn=get_positions_fn,
                invalidate_cache_fn=invalidate_cache_fn, redis=redis,
                bot=bot, name=name, qty=qty, price=price, strategy=strategy,
                reason=reason, reply=reply, order_no=order.get("order_no"),
                pre_avg_price=pre_avg_price, decision_id=(decision or {}).get("decision_id"),
            )
            if recon["status"] == "filled":
                diff_qty = recon.get("qty_diff") or qty
                return await _finalize_filled_order(
                    symbol=symbol, name=name, bot=bot, action=action, action_kr=action_kr,
                    price=price, qty=diff_qty, requested_qty=qty, strategy=strategy, reason=reason,
                    is_buy=is_buy, is_small=is_small, reply=reply, pre_avg_price=pre_avg_price,
                    pool=pool, redis=redis, send_telegram_fn=send_telegram_fn,
                    log_journal_fn=log_journal_fn, save_trade_memory_fn=save_trade_memory_fn,
                    invalidate_cache_fn=invalidate_cache_fn, label="체결 확인(응답 지연)",
                    send_channel_fn=send_channel_fn,
                    low_price=entry_risk["low_price"], surge_5d=entry_risk["surge_5d"],
                    decision_id=(decision or {}).get("decision_id"),
                )
            reason_text = "주문 결과 불명 — 보유 수량 변화 없음"
            logger.warning(f"⚠️ {reason_text}: {symbol}")
            await send_telegram_fn(
                f"⚠️ {name} {action_kr} 결과 불명 — 보유 수량 변화 없음. "
                f"미체결일 수 있으니 포트폴리오에서 확인 후 재지시하세요")
            await log_journal_fn(bot, symbol, name, action, strategy, reason,
                                  "EXECUTE_SMALL" if is_small else "EXECUTE",
                                  reply, True, False, price, qty)
            # 실패 억제(buy_fail_suppress 등)는 걸지 않는다 — 결과가 불명확할 뿐 실패가
            # 확정된 게 아니므로, 재지시가 들어오면 바로 다시 시도할 수 있어야 한다
            # (중복 주문 자체는 reconcile_uncertain_order가 건 order_uncertain 키가 막는다).
            return {"success": False, "executed": False, "uncertain": True, "reason": reason_text}

    err = str(order.get("error") or "")
    disp = await code_to_name_fn(symbol)

    from common.alert_throttle import check_cause_fail_throttle
    should_send, summary_disp = await check_cause_fail_throttle(
        action_kr, symbol, disp, err, min_interval_sec=3600, redis_client=redis
    )

    if action in ("sell", "SELL"):
        # '잔고 없음' 류 실패는 당일(6시간) 재시도·재알림 차단
        is_no_balance = any(k in err for k in ("잔고", "보유", "수량이 부족", "매도가능"))
        suppress_key = f"sell_fail_suppress:{symbol}"
        ttl = 6 * 3600 if is_no_balance else 1800  # 잔고 부족은 6시간, 일반 실패(손절 실패 등)는 30분
        try:
            already = await redis.get(suppress_key)
        except Exception:
            already = None
        if not already:
            try:
                await redis.setex(suppress_key, ttl, "1")
            except Exception:
                pass

        if should_send:
            if is_no_balance:
                await send_telegram_fn(
                    f"❌ {summary_disp} {action_kr} 실패\n{err}\n"
                    f"⚠️ 시스템 보유목록과 KIS 실계좌가 불일치할 수 있어요. "
                    f"보유목록 새로고침 후 계속 보이면 알려주세요. (당일 재시도 중단)")
            else:
                await send_telegram_fn(
                    f"❌ {summary_disp} {action_kr} 실패 (30분간 재시도 억제)\n{err}")
    else:
        # 매수 실패: 사유별 억제 시간 차등 적용(속도제한은 짧게, 연속 실패는 점진 확대) +
        # 원인 기준 스로틀(1시간 1건 묶음, N종목 요약)
        suppress_sec, fail_count = await _compute_buy_fail_suppress_sec(symbol, err, redis)
        suppress_key = f"buy_fail_suppress:{symbol}"
        try:
            already = await redis.get(suppress_key)
        except Exception:
            already = None
        if not already:
            try:
                await redis.setex(suppress_key, suppress_sec, "1")
            except Exception:
                pass

        if should_send:
            await send_telegram_fn(
                f"❌ {summary_disp} {action_kr} 실패 "
                f"({_format_suppress_sec(suppress_sec)} 재시도 억제, 연속 {fail_count}회)\n{err}")

    await log_journal_fn(bot, symbol, name, action, strategy, reason,
                          "EXECUTE_SMALL" if is_small else "EXECUTE",
                          reply, True, False, price, qty)
    return {"success": False, "executed": False, "error": order.get("error")}


# 투자경고/VI 미발동(정상) 기준값. mrkt_warn_cls_code는 stock_trader/main.py(1316행)와 동일하게
# "00"만 정상으로 본다. vi_cls_code는 코드베이스 내 실측 응답(tests/test_kis_market_warning.py)에서
# 정상 종목이 "N"으로 관측된 값만 확인되어 있어("확인 필요": 그 외 "발동" 코드 전체 목록은 KIS
# 공식 문서로 교차검증 필요) 그 외 값(빈 문자열 포함)은 보수적으로 차단한다.
_MRKT_WARN_OK_CODE = "00"
_VI_OK_CODE = "N"

# buy_gate()가 반환하는 차단 사유 코드 → 채팅 응답에 노출할 문구.
_PRECHECK_REASON_TEXT = {
    "buy_fail_suppress": "최근 매수 실패로 재시도가 잠시 제한돼 있어요",
    "bad_disclosure": "악재성 공시 종목이라 매수할 수 없습니다",
    "daily_stop_loss_limit": "당일 손절 2회 이상으로 오늘 신규 매수가 차단됐습니다",
}


async def buy_gate(
    symbol: str, price: float, *, pool: Any, redis: Any, bot: str = "stock_trader",
    get_positions_fn: Optional[Any] = None, get_market_warning_fn: Optional[Any] = None,
    max_positions: Optional[int] = None, allow_missing_deps: bool = False,
    send_telegram_fn: Optional[Any] = None, name: Optional[str] = None, qty: Optional[float] = None,
) -> Optional[Dict[str, str]]:
    """채팅 직접 매수(router/handlers/order_handler.handle_trade_command) 전용 매수 관문.
    신호 경로(stark/execution_guard.precheck + execute() 내 보유종목수/물타기 체크)와 동일한
    안전장치를 한 곳에서 검사한다(PM 지시, [AT] buy-gate-unification — router/handlers/
    order_handler.py가 execution_guard를 전혀 거치지 않아 신규·추가매수 안전장치가 채팅
    경로에서는 한 번도 적용되지 않았던 문제를 고친다).

    검사 순서: (1) precheck — 매수 실패 억제/악재성 공시/당일 손절 2회, (2) 보유 종목수
    한도(fail-closed)·물타기 정책(check_buy_position_limits), (3) 투자경고/VI 상태
    (fail-closed — 조회 실패 시 차단).

    get_positions_fn/get_market_warning_fn은 운영 ctx에서 반드시 주입해야 한다. 둘 중
    하나라도 None이면 조용히 건너뛰는 fail-open이 되지 않도록 기본적으로 매수를 차단한다
    (allow_missing_deps=True는 두 의존성과 무관한 분기만 검증하는 테스트 전용 플래그).

    반환: 통과 시 None. 차단 시 {"blocked": 사유코드, "reason": 사람이 읽을 문구}."""
    blocked = await precheck(symbol, "buy", bot, pool=pool, redis=redis)
    if blocked:
        if "error" in blocked:
            return {"blocked": "precheck_error", "reason": blocked["error"]}
        code = blocked.get("blocked", "precheck_blocked")
        return {"blocked": code, "reason": _PRECHECK_REASON_TEXT.get(code, "안전장치에 의해 매수가 차단됐습니다")}

    if get_positions_fn is None or get_market_warning_fn is None:
        if not allow_missing_deps:
            logger.error(
                f"buy_gate 의존성 누락(fail-closed) [{symbol}]: "
                f"get_positions_fn={'O' if get_positions_fn else 'X'}, "
                f"get_market_warning_fn={'O' if get_market_warning_fn else 'X'}"
            )
            return {"blocked": "gate_dependency_missing", "reason": "종목 상태 확인 실패 — 잠시 후 다시 시도"}

    if get_positions_fn is not None:
        position_blocked = await check_buy_position_limits(
            symbol, price, pool=pool, redis=redis, bot=bot,
            get_positions_fn=get_positions_fn, max_positions=max_positions,
            send_telegram_fn=send_telegram_fn, name=name, qty=qty,
        )
        if position_blocked:
            return position_blocked

    if get_market_warning_fn is not None:
        try:
            warning = await get_market_warning_fn(symbol)
        except Exception as e:
            logger.warning(f"투자경고/VI 조회 예외(안전을 위해 매수 차단) [{symbol}]: {e}")
            warning = None
        if not warning:
            return {"blocked": "market_warning_check_failed", "reason": "종목 상태 확인 실패 — 잠시 후 다시 시도"}
        warn_code = warning.get("mrkt_warn_cls_code", "")
        if warn_code != _MRKT_WARN_OK_CODE:
            return {"blocked": "investment_warning", "reason": "투자경고 종목이라 매수할 수 없습니다"}
        vi_code = warning.get("vi_cls_code", "")
        if vi_code != _VI_OK_CODE:
            return {"blocked": "vi_triggered", "reason": "VI(변동성완화장치) 발동 종목이라 매수할 수 없습니다"}

    return None
