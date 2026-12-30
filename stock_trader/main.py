"""
stock-trader — AutoTrader
한국주식 자동매매 메인 프로세스
DB에서 전략 설정 읽기 + Redis 실시간 전략 변경 구독
"""
import asyncio
import json
import logging
import signal
import os
from datetime import datetime, time, timezone, timedelta

from common.config import config, compute_total_pnl
from common.database import db, cache
from common import position_sizing
from common import protective_rules
from common.fill_recording import resolve_fill_price
from common.late_fill_tracker import register_partial_fill
from common.rule_exit_journal import (
    log_rule_exit_journal, RULE_EXIT_KIND_STOP_LOSS, RULE_EXIT_KIND_EOD_CUT)
from common.exit_decision_log import log_exit_judgment
from common import exit_shadow_log
from common.market_calendar import is_trading_day, is_calendar_stale, CALENDAR_COVERS_THROUGH
from kis_trader import KISTrader
from ml_report import build_ml_report_text
from strategy.ma_cross import MACrossStrategy, MACrossConfig
from strategy.rsi import RSIStrategy, RSIConfig
from strategy.bollinger import BollingerStrategy, BollingerConfig

import time as _time

class KSTFormatter(logging.Formatter):
    def converter(self, timestamp):
        return _time.gmtime(timestamp + 9 * 3600)

_fmt = KSTFormatter(
    fmt="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logging.basicConfig(level=logging.INFO)
logging.root.handlers[0].setFormatter(_fmt)
logger = logging.getLogger("stock-trader")

MARKET_OPEN   = time(9, 0)
MARKET_CLOSE  = time(15, 30)
ML_TRAIN_TIME = time(15, 40)
ML_TRAINED_KEY_TTL_SEC = 3 * 86400  # ml:trained:{KST날짜} 키 만료 (3일)
BALANCE_SNAPSHOT_WINDOW_START = time(15, 35)
BALANCE_SNAPSHOT_WINDOW_END   = time(16, 30)
BALANCE_SNAPSHOT_RETRY_SEC = 60

KST = timezone(timedelta(hours=9))

async def _resolve_stock_name(symbol: str) -> str:
    """종목코드 → 종목명 (dashboard 조회, 실패 시 코드 그대로)"""
    try:
        import aiohttp as http
        async with http.ClientSession() as session:
            resp = await session.get(f"{DASHBOARD_URL}/api/stock/name",
                                      params={"code": symbol}, timeout=http.ClientTimeout(total=5))
            data = await resp.json()
            return data.get("name") or symbol
    except Exception:
        return symbol

DASHBOARD_URL = os.getenv("DASHBOARD_URL", "https://dashboard-production-65e3.up.railway.app")


_STOP_LOSS_WARN_LAST: dict = {}  # raw 값 -> 마지막 경고 시각(1시간 스로틀)


def _sl_ratio(params: dict, key_missing_default_pct: float, name: str) -> float:
    """build_strategy용 손절 비율(음수). 키가 없으면 전략별 기존 기본값, 있으면 안전 범위 검증 후
    비정상이면 DEFAULT_STOP_LOSS_PCT 폴백(경고)."""
    raw = params.get("stop_loss")
    if raw is None:
        return float(key_missing_default_pct) / 100
    return -_resolve_stop_loss_pct(raw, f"손절선 {name}") / 100


def _resolve_stop_loss_pct(raw, where: str = ""):
    """strategy_config.stop_loss를 사이징·손절에 쓸 양수 퍼센트로 해석한다([AT]
    fix/strategy-config-guard). 안전 범위(2~15%) 밖이거나 숫자가 아니면 DEFAULT_STOP_LOSS_PCT로
    폴백하고 로그 + 텔레그램 경고(같은 값은 1시간에 1회)를 남긴다. raw=None(키 없음)은 기본값."""
    pct, ok = position_sizing.resolve_stop_loss_pct(raw)
    if not ok:
        logger.warning(f"⚠️ stop_loss 설정값 비정상({raw!r}, {where}) — 안전 범위 "
                       f"{position_sizing.STOP_LOSS_MIN_PCT:g}~{position_sizing.STOP_LOSS_MAX_PCT:g}% 밖이라 "
                       f"기본 {pct:g}%로 폴백")
        now = _time.time()
        key = repr(raw)
        if now - _STOP_LOSS_WARN_LAST.get(key, 0) > 3600:
            _STOP_LOSS_WARN_LAST[key] = now
            try:
                loop = asyncio.get_running_loop()
                from common.telegram import notify_error
                loop.create_task(notify_error(
                    "stock_trader",
                    f"strategy_config stop_loss={raw!r}는 안전 범위({position_sizing.STOP_LOSS_MIN_PCT:g}~"
                    f"{position_sizing.STOP_LOSS_MAX_PCT:g}%) 밖입니다. 사이징·손절에 기본 {pct:g}%를 "
                    f"대신 사용합니다. 설정 확인이 필요합니다. ({where})"))
            except Exception:
                pass
    return pct


class StockTrader:
    # 차등 익절 정책 구간 (PM 승인, 2026-09-29): 손절 -7% 대비 익절 구간이 좁아
    # 손익비가 불리했던 문제 개선. +10% 이상은 2단계(PM 승인, 착수 승인 2026-09-29)로
    # 절반확정·트레일링 스탑을 구현.
    EXIT_BAND_HOLD            = "HOLD"             # <1%: 판단 근거 부족, 보유 유지
    EXIT_BAND_SIGNAL_CHECK    = "SIGNAL_CHECK"     # 1~5%: 진입 신호 유지 여부로 보유/전량매도 판단
    EXIT_BAND_AI_JUDGE        = "AI_JUDGE"         # 5~10%: 자비스 AI HOLD/HALF/ALL 판단
    EXIT_BAND_HALF_LOCK_TRAIL = "HALF_LOCK_TRAIL"  # 10%~: 절반 즉시 확정 + 잔여 트레일링 스탑

    # 트레일링 스탑 발동 기준: 잔여 보유분의 고점 대비 하락률(퍼센트 포인트)
    TRAILING_STOP_PCT = 3.0

    # ── 리스크 기반 포지션 사이징 (PM 승인, 2026-09-30) ──────────────
    # ML 정확도(42~64%)가 확신도 기반 사이징의 근거가 되기엔 약해 "종목당 최대 손실 고정"
    # 방식으로 재설계: 기본 매수금액 = 자산 × RISK_PER_TRADE_PCT ÷ |손절률|.
    # 손절률은 strategy_config.stop_loss 를 쓰고, 값이 없을 때만 이 참고용 폴백값(-7%, 실제
    # 활성 전략의 stop_loss와 다를 수 있음)을 쓴다.
    # 실제 계산 로직은 common/position_sizing.py로 이관(order_handler.py와 공용, 중복 구현 금지).
    DEFAULT_STOP_LOSS_PCT = position_sizing.DEFAULT_STOP_LOSS_PCT
    VOLATILITY_BANDS = position_sizing.VOLATILITY_BANDS
    VOLATILITY_MULT_HIGH = position_sizing.VOLATILITY_MULT_HIGH
    VOLATILITY_MULT_FALLBACK = position_sizing.VOLATILITY_MULT_FALLBACK
    ATR_PERIOD = position_sizing.ATR_PERIOD

    # [AT] feat/six-hour-report-readable (PM 승인): 거래 0건 + 장시간이 전혀 포함되지
    # 않는 구간(00:00·06:00 전송분, 주말)이면 6시간 리포트 전송을 건너뛴다. False로 끌 수 있다.
    SIX_HOUR_REPORT_SKIP_IDLE = True

    def __init__(self):
        self.running    = False
        self.trader     = KISTrader()
        self.positions  = {}
        self.strategies = {}
        self.ml_trained_date = None
        self._selling   = set()  # 현재 매도 처리중인 심볼 (동시 매도 주문 충돌 방지)
        self._shadow_tasks = set()   # [AT] feat/exit-shadow-judgment: 진행 중 shadow 태스크(GC 방지)
        self._shadow_peak_known = set()  # shadow_peak 를 추적 중인 종목(청산 시 키 삭제용)
        self._safety_net_checked_date = None  # 달력 미반영 휴장일 안전망, 하루 1회만 확인
        self._safety_net_holiday_date = None  # 안전망이 휴장으로 판정한 날짜 — 그날은 사이클 전체 스킵
        self._calendar_stale_warned_date = None  # 달력 커버 범위 초과 경고, 하루 1회만 로그
        self._positions_fail_count = 0  # 보유 포지션 조회 연속 실패 횟수 ([AT] fix/positions-fetch-failure)
        self._eod_cut_date = None  # 마감 전 손실 정리를 시도한 날짜(하루 1회) [AT] feat/protective-rules

    # ── DB에서 전략 설정 로드 ────────────────────────────
    async def load_strategies(self):
        try:
            async with db.pool.acquire() as conn:
                rows = await conn.fetch(
                    "SELECT name, is_active, params FROM strategy_config WHERE bot='stock_trader'"
                )
            self.strategies = {}
            for r in rows:
                params = r["params"]
                if isinstance(params, str):
                    params = json.loads(params)
                self.strategies[r["name"]] = {
                    "is_active": r["is_active"],
                    "params":    params or {},
                }
            active = [n for n, s in self.strategies.items() if s["is_active"]]
            logger.info(f"📋 전략 로드 완료: {active}")
        except Exception as e:
            logger.error(f"전략 로드 실패: {e}")

    def get_all_active_strategies(self):
        return [(name, s["params"]) for name, s in self.strategies.items() if s["is_active"]]

    def _active_stop_loss_display(self) -> str:
        """알림·AI 프롬프트 문구용 손절선 표시값("-5%" 형태). strategy_config 활성 전략의
        stop_loss를 그대로 쓰고, 활성 전략이 없을 때만 참고용 폴백(DEFAULT_STOP_LOSS_PCT)을
        쓴다(_six_hour_report가 쓰는 폴백과 동일한 규칙 — [AT] fix/stoploss-text-from-config)."""
        stop_loss = -self.DEFAULT_STOP_LOSS_PCT
        active = self.get_all_active_strategies()
        if active:
            _, first_params = active[0]
            stop_loss = float(first_params.get("stop_loss", stop_loss))
        return f"{stop_loss:+.0f}%"

    async def _warn_if_position_sizing_exceeds_equity(self):
        """리스크 기반 사이징(PM 승인, 2026-09-30) 정합성 점검: max_positions × 기본매수금액이
        총자산을 넘으면 시작 로그로 경고만 남긴다(자동 조정은 하지 않는다)."""
        try:
            balance = await self.trader.get_balance()
            equity = float(balance.get("total") or 0) or float(config.INITIAL_SEED_KRW)

            active = self.get_all_active_strategies()
            max_positions = 5
            stop_loss_pct = self.DEFAULT_STOP_LOSS_PCT
            if active:
                _, first_params = active[0]
                max_positions = int(first_params.get("max_positions", max_positions))
                stop_loss_pct = _resolve_stop_loss_pct(first_params.get("stop_loss"), "시작 점검")

            base_amount = self._compute_base_amount(equity, stop_loss_pct, config.RISK_PER_TRADE_PCT)
            projected = max_positions * base_amount
            if projected > equity:
                logger.warning(
                    f"⚠️ 포지션 사이징 경고: max_positions({max_positions}) × 기본매수금액"
                    f"({base_amount:,.0f}원) = {projected:,.0f}원이 총자산({equity:,.0f}원)을 "
                    f"초과합니다. (RISK_PER_TRADE_PCT={config.RISK_PER_TRADE_PCT}%, "
                    f"손절률={stop_loss_pct}%)"
                )
        except Exception as e:
            logger.warning(f"포지션 사이징 정합성 점검 실패(무시): {e}")

    def build_strategy(self, name, params):
        # strategy_config.params의 stop_loss는 채팅 설정(router/handlers/setting_handler.py)·
        # DB 시드값(migrations/V001)과 동일하게 "퍼센트 숫자 그대로"(-7 = -7%) 저장 관례를
        # 따른다. 전략 클래스(MACrossConfig 등)의 stop_loss는 비율(-0.07)을 기대하므로
        # 여기서 /100 변환을 거치지 않으면 손절선이 사실상 도달 불가능한 값(-200%~-700%)이
        # 되어 강제 손절이 전혀 트리거되지 않는다 (일동제약 -10.9% 미손절 원인).
        if name == "MA크로스":
            return MACrossStrategy(MACrossConfig(
                short_period  = int(params.get("short", 5)),
                long_period   = int(params.get("long", 20)),
                stop_loss     = _sl_ratio(params, -2, name),
                take_profit   = float(params.get("take_profit", 5)) / 100,
                buy_amount    = int(params.get("buy_amount", 500000)),
                max_positions = int(params.get("max_positions", 5)),
            ))
        if name == "RSI반등":
            return RSIStrategy(RSIConfig(
                period        = int(params.get("period", 14)),
                entry         = float(params.get("entry", 30)),
                exit          = float(params.get("exit", 60)),
                stop_loss     = _sl_ratio(params, -3, name),
                buy_amount    = int(params.get("buy_amount", 500000)),
                max_positions = int(params.get("max_positions", 5)),
            ))
        if name == "볼린저밴드":
            return BollingerStrategy(BollingerConfig(
                period        = int(params.get("period", 20)),
                std_dev       = float(params.get("std", 2.0)),
                stop_loss     = _sl_ratio(params, -3, name),
                buy_amount    = int(params.get("buy_amount", 500000)),
                max_positions = int(params.get("max_positions", 5)),
            ))
        return None

    @staticmethod
    def classify_exit_band(pnl_rate: float) -> str:
        """차등 익절 정책(PM 승인)의 손익률 구간 분류.
        pnl_rate는 퍼센트 숫자 그대로(+5 = +5%)를 받는다."""
        if pnl_rate < 1.0:
            return StockTrader.EXIT_BAND_HOLD
        if pnl_rate < 5.0:
            return StockTrader.EXIT_BAND_SIGNAL_CHECK
        if pnl_rate < 10.0:
            return StockTrader.EXIT_BAND_AI_JUDGE
        return StockTrader.EXIT_BAND_HALF_LOCK_TRAIL

    # ── 보유/매도 의견 shadow (관찰 전용, [AT] feat/exit-shadow-judgment) ──────────
    async def _exit_shadow_tick(self, positions_ok: bool):
        """사이클 앞머리에서 호출. 고점 갱신(Redis 몇 번)과 호출 대상 선정만 하고, 실제 호출은 별도 태스크로 던진다.
        어떤 예외도 밖으로 내지 않는다 — 매매 흐름(손절·익절·주문)과 완전히 분리된다."""
        try:
            if not exit_shadow_log.shadow_enabled() or not positions_ok:
                return
            redis = cache.client
            held = set()
            for symbol, pos in list(self.positions.items()):
                try:
                    qty = float(pos.get("qty", 0) or 0)
                    cur, avg = float(pos.get("cur_price", 0) or 0), float(pos.get("avg_price", 0) or 0)
                except (TypeError, ValueError):
                    continue
                if qty <= 0:
                    continue
                held.add(symbol)
                peak = await exit_shadow_log.update_peak(redis, symbol, cur)
                self._shadow_peak_known.add(symbol)
                if cur <= 0 or avg <= 0:
                    continue
                now_kst = datetime.now(timezone(timedelta(hours=9)))
                if not exit_shadow_log.in_shadow_window(now_kst):
                    continue
                cool_key = exit_shadow_log.COOL_KEY.format(symbol=symbol)
                if await redis.get(cool_key):
                    continue
                # 호출 성공·실패와 무관하게 간격을 지킨다(실패 폭주 방지)
                await redis.setex(cool_key, exit_shadow_log.shadow_interval_sec(), "1")
                snap = dict(pos)
                snap["peak_price"] = peak
                task = asyncio.create_task(self._exit_shadow_one(symbol, snap))
                self._shadow_tasks.add(task)
                task.add_done_callback(self._shadow_task_done)
            await exit_shadow_log.clear_peaks(redis, held, self._shadow_peak_known)
            self._shadow_peak_known &= held
        except Exception as e:
            logger.warning(f"shadow 틱 오류(무시): {type(e).__name__}: {str(e)[:120]}")

    def _shadow_task_done(self, task):
        self._shadow_tasks.discard(task)
        try:
            if not task.cancelled() and task.exception() is not None:   # 예외를 회수해 'never retrieved' 경고 방지
                logger.warning(f"shadow 태스크 예외(무시): {type(task.exception()).__name__}")
        except Exception:
            pass

    async def _exit_shadow_one(self, symbol: str, pos: dict):
        """한 종목 의견 요청 + stark_decisions 기록. 호출 타임아웃 20초 이하, 모든 예외 격리."""
        t0 = _time.monotonic()
        opinion = confidence = None
        reason, status, call_error, meta = "", None, None, {}
        qty = pos.get("qty")
        avg, cur = pos.get("avg_price"), pos.get("cur_price")
        pnl_rate = (cur - avg) / avg * 100 if avg and avg > 0 and cur else None
        try:
            import aiohttp as http
            to = exit_shadow_log.CALL_TIMEOUT_SEC
            async with http.ClientSession() as session:
                resp = await asyncio.wait_for(session.post(
                    f"{DASHBOARD_URL}/api/jarvis/exit_shadow",
                    json={"symbol": symbol, "name": pos.get("name", symbol), "qty": qty,
                          "avg_price": avg, "cur_price": cur, "pnl_rate": pnl_rate,
                          "peak_price": pos.get("peak_price")},
                    timeout=http.ClientTimeout(total=to)), timeout=to)
                dj = await asyncio.wait_for(resp.json(), timeout=to)
            opinion, confidence = dj.get("opinion"), dj.get("confidence")
            reason, status, meta = dj.get("reason", ""), dj.get("status"), dj.get("meta") or {}
        except Exception as de:
            call_error = "timeout" if isinstance(de, (asyncio.TimeoutError, TimeoutError)) else "request_error"
            reason = f"요청 실패: {type(de).__name__}"
            logger.warning(f"shadow 의견 요청 실패(무시) [{symbol}]: {type(de).__name__}")
        try:
            await exit_shadow_log.log_exit_shadow(
                db.pool, symbol=symbol, name=pos.get("name", symbol), strategy=None,
                opinion=opinion, confidence=confidence, reason=reason, status=status, call_error=call_error,
                qty=qty, avg_price=avg, cur_price=cur, pnl_rate=pnl_rate, peak_price=pos.get("peak_price"),
                meta=meta, elapsed_ms=int((_time.monotonic() - t0) * 1000))
        except Exception as le:
            logger.warning(f"shadow 의견 기록 실패(무시) [{symbol}]: {le}")

    # ── Redis 전략 변경 구독 ─────────────────────────────
    async def subscribe_strategy_updates(self):
        try:
            pubsub = cache.client.pubsub()
            await pubsub.subscribe("strategy:update")
            logger.info("📡 전략 변경 구독 시작")
            async for msg in pubsub.listen():
                if msg["type"] == "message":
                    data = json.loads(msg["data"])
                    if data.get("bot") == "stock_trader":
                        logger.info(f"🔄 전략 변경 감지: {data['name']} → {'ON' if data['is_active'] else 'OFF'}")
                        await self.load_strategies()
        except Exception as e:
            logger.error(f"전략 구독 오류: {e}")

    # ── 시작 ─────────────────────────────────────────────
    async def start(self):
        logger.info("=" * 50)
        logger.info("🚀 AutoTrader stock-trader 시작")
        logger.info("=" * 50)

        await db.connect()
        await cache.connect()
        await self.trader.start()
        await self.load_strategies()
        await self._warn_if_position_sizing_exceeds_equity()

        if await self._load_positions():
            logger.info(f"📊 보유 종목: {list(self.positions.keys())}")

        await cache.set_bot_status("stock_trader", {
            "status": "running",
            "started_at": datetime.now().isoformat(),
        })

        self.running = True

        await asyncio.gather(
            self._loop(),
            self.subscribe_strategy_updates(),
            self._price_monitor(),
            self._six_hour_report(),
            self._daily_balance_snapshot(),
            self._reconcile_pending_orders(),
        )

    # ── 메인 루프 ─────────────────────────────────────────
    async def _loop(self):
        while self.running:
            now = datetime.now(KST)
            cur_time = now.time().replace(tzinfo=None)
            today = now.date()

            if is_calendar_stale(today) and self._calendar_stale_warned_date != today:
                self._calendar_stale_warned_date = today
                logger.warning(
                    f"⚠️ 휴장일 달력 범위 초과 — {today} (달력 커버 범위: ~{CALENDAR_COVERS_THROUGH}). "
                    f"common/market_calendar.py 갱신 필요")

            # 주말(토·일)·휴장일: 신호 감지 완전 중단, 하트비트만
            if now.weekday() >= 5 or not is_trading_day(today):
                try:
                    await cache.set_bot_status("stock_trader", {
                        "status": "running", "last_cycle": datetime.now().isoformat(),
                        "positions": len(self.positions),
                        "strategy": "주말휴장" if now.weekday() >= 5 else "휴장일",
                    })
                except Exception:
                    pass
                await asyncio.sleep(300)  # 5분마다만 체크
                continue

            # 안전망이 오늘을 이미 휴장으로 판정했으면 하루 종일 사이클 전체 스킵
            # (판정 직후 한 번만 걸러서는 5분 뒤 재진입 시 _safety_net_checked_date가 이미
            # today로 설정돼 있어 판정 블록을 다시 타지 않고 그대로 매매 사이클로 빠져나감)
            if self._safety_net_holiday_date == today:
                try:
                    await cache.set_bot_status("stock_trader", {
                        "status": "running", "last_cycle": datetime.now().isoformat(),
                        "positions": len(self.positions),
                        "strategy": "휴장일(안전망)",
                    })
                except Exception:
                    pass
                await asyncio.sleep(300)  # 5분마다만 체크
                continue

            # 장 마감 후 ML 자동 학습 (15:40, 하루 1회, 평일만)
            if (cur_time >= ML_TRAIN_TIME
                    and self.ml_trained_date != today
                    and now.weekday() < 5):
                if await self._ml_already_trained(today):
                    logger.info("🎓 오늘 ML 학습 이미 완료 — 스킵")
                else:
                    logger.info("🎓 장 마감 후 ML 자동 학습 시작...")
                    if await self._run_ml_training():
                        await self._mark_ml_trained(today)
                self.ml_trained_date = today

            if not (MARKET_OPEN <= cur_time <= MARKET_CLOSE):
                logger.info(f"🕐 장외 시간 [{cur_time.strftime('%H:%M')}] — 대기")
                # 장외에도 상태 하트비트 (대시보드 '이상' 오표시 방지)
                try:
                    await cache.set_bot_status("stock_trader", {
                        "status": "running", "last_cycle": datetime.now().isoformat(),
                        "positions": len(self.positions), "strategy": "장외대기",
                    })
                except Exception:
                    pass
                await asyncio.sleep(60)
                continue

            # 개장 직후 5분은 KIS 잔고 동기화가 불안정해 매도 실패가 잦음 — 판단만 하고 매매는 스킵
            if cur_time < time(9, 5):
                logger.info("🕐 개장 직후 5분 — KIS 잔고 동기화 대기")
                await asyncio.sleep(30)
                continue

            # 안전망: 달력에 없는 휴장일 감지 (하루 1회, 장 시작 후 첫 사이클에서만)
            # 달력은 거래일(True)이라고 하는데 삼성전자(005930) 최신 일봉이 오늘이 아니면
            # 실제로는 휴장으로 보고 사이클을 건너뛴다. 일봉 조회 자체가 실패하면 휴장으로
            # 단정하지 않고 기존 동작(사이클 진행)을 유지한다.
            if self._safety_net_checked_date != today:
                self._safety_net_checked_date = today
                try:
                    end_str = today.strftime("%Y%m%d")
                    start_str = (today - timedelta(days=7)).strftime("%Y%m%d")
                    candles = await self.trader.get_daily_ohlcv("005930", start_str, end_str)
                    if candles:
                        latest_date = max(c["date"] for c in candles)
                        if latest_date != end_str:
                            logger.warning(
                                f"⚠️ 달력에 없는 휴장일 감지 — 달력상 거래일이나 삼성전자 "
                                f"최신 일봉이 {latest_date}까지만 있음(오늘 {end_str})")
                            self._safety_net_holiday_date = today  # 오늘 하루 종일 사이클 스킵
                            try:
                                from common.telegram import send_stock
                                await send_stock(
                                    f"⚠️ 달력에 없는 휴장일 감지 — 달력상 거래일({today})이지만 "
                                    f"삼성전자 최신 일봉이 {latest_date}까지만 확인됩니다. "
                                    f"오늘 매매 사이클을 건너뜁니다.")
                            except Exception as te:
                                logger.warning(f"달력 미반영 휴장일 알림 전송 실패: {te}")
                            await asyncio.sleep(300)
                            continue
                except Exception as e:
                    logger.warning(f"안전망 일봉 조회 실패(기존 동작 유지): {e}")

            logger.info(f"🔄 매매 사이클 [{now.strftime('%H:%M:%S')}]")

            try:
                await self._run_cycle()
                self._db_err_count = 0
                await self._notify_kis_recovered_if_needed()
            except Exception as e:
                err_str = str(e)
                logger.error(f"❌ 사이클 오류: {e}")

                # DB 연결 계열 오류 → 자동 재연결 시도
                _lower = err_str.lower()
                if "pool is closed" in _lower or "connection" in _lower or "closed" in _lower:
                    self._db_err_count = getattr(self, "_db_err_count", 0) + 1
                    logger.warning(f"🔄 DB 재연결 시도 ({self._db_err_count}회차)...")
                    try:
                        try:
                            await db.disconnect()
                        except Exception:
                            pass
                        try:
                            await cache.disconnect()
                        except Exception:
                            pass
                        await db.connect()
                        await cache.connect()
                        logger.info("✅ DB/Redis 재연결 성공")
                    except Exception as re_err:
                        logger.error(f"❌ 재연결 실패: {re_err}")
                        # 3회 연속 실패 시에만 텔레그램 (스팸 방지)
                        if self._db_err_count >= 3:
                            await self._notify_error(f"DB 재연결 {self._db_err_count}회 실패: {re_err}")
                elif self._is_kis_connect_error(e, err_str):
                    await self._handle_kis_connect_error(err_str)
                elif "Server disconnected" not in err_str and "ServerDisconnected" not in err_str:
                    await self._notify_error(err_str)

            await asyncio.sleep(config.COLLECT_INTERVAL_SEC)

    @staticmethod
    def _is_kis_connect_error(exc: Exception, err_str: str) -> bool:
        """KIS 등 외부 API로의 소켓 연결 자체가 실패한 경우를 판별.
        "Cannot connect to host ..."류 문자열엔 'connect'만 있고 'connection'은 없어
        위 DB 재연결 분기에 걸리지 않는다 — 이 경우 알림만 보내고 다음 사이클을 그냥 기다리게 된다."""
        try:
            import aiohttp
            if isinstance(exc, (aiohttp.ClientConnectorError, aiohttp.ClientConnectionError)):
                return True
        except Exception:
            pass
        _lower = err_str.lower()
        return "cannot connect to host" in _lower or "connect call failed" in _lower

    async def _handle_kis_connect_error(self, err_str: str):
        """KIS 연결 오류 연속 발생 시: 3회부터 토큰 강제 재발급 + 알림 빈도 축소(5분/회), 재시도는 계속 유지"""
        self._kis_conn_err_count = getattr(self, "_kis_conn_err_count", 0) + 1
        logger.warning(f"🔌 KIS 연결 오류 ({self._kis_conn_err_count}회 연속): {err_str}")

        if self._kis_conn_err_count < 3:
            await self._notify_error(err_str)
            return

        try:
            await self.trader.force_reissue_token()
            logger.info("🔄 KIS 토큰 강제 재발급 시도 완료")
        except Exception as tok_err:
            logger.error(f"❌ KIS 토큰 강제 재발급 실패: {tok_err}")

        now_ts = _time.time()
        last_notify = getattr(self, "_kis_conn_last_notify_ts", 0.0)
        if now_ts - last_notify >= 300:
            self._kis_conn_last_notify_ts = now_ts
            await self._notify_error(f"KIS 연결 오류 {self._kis_conn_err_count}회 연속 — 재시도 중")

    async def _notify_kis_recovered_if_needed(self):
        """직전까지 KIS 연결 오류가 있었다면 복구 알림 1회 발송 후 카운터 초기화"""
        if getattr(self, "_kis_conn_err_count", 0) > 0:
            logger.info("✅ KIS 연결 복구됨")
            try:
                from common.telegram import send_stock
                await send_stock("✅ KIS 연결 복구됨")
            except Exception:
                pass
        self._kis_conn_err_count = 0

    # ── ML 자동 학습 ──────────────────────────────────────
    async def _ml_already_trained(self, today) -> bool:
        """오늘 학습 여부 — 메모리 값과 Redis 키(재시작 후에도 유지) 둘 다 확인. Redis 실패 시 메모리 값만 사용"""
        if self.ml_trained_date == today:
            return True
        try:
            return bool(await cache.client.exists(f"ml:trained:{today.isoformat()}"))
        except Exception as e:
            logger.warning(f"ML 학습 여부 Redis 확인 실패 — 메모리 값만 사용: {type(e).__name__}")
            return False

    async def _mark_ml_trained(self, today):
        try:
            await cache.client.set(f"ml:trained:{today.isoformat()}", "1", ex=ML_TRAINED_KEY_TTL_SEC)
        except Exception as e:
            logger.warning(f"ML 학습 완료 Redis 기록 실패 — 재시작 시 재학습될 수 있음: {type(e).__name__}")

    async def _run_ml_training(self) -> bool:
        """장 마감 후 감시 종목 전체 자동 학습. 학습 절차가 예외 없이 끝나면 True"""
        try:
            from ml.model import MLModelManager
            ml = MLModelManager(db_pool=db.pool)

            try:
                watchlist_symbols = await db.get_watchlist_symbols()
            except Exception:
                watchlist_symbols = []
            symbols_to_train = watchlist_symbols if watchlist_symbols else config.STOCK_SYMBOLS
            logger.info(f"🎓 ML 학습 대상: {len(symbols_to_train)}종목")

            results = []          # _save_ml_memory 용 기존 형식 ("✅ 종목: 정확도%")
            trained = []          # 보고서용 성공 종목 {symbol, accuracy, samples}
            insufficient = other = 0
            for symbol in symbols_to_train:
                try:
                    ohlcv = await db.get_recent_ohlcv(symbol, limit=1500, asset="stock", daily=True)
                    if len(ohlcv) < 60:
                        logger.warning(f"[{symbol}] OHLCV 부족 ({len(ohlcv)}개) → 스킵")
                        insufficient += 1
                        continue
                    result = await ml.train(symbol, ohlcv)
                    if result["success"]:
                        logger.info(f"✅ [{symbol}] 학습 완료 — 정확도: {result['accuracy']}%")
                        results.append(f"✅ {symbol}: {result['accuracy']}%")
                        trained.append({"symbol": symbol, "accuracy": result["accuracy"],
                                        "samples": result.get("samples", 0)})
                    else:
                        results.append(f"⚠️ {symbol}: {result['error']}")
                        if "데이터 부족" in str(result.get("error", "")):
                            insufficient += 1
                        else:
                            other += 1
                except Exception as e:
                    logger.error(f"❌ [{symbol}] 학습 오류: {e}")
                    other += 1

            # [AT] 학습 결과 알림은 매주 금요일(KST)에만 전송 — 학습 자체는 매일 유지
            if symbols_to_train and datetime.now(KST).weekday() == 4:
                sem = asyncio.Semaphore(10)

                async def _name(r):
                    async with sem:
                        r["name"] = await _resolve_stock_name(r["symbol"])

                await asyncio.gather(*(_name(r) for r in trained))
                meta = {"total": len(symbols_to_train), "insufficient": insufficient, "other": other}
                msg = build_ml_report_text(trained, meta, datetime.now(KST))
                # [AT] feat/channel-slim: ML 학습 결과는 신뢰도가 낮은 문서라 CHANNEL_SLIM=True
                # (기본)면 채널 대신 개인방으로 보낸다. False면 기존처럼 채널로 되돌아간다.
                from common.telegram import CHANNEL_SLIM, send_report, send_stock
                if CHANNEL_SLIM:
                    await send_stock(msg)
                else:
                    await send_report(msg)
            if results:
                await self._save_ml_memory(results, symbols_to_train)
            return True

        except Exception as e:
            logger.error(f"❌ ML 학습 오류: {e}")
            await self._notify_error(f"ML 자동 학습 실패: {e}")
            return False

    async def _save_ml_memory(self, results: list, symbols: list):
        try:
            import aiohttp
            now = datetime.now(KST).strftime("%Y-%m-%d")
            success = [r for r in results if r.startswith("✅")]
            accs = []
            for r in success:
                try:
                    accs.append(float(r.split(": ")[1].replace("%", "")))
                except:
                    pass
            avg_acc = sum(accs) / len(accs) if accs else 0
            memory = (
                f"[ML학습기록 {now}] "
                f"총 {len(symbols)}종목, 성공 {len(success)}종목, "
                f"평균정확도 {avg_acc:.1f}%"
            )
            async with aiohttp.ClientSession() as session:
                await session.post(
                    f"{DASHBOARD_URL}/api/jarvis/memory",
                    json={"content": memory, "type": "ml_training"},
                    timeout=aiohttp.ClientTimeout(total=10)
                )
        except Exception as e:
            logger.warning(f"Jarvis 메모리 저장 실패: {e}")

    # ── 실시간 가격 모니터 (3초) ──────────────────────────
    async def _price_monitor(self):
        """3초마다 보유 포지션 급락/급등 감지 → Jarvis 즉시 판단"""
        alert_cooldown = {}

        while self.running:
            try:
                # 장중(평일 09:00~15:30)에만 감시 — 장외엔 캐시 가격으로 오알림 방지
                _now = datetime.now(KST)
                _ct = _now.time().replace(tzinfo=None)
                if _now.weekday() >= 5 or not (MARKET_OPEN <= _ct <= MARKET_CLOSE):
                    await asyncio.sleep(60)
                    continue
                if _ct < time(9, 5):
                    await asyncio.sleep(10)
                    continue
                if self.positions:
                    for symbol, pos in list(self.positions.items()):
                        avg_price = pos.get("avg_price", 0)
                        if avg_price <= 0:
                            continue
                        try:
                            cached = await cache.client.get(f"stock:price:{symbol}")
                            if not cached:
                                continue
                            price_data = json.loads(cached)
                            cur_price = int(price_data.get("price", 0))
                        except:
                            continue

                        if cur_price <= 0:
                            continue

                        pnl_rate = (cur_price - avg_price) / avg_price * 100
                        now_ts = datetime.now().timestamp()

                        if pnl_rate <= -3.0:
                            # 손실 매도 알림: 상태 기반 스로틀링 (상태 변경 시 1회, 동일 상태 최소 1시간)
                            try:
                                nm = pos.get("name", symbol)
                                if pnl_rate <= -7.0:
                                    suppress_key = f"sell_fail_suppress:{symbol}"
                                    suppress_raw = None
                                    try:
                                        suppress_raw = await cache.client.get(suppress_key)
                                    except Exception:
                                        pass

                                    if suppress_raw:
                                        # 손절 재시도 대기: 텔레그램 발송하지 않고 로그만 기록 (알림 폭탄 방지)
                                        suppress_reason = "손절 매도 실패 재시도 억제 중"
                                        try:
                                            parsed = json.loads(suppress_raw)
                                            if isinstance(parsed, dict) and "reason" in parsed:
                                                suppress_reason = parsed["reason"]
                                        except Exception:
                                            if isinstance(suppress_raw, str) and ":" in suppress_raw:
                                                suppress_reason = suppress_raw.split(":", 1)[1]
                                        logger.info(
                                            f"⏳ [{symbol}] {nm} 손절 재시도 대기 중 ({pnl_rate:+.1f}%, 사유: {suppress_reason}) — 텔레그램 알림 생략"
                                        )
                                        continue
                                    else:
                                        new_state = "STOP_LOSS"
                                        msg = (
                                            f"⚠️ <b>{nm}({symbol}) 손절선({self._active_stop_loss_display()}) 도달 {pnl_rate:+.1f}%</b>\n"
                                            f"손절선 이탈 감지 — 다음 매매 사이클(최대 60초 이내)에서 손절 매도를 판정합니다."
                                        )
                                    from common.alert_throttle import should_send_symbol_alert
                                    should_send = await should_send_symbol_alert(
                                        symbol, "price_monitor", new_state,
                                        min_interval_sec=3600, redis_client=cache.client,
                                        now_ts=now_ts
                                    )
                                    if should_send:
                                        from common.telegram import send_stock
                                        await send_stock(msg)
                                else:
                                    new_state = "DROP"
                                    from common.alert_throttle import (
                                        should_send_symbol_alert,
                                        should_send_drop_alert,
                                    )
                                    # 일반 상태(STOP_LOSS 전이 감지용) 기록은 그대로 유지
                                    await should_send_symbol_alert(
                                        symbol, "price_monitor", new_state,
                                        min_interval_sec=3600, redis_client=cache.client,
                                        now_ts=now_ts
                                    )
                                    should_send, prev_pnl = await should_send_drop_alert(
                                        symbol, pnl_rate, redis_client=cache.client
                                    )
                                    if should_send:
                                        extra = ""
                                        if prev_pnl is not None:
                                            extra = f"\n(직전 알림 대비 {prev_pnl - pnl_rate:.1f}%p 추가 하락)"
                                        msg = (
                                            f"⚡ <b>{nm}({symbol}) 급락 {pnl_rate:+.1f}%</b>\n"
                                            f"{self._active_stop_loss_display()} 도달 시 즉시 자동 손절 집행 예정(현재 손절선 근접 감시 중)\n"
                                            f"즉시 매도를 원하시면 '{nm} 전량 매도' 지시해주세요."
                                            f"{extra}"
                                        )
                                        from common.telegram import send_stock
                                        await send_stock(msg)
                            except Exception as se:
                                logger.warning(f"가격 모니터 알림 발송 실패 [{symbol}]: {se}")
                            continue
                        else:
                            # 정상 범위(>-3%) 복귀 시 상태 갱신 (다음 급락 시 즉시 1회 알림 보장)
                            try:
                                from common.alert_throttle import should_send_symbol_alert
                                await should_send_symbol_alert(
                                    symbol, "price_monitor", "NORMAL",
                                    min_interval_sec=3600, redis_client=cache.client,
                                    now_ts=now_ts
                                )
                            except Exception:
                                pass

                        if pnl_rate >= 7.0:
                            last_alert = alert_cooldown.get(symbol, 0)
                            if now_ts - last_alert < 300:  # 급등 판단 5분 쿨다운
                                continue
                            alert_cooldown[symbol] = now_ts
                            direction = "급등"
                            if await self._recently_sold(symbol):
                                logger.info(f"⏭️ [{symbol}] 최근 10분 내 매도 기록 있음 — KIS 잔고 반영 지연으로 판단, 재시도 스킵")
                                self.positions.pop(symbol, None)
                                continue
                            _sellable = pos.get("sellable_qty", pos.get("qty", 0))
                            if _sellable <= 0:
                                logger.info(f"⏸️ [{symbol}] 주문가능수량 0 — 급등 매도 판단 스킵")
                                continue
                            if symbol in self._selling:
                                logger.info(f"⏭️ [{symbol}] 다른 경로에서 매도 처리중 — 중복 시도 스킵")
                                continue
                            self._selling.add(symbol)
                            try:
                                logger.info(f"⚡ [{symbol}] {direction} 감지: {pnl_rate:+.1f}% → Jarvis 판단")
                                await self._jarvis_exit_check(
                                    symbol=symbol,
                                    cur_price=cur_price,
                                    avg_price=avg_price,
                                    pnl_rate=pnl_rate,
                                    qty=_sellable,
                                )
                            finally:
                                self._selling.discard(symbol)
            except Exception as e:
                logger.debug(f"가격 모니터 오류: {e}")

            await asyncio.sleep(3)

    async def _invalidate_position_cache(self):
        """체결 직후 대시보드 보유/계좌 캐시 즉시 삭제 → 화면에 옛 수량이 남지 않게
        (대시보드는 Redis cache:positions:stock 을 20초 캐시로 사용)"""
        try:
            for k in ("cache:positions:stock", "cache:account:stock"):
                await cache.client.delete(k)
        except Exception:
            pass

    _STOP_LOSS_TRANSIENT_MARKERS = ("체결 0주", "체결수량 0", "미체결")

    async def _compute_stop_loss_suppress_sec(self, symbol: str, err_msg: str):
        """손절 매도 실패 사유별 재시도 억제 시간 계산.
        - "체결 0주" 등 일시적 오류로 보이는 사유: 90초(60~120초 범위) 뒤 재시도
        - 같은 사유로 3회 이상 연속 실패: 5분 → 15분 → 30분으로 점진 확대(그 이상은 30분 고정)
        - 그 외 사유: 기존과 동일하게 30분 억제
        반환: (suppress_sec, 연속 실패 횟수)"""
        from common.alert_throttle import normalize_cause
        norm_reason = normalize_cause(err_msg)
        streak_key = f"sell_fail_streak:{symbol}"
        streak = None
        try:
            raw = await cache.client.get(streak_key)
            if raw:
                streak = json.loads(raw)
        except Exception:
            pass

        fail_count = 1
        if streak and streak.get("reason") == norm_reason:
            fail_count = int(streak.get("count", 0)) + 1

        try:
            await cache.client.setex(
                streak_key, 3600,
                json.dumps({"reason": norm_reason, "count": fail_count, "ts": datetime.now().timestamp()}),
            )
        except Exception:
            pass

        if fail_count >= 3:
            tier = min(fail_count - 2, 3)
            suppress_sec = {1: 300, 2: 900, 3: 1800}[tier]
        elif any(marker in err_msg for marker in self._STOP_LOSS_TRANSIENT_MARKERS):
            suppress_sec = 90
        else:
            suppress_sec = 1800

        return suppress_sec, fail_count

    @staticmethod
    def _format_suppress_sec(sec: int) -> str:
        if sec < 60:
            return f"{sec}초간"
        return f"{sec // 60}분간"

    async def _maybe_alert_stop_loss_worsening(self, symbol: str, name: str, pnl_rate: float):
        """손절 매도 재시도 억제 중에도 최소 5분 간격으로는 알림이 가도록 별도 스로틀 유지
        (원인별 시간당 1회 제한과 별개로, 사람이 계속 상황을 알 수 있게 하기 위함)"""
        alert_key = f"sell_fail_alert_5m:{symbol}"
        try:
            if await cache.client.get(alert_key):
                return
            await cache.client.setex(alert_key, 300, "1")
        except Exception:
            return
        try:
            from common.telegram import send_stock
            await send_stock(
                f"🔻 <b>{name}({symbol}) 손절 매도 대기 중 {pnl_rate:+.1f}%</b>\n"
                f"매도 재시도 억제 중입니다 — 상황을 계속 알려드립니다."
            )
        except Exception:
            pass

    async def _recently_sold(self, symbol: str) -> bool:
        """최근 10분 내 이 종목 SELL 체결 기록이 있는지 확인
        (KIS 잔고 반영 지연으로 이미 판 종목이 self.positions에 잠깐 남아있는 경우
         중복 매도 시도를 막기 위함 — 매도 성공 직후 몇 분간 재시도 방지)"""
        try:
            async with db.pool.acquire() as conn:
                row = await conn.fetchrow("""
                    SELECT 1 FROM trade_history
                    WHERE bot='stock_trader' AND symbol=$1 AND side='SELL'
                      AND created_at >= NOW() - INTERVAL '10 minutes'
                    LIMIT 1
                """, symbol)
            return row is not None
        except Exception as e:
            logger.debug(f"최근 매도 이력 확인 실패 [{symbol}]: {e}")
            return False

    # ── 지연 체결(pending) 백그라운드 재확인 ──────────────
    # KISTrader.buy()/sell()가 재확인 2회(+3초, +7초)에도 체결을 확인 못 해 pending으로
    # 반환한 주문을 여기서 계속 지켜본다. 자동 재주문은 하지 않는다([AT]
    # fix/stock-trader-fill-reconcile).
    PENDING_RECONCILE_INTERVAL_SEC = 30
    PENDING_RECONCILE_TIMEOUT_SEC = 600  # 10분

    async def _reconcile_pending_orders(self):
        while self.running:
            await asyncio.sleep(self.PENDING_RECONCILE_INTERVAL_SEC)
            try:
                await self._reconcile_pending_orders_once()
            except Exception as e:
                logger.warning(f"pending 주문 재확인 루프 오류: {e}")

    async def _reconcile_pending_orders_once(self):
        try:
            keys = [k async for k in cache.client.scan_iter(match="order_pending:*")]
        except Exception as e:
            logger.warning(f"pending 주문 키 조회 실패: {e}")
            return
        for key in keys:
            try:
                await self._reconcile_one_pending_order(key)
            except Exception as e:
                logger.warning(f"pending 주문 처리 오류 [{key}]: {e}")

    async def _reconcile_one_pending_order(self, key: str):
        order_no = key.split(":", 1)[1]
        raw = await cache.client.get(key)
        if not raw:
            return
        ctx = json.loads(raw)
        symbol = ctx["symbol"]
        side = ctx["side"]
        qty = ctx["qty"]
        price = ctx["price"]
        strategy = ctx.get("strategy") or ""
        avg_price = ctx.get("avg_price")
        accepted_at = ctx.get("accepted_at", 0)

        # with_price=True로 체결평균가도 함께 재조회한다 — 매수/매도 모두 trade_history에는
        # 주문가(price)가 아니라 실제 체결평균가를 남겨야 한다([AT] record-fill-price).
        if side == "buy":
            filled_qty, fetched_avg = await self.trader._get_filled_qty(
                order_no, symbol, side="02", with_price=True)
        else:
            filled_qty, fetched_avg = await self.trader._get_filled_qty(order_no, symbol, with_price=True)
        fill_price, _used_fallback = resolve_fill_price(fetched_avg, price)

        if filled_qty:
            if _used_fallback:
                logger.info(f"체결평균가 없음 — 주문가 대체 기록 [{symbol}] {fill_price:,.0f}원")
            pnl = None
            if side == "sell" and avg_price is not None:
                pnl = int((fill_price - avg_price) * filled_qty)
            fill_strategy = f"{strategy}_지연체결확인" if strategy else "지연체결확인"
            await db.insert_trade(
                bot="stock_trader", asset_type="stock", symbol=symbol,
                side="BUY" if side == "buy" else "SELL",
                price=int(fill_price), quantity=filled_qty, amount=fill_price * filled_qty,
                strategy=fill_strategy,
                pnl=pnl,
            )
            shortfall = qty - filled_qty
            if shortfall > 0:
                # 이 재확인 자체가 주문 수량만큼 찼는지 비교하지 않고 "조회된 체결수량이
                # 하나라도 있으면" 바로 확정·pending 해제를 했다 — 그 뒤로 더 들어오는
                # 체결분을 잡을 방법이 전혀 없었다(10/16 002030 SELL KIS=3/DB=2 사고
                # 원인, common/uncertain_order_tracker.py와 같은 유형의 버그였다).
                # 공용 late_fill_tracker에 나머지를 등록해 뒤늦은 추가 체결을 잡는다
                # ([AT] fix/pending-reconcile-partial-finalize).
                await register_partial_fill(
                    cache.client, order_no=order_no, symbol=symbol,
                    side="BUY" if side == "buy" else "SELL", bot="stock_trader",
                    requested_qty=qty, recorded_qty=filled_qty, strategy=fill_strategy,
                    price=fill_price, cost_basis_avg_price=avg_price if side == "sell" else None,
                )
            if side == "buy":
                # 매수 체결 확정 종목을 watchlist에 활성화([AT] fix/holdings-daily-collect)
                # — 실패해도 매수 기록·주문 흐름은 막지 않는다(경고 로그만).
                try:
                    if not await db.add_watchlist(symbol):
                        logger.warning(f"매수 체결 종목 watchlist 활성화 실패 [{symbol}]")
                except Exception as e:
                    logger.warning(f"매수 체결 종목 watchlist 활성화 실패(무시) [{symbol}]: {e}")
            await self._invalidate_position_cache()
            self.trader.invalidate_balance_cache()
            try:
                from common.telegram import send_stock
                elapsed_sec = int(_time.time() - accepted_at)
                await send_stock(
                    f"✅ <b>지연 체결 확인 [{symbol}]</b>\n"
                    f"{'매수' if side == 'buy' else '매도'} {filled_qty}주 @ {int(fill_price):,}원 "
                    f"(주문 {qty}주, 접수 후 {elapsed_sec}초 뒤 확인)"
                    + (f"\n⚠️ 잔여 {shortfall}주는 추가 체결 발생 시 자동으로 추적·기록합니다."
                       if shortfall > 0 else "")
                )
            except Exception:
                pass
            await self._clear_pending_order(order_no, symbol, side)
            return

        if _time.time() - accepted_at < self.PENDING_RECONCILE_TIMEOUT_SEC:
            return

        alert_key = f"order_pending_unknown_alerted:{order_no}"
        try:
            already_alerted = await cache.client.get(alert_key)
        except Exception:
            already_alerted = None
        if not already_alerted:
            try:
                from common.telegram import send_stock
                await send_stock(
                    f"⚠️ <b>주문 결과 불명 [{symbol}]</b>\n"
                    f"{'매수' if side == 'buy' else '매도'} {qty}주 주문이 접수 후 10분이 지나도 "
                    f"체결 확인이 되지 않았습니다. 자동 재주문은 하지 않으니 직접 확인해 주세요."
                )
            except Exception:
                pass
            try:
                await cache.client.setex(alert_key, 3600, "1")
            except Exception:
                pass
        await self._clear_pending_order(order_no, symbol, side)

    async def _clear_pending_order(self, order_no: str, symbol: str, side: str):
        try:
            await cache.client.delete(f"order_pending:{order_no}")
            lock_key = f"order_pending_lock:{symbol}:{side}"
            lock_val = await cache.client.get(lock_key)
            if lock_val == order_no:
                await cache.client.delete(lock_key)
        except Exception:
            pass

    async def _jarvis_exit_check(self, symbol: str, cur_price: int,
                                  avg_price: int, pnl_rate: float, qty: int):
        """급락/급등 시 Jarvis에게 매도 여부 판단 요청"""
        try:
            import aiohttp as http
            direction = "급락" if pnl_rate < 0 else "급등"
            async with http.ClientSession() as session:
                resp = await session.post(
                    f"{DASHBOARD_URL}/api/jarvis/signal",
                    json={
                        "bot": "stock_trader",
                        "action": "sell",
                        "symbol": symbol,
                        "name": await _resolve_stock_name(symbol),
                        "price": cur_price,
                        "qty": qty,
                        "strategy": "실시간모니터",
                        "reason": f"{direction} {pnl_rate:+.1f}% (평균단가: {avg_price:,}원)",
                    },
                    timeout=http.ClientTimeout(total=30)
                )
                result = await resp.json() or {}
                if result.get("executed"):
                    logger.info(f"✅ Jarvis 매도 결정 [{symbol}] {pnl_rate:+.1f}%")
                    self.positions.pop(symbol, None)
                else:
                    logger.info(f"⏸️ Jarvis HOLD [{symbol}] {pnl_rate:+.1f}%")
        except Exception as e:
            logger.error(f"Jarvis 매도 판단 실패 [{symbol}]: {e}")

    # ── 재매수 금지 (손절 쿨다운) ────────────────────────
    async def _check_rebuy_cooldown(self, symbol: str, cur_price: float) -> tuple:
        """
        손절 이력 기반 재매수 차단.
        반환: (허용 여부, 사유)
        - 최근 3거래일(달력 5일) 내 손절 1회 → 차단
        - 최근 10거래일(달력 14일) 내 손절 2회+ → 차단(7거래일 상당)
        - 예외: 마지막 손절가 대비 +5% 이상 위에서 신호 → 추세 전환으로 보고 허용
        """
        try:
            async with db.pool.acquire() as conn:
                rows = await conn.fetch("""
                    SELECT price, created_at
                    FROM trade_history
                    WHERE bot='stock_trader' AND symbol=$1 AND side='SELL'
                      AND strategy LIKE '%손절%'
                      AND created_at >= NOW() - INTERVAL '14 days'
                    ORDER BY created_at DESC
                """, symbol)
            if not rows:
                return True, ""
            last_stop_price = float(rows[0]["price"] or 0)
            # 예외: 손절가 +5% 위 신호면 허용
            if last_stop_price > 0 and cur_price >= last_stop_price * 1.05:
                return True, f"손절가({last_stop_price:,.0f}) +5% 상회 → 재진입 허용"
            # 2회 이상 손절 → 14일 차단
            if len(rows) >= 2:
                return False, f"최근 2회 손절 → 재매수 금지 (마지막 손절가 {last_stop_price:,.0f}원)"
            # 1회 손절 → 5일 차단
            from datetime import timezone as _tz
            age_days = (datetime.now(_tz.utc) - rows[0]["created_at"]).days
            if age_days < 5:
                return False, f"손절 후 {age_days}일 경과 (5일 미만) → 재매수 금지"
            return True, ""
        except Exception as e:
            logger.debug(f"쿨다운 조회 실패(허용): {e}")
            return True, ""

    async def _daily_stop_count(self) -> int:
        """오늘 손절 횟수 (2회 이상이면 당일 신규 매수 중단)
        조회 자체가 실패하면 안전장치가 무력화된 것이므로, 실전에서는 통과(0)가 아니라
        차단 방향(큰 값)으로 fail-safe 처리한다."""
        try:
            async with db.pool.acquire() as conn:
                n = await conn.fetchval("""
                    SELECT COUNT(*) FROM trade_history
                    WHERE bot='stock_trader' AND side='SELL' AND strategy LIKE '%손절%'
                      AND DATE(ts AT TIME ZONE 'Asia/Seoul') = (NOW() AT TIME ZONE 'Asia/Seoul')::date
                """)
            return int(n or 0)
        except Exception as e:
            logger.error(f"⚠️ 당일 손절횟수 조회 실패 — 안전을 위해 신규매수 차단 처리: {e}")
            return 999

    # ── 보유 포지션 조회 ───────────────────────────────────
    async def _load_positions(self) -> bool:
        """보유 포지션을 조회해 self.positions에 반영한다.
        조회 실패(예외)와 실제 빈 보유([])를 구분해, 실패 시에는 self.positions를
        덮어쓰지 않고 직전 상태를 유지한다 — 호출부가 이번 사이클의 신규 진입 스캔을
        건너뛰도록 False를 반환한다. 연속 3회 실패부터 개인방에 1회만 알린다."""
        try:
            positions = await self.trader.get_positions() or []
            self.positions = {p["symbol"]: p for p in positions if isinstance(p, dict) and p.get("symbol")}
            self._positions_fail_count = 0
            return True
        except Exception as e:
            self._positions_fail_count += 1
            logger.warning(
                f"⚠️ 포지션 조회 실패 ({self._positions_fail_count}회 연속) — "
                f"직전 보유 유지, 이번 사이클 신규 진입 스캔 스킵: {e}"
            )
            if self._positions_fail_count == 3:
                await self._notify_error(f"보유 조회 연속 실패 ({self._positions_fail_count}회)")
            return False

    # ── 매매 사이클 ───────────────────────────────────────
    _SELL_LABEL_TTL_SEC = 300

    async def _sell_label_strategy(self, symbol: str, fallback: str) -> str:
        """같은 종목 최근 BUY의 strategy(trade_history). 5분 캐시, 없거나 실패하면 fallback."""
        cache_d = getattr(self, "_sell_label_cache", None)
        if cache_d is None:
            cache_d = self._sell_label_cache = {}
        hit = cache_d.get(symbol)
        now = _time.time()
        if hit and now - hit[1] < self._SELL_LABEL_TTL_SEC:
            return hit[0] or fallback
        label = None
        try:
            async with db.pool.acquire() as conn:
                label = await conn.fetchval("""
                    SELECT strategy FROM trade_history
                    WHERE bot='stock_trader' AND symbol=$1 AND side='BUY'
                      AND strategy IS NOT NULL AND strategy <> ''
                    ORDER BY ts DESC LIMIT 1
                """, symbol)
        except Exception as e:
            logger.warning(f"직전 BUY 전략 조회 실패(기존 라벨 사용) [{symbol}]: {e}")
        cache_d[symbol] = (label, now)
        return label or fallback

    # ── 마감 전 손실 정리 ([AT] feat/protective-rules, PM 승인) ──────────
    async def _eod_loss_cut(self, now: datetime):
        """EOD_CUT_TIME_HHMM(기본 15:20 KST) 이후 하루 1회: 매수 후 1거래일 이내이고 평가손익 <= EOD_CUT_PCT
        (기본 -3.0%)인 보유 종목을 전량 시장가 매도한다(strategy='마감전손실정리').
        기존 SELL 경로(KISTrader.sell -> insert_trade -> 부분체결 시 register_partial_fill, 미확정은 pending
        재확인 루프)를 그대로 쓴다. 매도 실패는 텔레그램 알림만 하고 재시도하지 않는다.
        마지막 매수 시각을 알 수 없으면(조회 실패/이력 없음) 그 종목은 건드리지 않는다."""
        today = now.date()
        if self._eod_cut_date == today or now.time().replace(tzinfo=None) < protective_rules.eod_cut_time():
            return
        done_key = f"eod_cut_done:{today.isoformat()}"
        try:
            if await cache.client.get(done_key):
                self._eod_cut_date = today
                return
            await cache.client.setex(done_key, 36 * 3600, "1")
        except Exception as e:
            logger.warning(f"마감 전 손실 정리 완료 키 처리 실패(메모리 기준으로만 하루 1회 보장): {e}")
        self._eod_cut_date = today
        cut_pct = config.EOD_CUT_PCT
        label = protective_rules.EOD_CUT_LABEL

        for symbol, pos in list(self.positions.items()):
            try:
                cur_price, avg_price = pos["cur_price"], pos["avg_price"]
                qty = pos.get("sellable_qty", pos.get("qty", 0))
                if cur_price <= 0 or avg_price <= 0 or qty <= 0 or symbol in self._selling:
                    continue
                pnl_rate = (cur_price - avg_price) / avg_price * 100
                if pnl_rate > cut_pct:
                    continue
                async with db.pool.acquire() as conn:
                    last_buy = await conn.fetchval("""
                        SELECT MAX(ts) FROM trade_history
                        WHERE bot='stock_trader' AND symbol=$1 AND side='BUY'
                    """, symbol)
                if not protective_rules.bought_within_one_trading_day(last_buy, today):
                    continue
            except Exception as e:
                logger.warning(f"마감 전 손실 정리 판정 오류(건너뜀) [{symbol}]: {e}")
                continue

            nm = pos.get("name", symbol)
            self._selling.add(symbol)
            try:
                result = await self.trader.sell(symbol, cur_price, qty, strategy=label, avg_price=avg_price)
                if result.get("success"):
                    _fq = result.get("filled_qty", qty)
                    _fill_price, _fb = resolve_fill_price(result.get("avg_fill_price"), cur_price)
                    if _fb:
                        logger.info(f"체결평균가 없음 — 주문가 대체 기록 [{symbol}] {_fill_price:,.0f}원")
                    _fpnl = int((_fill_price - avg_price) * _fq)
                    remain = qty - _fq
                    await db.insert_trade(
                        bot="stock_trader", asset_type="stock", symbol=symbol, side="SELL",
                        price=_fill_price, quantity=_fq, amount=_fill_price * _fq,
                        strategy=label, pnl=_fpnl)
                    if remain > 0 and result.get("order_no"):
                        await register_partial_fill(
                            cache.client, order_no=result["order_no"], symbol=symbol,
                            side="SELL", bot="stock_trader", requested_qty=qty, recorded_qty=_fq,
                            strategy=label, price=_fill_price, cost_basis_avg_price=avg_price)
                    # [AT] fix/rule-exit-journal: 매매일지 1행(격리·타임아웃, 실패해도 흐름 불변)
                    await log_rule_exit_journal(
                        db.pool, kind=RULE_EXIT_KIND_EOD_CUT, symbol=symbol, name=nm, strategy=label,
                        price=_fill_price, qty=_fq, pnl=_fpnl, pnl_rate=pnl_rate)
                    await self._invalidate_position_cache()
                    if remain > 0:
                        pos["qty"] = remain
                        pos["sellable_qty"] = remain
                        self.positions[symbol] = pos
                    else:
                        self.positions.pop(symbol, None)
                    from common.telegram import send_stock
                    await send_stock(
                        f"🧹 <b>{nm}({symbol}) 마감 전 손실 정리 {pnl_rate:+.1f}%</b>\n"
                        f"{_fq}주 @ {_fill_price:,.0f}원 (손익 {_fpnl:+,}원, 기준 {cut_pct:+.1f}% 이하·매수 후 1거래일 이내)"
                        + (f"\n⚠️ 잔여 {remain}주는 추가 체결 발생 시 자동 추적·기록합니다(재주문 없음)." if remain > 0 else ""))
                    logger.info(f"🧹 마감 전 손실 정리 체결 [{symbol}] {pnl_rate:+.1f}% ({_fq}/{qty}주)")
                elif result.get("pending"):
                    logger.info(f"⏳ 마감 전 손실 정리 매도 체결 확인 대기 [{symbol}] (pending)")
                else:
                    raise RuntimeError(str(result.get("error", "알 수 없음")))
            except Exception as e:
                logger.warning(f"마감 전 손실 정리 매도 실패 [{symbol}]: {e}")
                try:
                    from common.telegram import send_stock
                    await send_stock(
                        f"⚠️ <b>{nm}({symbol}) 마감 전 손실 정리 매도 실패</b> {pnl_rate:+.1f}%\n"
                        f"사유: {e} — 자동 재시도 없음, 직접 확인해 주세요.")
                except Exception:
                    pass
            finally:
                self._selling.discard(symbol)

    async def _note_short_history_skip(self, symbol: str, n_rows: int):
        """일봉 21행 미만이라 신호 계산을 건너뛴 종목을 기록한다(관측 전용 — 매매 판단 불변).
        같은 종목은 하루 1회만 WARNING 로그를 남기고(사이클마다 반복 금지), Redis 집합
        health:short_history:YYYY-MM-DD에 종목을 모아 일일 점검 리포트가 집계한다(7일 TTL).
        어떤 오류도 사이클을 막지 않는다."""
        try:
            today = datetime.now(KST).date()
            if getattr(self, "_short_history_logged_date", None) != today:
                self._short_history_logged_date = today
                self._short_history_logged = set()
            if symbol not in self._short_history_logged:
                self._short_history_logged.add(symbol)
                logger.warning(f"⚠️ [{symbol}] 일봉 {n_rows}행(<21) — 신호 계산 건너뜀(일봉 부족)")
            key = f"health:short_history:{today.isoformat()}"
            await cache.client.sadd(key, symbol)
            await cache.client.expire(key, 86400 * 7)
        except Exception as e:
            logger.debug(f"일봉 부족 skip 기록 실패(무시): {e}")

    async def _run_cycle(self):
        active_strategies = self.get_all_active_strategies()
        if not active_strategies:
            logger.info("⏸️ 활성화된 전략 없음 — 대기")
            return

        logger.info(f"📋 활성 전략: {[s[0] for s in active_strategies]}")

        strat_name, params = active_strategies[0]
        max_positions = int(params.get("max_positions", 5))

        # ① 보유 포지션 조회 & 손절/익절 체크
        positions_ok = await self._load_positions()

        # [AT] feat/exit-shadow-judgment: 관찰 전용. 격리된 try-except + 별도 태스크라 아래 매매 흐름에 영향 없음.
        await self._exit_shadow_tick(positions_ok)

        default_strategy = self.build_strategy(strat_name, params)

        for symbol, pos in list(self.positions.items()):
            cur_price = pos["cur_price"]
            avg_price = pos["avg_price"]
            # 매도 판단·실행은 '주문가능수량' 기준 (미체결/정산중 물량은 KIS가 매도 거부함)
            qty = pos.get("sellable_qty", pos.get("qty", 0))

            if not default_strategy or cur_price <= 0 or avg_price <= 0:
                continue
            if qty <= 0:
                logger.info(f"⏸️ [{symbol}] 주문가능수량 0 (미체결/정산중) — 매도 판단 스킵")
                continue

            pnl = (cur_price - avg_price) * qty
            pnl_rate = (cur_price - avg_price) / avg_price * 100
            # 청산 SELL의 strategy 라벨 = 이 종목 직전 BUY의 strategy([AT] feat/protective-rules).
            # 없거나 조회 실패면 기존 라벨(활성 전략명)을 쓴다.
            sell_strat = await self._sell_label_strategy(symbol, strat_name)

            # 손절선(strategy_config.stop_loss) 도달 → 즉시 자동 매도 (주인 지시: 알아서 처리)
            if default_strategy.check_stop_loss(avg_price, cur_price):
                nm = pos.get("name", symbol)
                suppress_key = f"sell_fail_suppress:{symbol}"
                try:
                    if await cache.client.get(suppress_key):
                        logger.debug(f"⏸️ [{symbol}] 손절 실패 쿨다운 중 — 매도 스킵")
                        await self._maybe_alert_stop_loss_worsening(symbol, nm, pnl_rate)
                        continue
                except Exception:
                    pass
                try:
                    # 속도제한(초당 거래건수 초과, EGW00201) 자동 재시도는
                    # KISTrader.sell() 내부에서 처리된다.
                    result = await self.trader.sell(
                        symbol, cur_price, qty, strategy=f"{sell_strat}_손절", avg_price=avg_price)
                    if result.get("success"):
                        _fq = result.get("filled_qty", qty)
                        # trade_history.price는 체결평균가 기준으로 기록한다(주문가=cur_price는
                        # 체결평균가를 못 구했을 때만 대체값으로 쓴다, [AT] record-fill-price).
                        _fill_price, _used_fallback = resolve_fill_price(
                            result.get("avg_fill_price"), cur_price)
                        if _used_fallback:
                            logger.info(f"체결평균가 없음 — 주문가 대체 기록 [{symbol}] {_fill_price:,.0f}원")
                        _fpnl = int((_fill_price - avg_price) * _fq)
                        remain = qty - _fq
                        await db.insert_trade(
                            bot="stock_trader", asset_type="stock",
                            symbol=symbol, side="SELL", price=_fill_price, quantity=_fq,
                            amount=_fill_price * _fq, strategy=f"{sell_strat}_손절", pnl=_fpnl,
                        )
                        if remain > 0 and result.get("order_no"):
                            # 재조회 윈도(1.5+3+7초) 안에 KIS가 전량 체결을 아직 반영하지
                            # 못했을 수 있어, 늦게 들어오는 추가 체결분을 공용
                            # late_fill_tracker가 잡아내도록 등록한다(중복 매도 주문은 내지
                            # 않음 — 증가분만 trade_history에 추가 기록, [AT]
                            # fix/sell-partial-fill-tracking, 10/16 002030 SELL KIS=3
                            # DB=2 사고 수정).
                            await register_partial_fill(
                                cache.client, order_no=result["order_no"], symbol=symbol,
                                side="SELL", bot="stock_trader", requested_qty=qty, recorded_qty=_fq,
                                strategy=f"{sell_strat}_손절", price=_fill_price,
                                cost_basis_avg_price=avg_price,
                            )
                        # [AT] fix/rule-exit-journal: 매매일지 1행(격리·타임아웃, 실패해도 흐름 불변)
                        await log_rule_exit_journal(
                            db.pool, kind=RULE_EXIT_KIND_STOP_LOSS, symbol=symbol, name=nm,
                            strategy=f"{sell_strat}_손절", price=_fill_price, qty=_fq, pnl=_fpnl,
                            pnl_rate=pnl_rate)
                        await self._invalidate_position_cache()
                        try:
                            await cache.client.delete(f"sell_fail_streak:{symbol}")
                            await cache.client.delete(f"sell_fail_alert_5m:{symbol}")
                        except Exception:
                            pass
                        from common.telegram import send_stock
                        await send_stock(
                            f"🔴 <b>{nm}({symbol}) 손절 매도 체결 {pnl_rate:+.1f}%</b>\n"
                            f"{_fq}주 @ {_fill_price:,.0f}원 (손실 {_fpnl:+,}원)\n"
                            f"평단 {avg_price:,.0f} → 매도 {_fill_price:,.0f}"
                            + (f"\n잔여 {remain}주는 다음 사이클에 즉시 재시도합니다." if remain > 0 else "")
                        )
                        logger.info(f"🔴 손절 자동매도 체결 [{symbol}] {pnl_rate:+.1f}% ({_fq}주 체결, 잔여 {remain}주)")
                        if remain > 0:
                            # 부분체결: 포지션을 지우지 않고 잔량을 유지해 다음 사이클에 즉시 재시도
                            pos["qty"] = remain
                            pos["sellable_qty"] = remain
                            self.positions[symbol] = pos
                        else:
                            try:
                                await cache.client.delete(
                                    f"half_tp:{symbol}", f"half_lock_done:{symbol}",
                                    f"trailing_high:{symbol}")
                            except Exception:
                                pass
                            self.positions.pop(symbol, None)
                            try:
                                from common.alert_throttle import reset_symbol_alert
                                await reset_symbol_alert(symbol, redis_client=cache.client)
                            except Exception:
                                pass
                    elif result.get("pending"):
                        # 체결 확인 대기 중 — 실패로 단정하지 않는다. 억제키/실패알림을 남기지
                        # 않고 백그라운드 _reconcile_pending_orders()가 확정짓게 둔다.
                        logger.info(f"⏳ 손절 매도 체결 확인 대기 [{symbol}] {pnl_rate:+.1f}% (pending)")
                    else:
                        err_msg = str(result.get('error', '알 수 없음'))
                        suppress_sec, fail_count = await self._compute_stop_loss_suppress_sec(symbol, err_msg)
                        try:
                            suppress_val = json.dumps({
                                "reason": err_msg, "ts": datetime.now().timestamp(), "fail_count": fail_count,
                            })
                            await cache.client.setex(suppress_key, suppress_sec, suppress_val)
                        except Exception:
                            pass
                        try:
                            from common.alert_throttle import should_send_symbol_alert
                            should_send = await should_send_symbol_alert(
                                symbol, "sell_fail", err_msg,
                                min_interval_sec=3600, redis_client=cache.client
                            )
                            if should_send:
                                from common.telegram import send_stock
                                await send_stock(
                                    f"⚠️ <b>{nm}({symbol}) 손절 매도 실패</b> {pnl_rate:+.1f}%\n"
                                    f"사유: {err_msg} — {self._format_suppress_sec(suppress_sec)} 재시도 억제 "
                                    f"(연속 {fail_count}회)"
                                )
                        except Exception:
                            pass
                        logger.warning(
                            f"손절 매도 실패 [{symbol}]: {err_msg} (연속 {fail_count}회, {suppress_sec}초 억제)"
                        )
                except Exception as e:
                    logger.warning(f"손절 자동매도 오류 [{symbol}]: {e}")
                continue

            # 급등 절반익절: 1시간 내 +10%p 이상 급등 시 절반 자동 매도 (완만한 상승은 제외)
            try:
                surge_key = f"surge_ref:{symbol}"
                ref = await cache.client.get(surge_key)
                now_ts = datetime.now().timestamp()
                if ref:
                    ref_price, ref_ts = map(float, ref.split(":"))
                    if now_ts - ref_ts > 3600:
                        # 1시간 지난 기준가는 폐기하고 현재가로 갱신
                        await cache.client.setex(surge_key, 3600, f"{cur_price}:{now_ts}")
                        ref_price = cur_price
                else:
                    await cache.client.setex(surge_key, 3600, f"{cur_price}:{now_ts}")
                    ref_price = cur_price

                surge_rate = (cur_price - ref_price) / ref_price * 100 if ref_price > 0 else 0
                if surge_rate >= 10.0 and qty >= 2 and \
                   not await cache.client.get(f"surge_tp:{symbol}"):
                    half_qty = qty // 2
                    requested_half_qty = half_qty
                    result = await self.trader.sell(
                        symbol, cur_price, half_qty,
                        strategy=f"{sell_strat}_급등절반익절", avg_price=avg_price)
                    if result["success"]:
                        half_qty = result.get("filled_qty", half_qty)
                        _fill_price, _used_fallback = resolve_fill_price(
                            result.get("avg_fill_price"), cur_price)
                        if _used_fallback:
                            logger.info(f"체결평균가 없음 — 주문가 대체 기록 [{symbol}] {_fill_price:,.0f}원")
                        half_pnl = int((_fill_price - avg_price) * half_qty)
                        await db.insert_trade(
                            bot="stock_trader", asset_type="stock",
                            symbol=symbol, side="SELL",
                            price=_fill_price, quantity=half_qty,
                            amount=_fill_price * half_qty,
                            strategy=f"{sell_strat}_급등절반익절", pnl=half_pnl,
                        )
                        if half_qty < requested_half_qty and result.get("order_no"):
                            await register_partial_fill(
                                cache.client, order_no=result["order_no"], symbol=symbol,
                                side="SELL", bot="stock_trader", requested_qty=requested_half_qty,
                                recorded_qty=half_qty, strategy=f"{sell_strat}_급등절반익절",
                                price=_fill_price, cost_basis_avg_price=avg_price,
                            )
                        await self._invalidate_position_cache()
                        await cache.client.setex(f"surge_tp:{symbol}", 86400, "1")
                        try:
                            from common.telegram import CHANNEL_SLIM, fill_summary_line, send_report, send_stock
                            await send_stock(
                                f"🚀 <b>{pos.get('name', symbol)} 급등 절반 익절</b>\n"
                                f"1시간 내 {surge_rate:+.1f}% 급등 — {half_qty}주 매도 @ {_fill_price:,.0f}원 "
                                f"(전체 손익 {pnl_rate:+.1f}%, 실현 {half_pnl:+,}원)\n"
                                f"잔여 {qty - half_qty}주는 트레일링으로 계속 관리합니다.")
                            if not CHANNEL_SLIM:
                                await send_report(fill_summary_line(
                                    name=pos.get('name', symbol), symbol=symbol, side_kr="매도",
                                    qty=half_qty, price=_fill_price, pnl_rate=pnl_rate))
                        except Exception:
                            pass
                        pos["qty"] = qty - half_qty
                        self.positions[symbol] = pos
                        continue
                    elif result.get("pending"):
                        logger.info(f"⏳ 급등 절반익절 매도 체결 확인 대기 [{symbol}] (pending)")
            except Exception as e:
                logger.warning(f"급등 절반익절 처리 오류 [{symbol}]: {e}")

            # 익절 구간 판단 +1~5%: 진입 신호(strategy.generate_signal)가 아직 살아있으면
            # (예: MA크로스 골든크로스 유지) 보유 지속, 신호가 꺾였으면(데드크로스 전환 등)
            # 당일 중 전량 매도로 확정 (차등 익절 정책, PM 승인)
            if self.classify_exit_band(pnl_rate) == self.EXIT_BAND_SIGNAL_CHECK \
                    and qty >= 1 and symbol not in self._selling:
                try:
                    rows = await db.get_recent_ohlcv(symbol, limit=100, asset="stock", daily=True)
                    entry_prices = [float(r["close"]) for r in rows] if rows else []
                    sig = default_strategy.generate_signal(symbol, entry_prices) if entry_prices else None
                    if sig == "SELL":
                        result = await self.trader.sell(
                            symbol, cur_price, qty,
                            strategy=f"{sell_strat}_구간익절_신호소멸", avg_price=avg_price)
                        if result.get("success"):
                            sold_qty = result.get("filled_qty", qty)
                            _fill_price, _used_fallback = resolve_fill_price(
                                result.get("avg_fill_price"), cur_price)
                            if _used_fallback:
                                logger.info(f"체결평균가 없음 — 주문가 대체 기록 [{symbol}] {_fill_price:,.0f}원")
                            s_pnl = int((_fill_price - avg_price) * sold_qty)
                            remain = qty - sold_qty
                            await db.insert_trade(
                                bot="stock_trader", asset_type="stock",
                                symbol=symbol, side="SELL",
                                price=_fill_price, quantity=sold_qty,
                                amount=_fill_price * sold_qty,
                                strategy=f"{sell_strat}_구간익절_신호소멸", pnl=s_pnl,
                            )
                            if remain > 0 and result.get("order_no"):
                                await register_partial_fill(
                                    cache.client, order_no=result["order_no"], symbol=symbol,
                                    side="SELL", bot="stock_trader", requested_qty=qty,
                                    recorded_qty=sold_qty, strategy=f"{sell_strat}_구간익절_신호소멸",
                                    price=_fill_price, cost_basis_avg_price=avg_price,
                                )
                            await self._invalidate_position_cache()
                            from common.telegram import CHANNEL_SLIM, fill_summary_line, send_report, send_stock
                            await send_stock(
                                f"🟡 <b>{pos.get('name', symbol)} 익절(+1~5% 신호소멸 전량매도)</b>\n"
                                f"{sold_qty}주 매도 @ {_fill_price:,.0f}원 (손익 {pnl_rate:+.1f}%, 실현 {s_pnl:+,}원)\n"
                                f"사유: {strat_name} 진입 신호 소멸(데드크로스 등)"
                                + (f"\n잔여 {remain}주는 다음 사이클에 즉시 재시도합니다." if remain > 0 else "")
                            )
                            if not CHANNEL_SLIM:
                                await send_report(fill_summary_line(
                                    name=pos.get('name', symbol), symbol=symbol, side_kr="매도",
                                    qty=sold_qty, price=_fill_price, pnl_rate=pnl_rate))
                            if remain > 0:
                                pos["qty"] = remain
                                pos["sellable_qty"] = remain
                                self.positions[symbol] = pos
                            else:
                                self.positions.pop(symbol, None)
                                try:
                                    from datetime import datetime as _dt
                                    _now = _dt.now()
                                    _eod = _now.replace(hour=23, minute=59, second=0)
                                    await cache.client.setex(
                                        f"rebuy_block:{symbol}",
                                        max(60, int((_eod - _now).total_seconds())), "tp")
                                except Exception:
                                    pass
                                try:
                                    from common.alert_throttle import reset_symbol_alert
                                    await reset_symbol_alert(symbol, redis_client=cache.client)
                                except Exception:
                                    pass
                            continue
                        elif result.get("pending"):
                            logger.info(
                                f"⏳ 구간익절(+1~5% 신호소멸) 매도 체결 확인 대기 [{symbol}] (pending)")
                        else:
                            logger.warning(
                                f"구간익절(+1~5% 신호소멸) 매도 실패 [{symbol}]: {result.get('error')}")
                except Exception as e:
                    logger.warning(f"구간 익절(+1~5%) 판단 오류 [{symbol}]: {e}")

            # 익절 AI 판단: +5% 이상이면 자비스가 HOLD/HALF/ALL 판단 (30분 쿨다운)
            # 차등 익절 정책(PM 승인)으로 문턱을 3%→5%로 상향. +10% 이상 절반확정·
            # 트레일링 스탑은 다음 단계에서 별도 구현 예정 — 그 전까지는 이 AI 판단이
            # +5% 이상 전 구간에 적용된다.
            exit_band = self.classify_exit_band(pnl_rate)
            if exit_band == self.EXIT_BAND_AI_JUDGE and qty >= 1 and symbol not in self._selling:
                try:
                    if not await cache.client.get(f"exit_ai_cool:{symbol}"):
                        await cache.client.setex(f"exit_ai_cool:{symbol}", 1800, "1")
                        import aiohttp as http
                        decision, reason = "HOLD", ""
                        judge_status, judge_error = None, None  # [AT] feat/exit-decision-log (관찰 전용)
                        _judge_t0 = _time.monotonic()
                        try:
                            async with http.ClientSession() as session:
                                resp = await session.post(
                                    f"{DASHBOARD_URL}/api/jarvis/exit_decision",
                                    json={"symbol": symbol, "name": pos.get("name", symbol),
                                          "qty": qty, "avg_price": avg_price,
                                          "cur_price": cur_price, "pnl_rate": pnl_rate},
                                    timeout=http.ClientTimeout(total=25))
                                dj = await resp.json()
                                decision = dj.get("decision", "HOLD")
                                reason = dj.get("reason", "")
                                judge_status = dj.get("status")
                        except Exception as de:
                            logger.warning(f"익절 판단 요청 실패 [{symbol}]: {de}")
                            judge_error = ("timeout" if isinstance(de, (asyncio.TimeoutError, TimeoutError))
                                           else "request_error")
                            if not reason:
                                reason = f"요청 실패: {type(de).__name__}"

                        # [AT] feat/exit-decision-log: 판단 1건을 stark_decisions 에 기록(관찰 전용).
                        # 위 판단 결과·아래 매도 로직은 건드리지 않으며, 기록 실패는 여기서 격리한다.
                        try:
                            await log_exit_judgment(
                                db.pool, symbol=symbol, name=pos.get("name", symbol), strategy=sell_strat,
                                decision=decision, reason=reason, status=judge_status, call_error=judge_error,
                                qty=qty, avg_price=avg_price, cur_price=cur_price, pnl_rate=pnl_rate,
                                elapsed_ms=int((_time.monotonic() - _judge_t0) * 1000))
                        except Exception as le:
                            logger.warning(f"익절 판단 기록 실패(무시) [{symbol}]: {le}")

                        if decision in ("HALF", "ALL") and symbol not in self._selling:
                            self._selling.add(symbol)
                            sell_qty = max(1, qty // 2) if (decision == "HALF" and qty >= 2) else qty
                            requested_sell_qty = sell_qty
                            try:
                                result = await self.trader.sell(
                                    symbol, cur_price, sell_qty,
                                    strategy=f"{sell_strat}_AI익절{decision}", avg_price=avg_price)
                            finally:
                                self._selling.discard(symbol)
                            if result.get("success"):
                                sell_qty = result.get("filled_qty", sell_qty)
                                _fill_price, _used_fallback = resolve_fill_price(
                                    result.get("avg_fill_price"), cur_price)
                                if _used_fallback:
                                    logger.info(f"체결평균가 없음 — 주문가 대체 기록 [{symbol}] {_fill_price:,.0f}원")
                                s_pnl = int((_fill_price - avg_price) * sell_qty)
                                await db.insert_trade(
                                    bot="stock_trader", asset_type="stock",
                                    symbol=symbol, side="SELL",
                                    price=_fill_price, quantity=sell_qty,
                                    amount=_fill_price * sell_qty,
                                    strategy=f"{sell_strat}_AI익절{decision}", pnl=s_pnl,
                                )
                                if sell_qty < requested_sell_qty and result.get("order_no"):
                                    await register_partial_fill(
                                        cache.client, order_no=result["order_no"], symbol=symbol,
                                        side="SELL", bot="stock_trader", requested_qty=requested_sell_qty,
                                        recorded_qty=sell_qty, strategy=f"{sell_strat}_AI익절{decision}",
                                        price=_fill_price, cost_basis_avg_price=avg_price,
                                    )
                                await self._invalidate_position_cache()
                                from common.telegram import CHANNEL_SLIM, fill_summary_line, send_report, send_stock
                                remain = qty - sell_qty
                                await send_stock(
                                    f"🤖 <b>{pos.get('name', symbol)} 익절(+5%↑ AI판단 {decision})</b>\n"
                                    f"{sell_qty}주 매도 @ {_fill_price:,.0f}원 (손익 {pnl_rate:+.1f}%, 실현 {s_pnl:+,}원)\n"
                                    f"근거: {reason}\n"
                                    + (f"잔여 {remain}주는 계속 보유·관찰합니다." if remain > 0 else "전량 매도 완료.")
                                )
                                if not CHANNEL_SLIM:
                                    await send_report(fill_summary_line(
                                        name=pos.get('name', symbol), symbol=symbol, side_kr="매도",
                                        qty=sell_qty, price=_fill_price, pnl_rate=pnl_rate))
                                if remain > 0:
                                    pos["qty"] = remain
                                    self.positions[symbol] = pos
                                else:
                                    self.positions.pop(symbol, None)
                                    try:
                                        from common.alert_throttle import reset_symbol_alert
                                        await reset_symbol_alert(symbol, redis_client=cache.client)
                                    except Exception:
                                        pass
                                    try:
                                        from datetime import datetime as _dt
                                        _now = _dt.now()
                                        _eod = _now.replace(hour=23, minute=59, second=0)
                                        await cache.client.setex(
                                            f"rebuy_block:{symbol}",
                                            max(60, int((_eod - _now).total_seconds())), "tp")
                                    except Exception:
                                        pass
                            elif result.get("pending"):
                                # 체결 확인 대기 중 — 쿨다운 연장/실패 매매일지/실패알림 없이
                                # 백그라운드 _reconcile_pending_orders()가 확정짓게 둔다.
                                logger.info(
                                    f"⏳ AI 익절 매도 체결 확인 대기 [{symbol}] (pending, 판단 {decision})")
                            else:
                                # 매도 실패: 체결이 전혀 없었으므로 trade_history에는 기록하지
                                # 않는다(체결 수량 0인 행을 남기면 안 됨 — [AT] fix/record-filled-qty).
                                # 원인은 로그·텔레그램 알림으로만 남기고, 반복 재시도 방지 위해
                                # 쿨다운을 대폭 연장한다.
                                _err = result.get("error", "알 수 없음")
                                logger.warning(f"AI 익절 매도 실패 [{symbol}]: {_err}")
                                await cache.client.setex(f"exit_ai_cool:{symbol}", 6 * 3600, "1")
                                try:
                                    from common.alert_throttle import should_send_symbol_alert
                                    should_send = await should_send_symbol_alert(
                                        symbol, "exit_ai_fail", _err,
                                        min_interval_sec=3600, redis_client=cache.client
                                    )
                                    if should_send:
                                        from common.telegram import send_stock
                                        await send_stock(
                                            f"⚠️ <b>{pos.get('name', symbol)} AI 익절 매도 실패</b>\n"
                                            f"판단: {decision} {sell_qty}주 시도\n사유: {_err}\n"
                                            f"6시간 동안 이 종목 재시도를 중단합니다.")
                                except Exception:
                                    pass
                                continue
                except Exception as e:
                    logger.warning(f"AI 익절 판단 처리 오류 [{symbol}]: {e}")

            # 익절 +10% 이상: 절반 즉시 확정 매도 + 잔여는 고점 대비 -TRAILING_STOP_PCT%
            # 하락 시 전량 매도하는 트레일링 스탑으로 관리 (차등 익절 정책 2단계, PM 승인)
            if exit_band == self.EXIT_BAND_HALF_LOCK_TRAIL and qty >= 1 and symbol not in self._selling:
                half_lock_key = f"half_lock_done:{symbol}"
                trailing_high_key = f"trailing_high:{symbol}"
                try:
                    if not await cache.client.get(half_lock_key):
                        half_qty = max(1, qty // 2)
                        self._selling.add(symbol)
                        try:
                            result = await self.trader.sell(
                                symbol, cur_price, half_qty,
                                strategy=f"{sell_strat}_절반확정", avg_price=avg_price)
                        finally:
                            self._selling.discard(symbol)
                        if result.get("success"):
                            sold_qty = result.get("filled_qty", half_qty)
                            _fill_price, _used_fallback = resolve_fill_price(
                                result.get("avg_fill_price"), cur_price)
                            if _used_fallback:
                                logger.info(f"체결평균가 없음 — 주문가 대체 기록 [{symbol}] {_fill_price:,.0f}원")
                            s_pnl = int((_fill_price - avg_price) * sold_qty)
                            remain = qty - sold_qty
                            await db.insert_trade(
                                bot="stock_trader", asset_type="stock",
                                symbol=symbol, side="SELL",
                                price=_fill_price, quantity=sold_qty,
                                amount=_fill_price * sold_qty,
                                strategy=f"{sell_strat}_절반확정", pnl=s_pnl,
                            )
                            if remain > 0 and result.get("order_no"):
                                await register_partial_fill(
                                    cache.client, order_no=result["order_no"], symbol=symbol,
                                    side="SELL", bot="stock_trader", requested_qty=half_qty,
                                    recorded_qty=sold_qty, strategy=f"{sell_strat}_절반확정",
                                    price=_fill_price, cost_basis_avg_price=avg_price,
                                )
                            await self._invalidate_position_cache()
                            await cache.client.setex(half_lock_key, 30 * 86400, "1")
                            await cache.client.setex(trailing_high_key, 30 * 86400, str(cur_price))
                            from common.telegram import CHANNEL_SLIM, fill_summary_line, send_report, send_stock
                            await send_stock(
                                f"🟢 <b>{pos.get('name', symbol)} 익절(+10%↑ 절반확정)</b>\n"
                                f"{sold_qty}주 매도 @ {_fill_price:,.0f}원 (손익 {pnl_rate:+.1f}%, 실현 {s_pnl:+,}원)\n"
                                f"잔여 {remain}주는 고점 대비 -{self.TRAILING_STOP_PCT:.0f}% 하락 시 "
                                f"전량 매도하는 트레일링 스탑으로 관리합니다."
                            )
                            if not CHANNEL_SLIM:
                                await send_report(fill_summary_line(
                                    name=pos.get('name', symbol), symbol=symbol, side_kr="매도",
                                    qty=sold_qty, price=_fill_price, pnl_rate=pnl_rate))
                            if remain > 0:
                                pos["qty"] = remain
                                pos["sellable_qty"] = remain
                                self.positions[symbol] = pos
                            else:
                                self.positions.pop(symbol, None)
                                await cache.client.delete(half_lock_key, trailing_high_key)
                            continue
                        elif result.get("pending"):
                            logger.info(f"⏳ 절반확정 매도 체결 확인 대기 [{symbol}] (pending)")
                        else:
                            logger.warning(f"절반확정 매도 실패 [{symbol}]: {result.get('error')}")
                    else:
                        high_raw = await cache.client.get(trailing_high_key)
                        high = float(high_raw) if high_raw else cur_price
                        if cur_price > high:
                            high = cur_price
                            await cache.client.setex(trailing_high_key, 30 * 86400, str(high))

                        drop_pct = (high - cur_price) / high * 100 if high > 0 else 0
                        if drop_pct >= self.TRAILING_STOP_PCT:
                            self._selling.add(symbol)
                            try:
                                result = await self.trader.sell(
                                    symbol, cur_price, qty,
                                    strategy=f"{sell_strat}_트레일링스탑", avg_price=avg_price)
                            finally:
                                self._selling.discard(symbol)
                            if result.get("success"):
                                sold_qty = result.get("filled_qty", qty)
                                _fill_price, _used_fallback = resolve_fill_price(
                                    result.get("avg_fill_price"), cur_price)
                                if _used_fallback:
                                    logger.info(f"체결평균가 없음 — 주문가 대체 기록 [{symbol}] {_fill_price:,.0f}원")
                                s_pnl = int((_fill_price - avg_price) * sold_qty)
                                remain = qty - sold_qty
                                await db.insert_trade(
                                    bot="stock_trader", asset_type="stock",
                                    symbol=symbol, side="SELL",
                                    price=_fill_price, quantity=sold_qty,
                                    amount=_fill_price * sold_qty,
                                    strategy=f"{sell_strat}_트레일링스탑", pnl=s_pnl,
                                )
                                if remain > 0 and result.get("order_no"):
                                    await register_partial_fill(
                                        cache.client, order_no=result["order_no"], symbol=symbol,
                                        side="SELL", bot="stock_trader", requested_qty=qty,
                                        recorded_qty=sold_qty, strategy=f"{sell_strat}_트레일링스탑",
                                        price=_fill_price, cost_basis_avg_price=avg_price,
                                    )
                                await self._invalidate_position_cache()
                                from common.telegram import CHANNEL_SLIM, fill_summary_line, send_report, send_stock
                                await send_stock(
                                    f"📉 <b>{pos.get('name', symbol)} 트레일링 스탑 발동"
                                    f"(고점 대비 -{self.TRAILING_STOP_PCT:.0f}%)</b>\n"
                                    f"{sold_qty}주 매도 @ {_fill_price:,.0f}원 (손익 {pnl_rate:+.1f}%, 실현 {s_pnl:+,}원)\n"
                                    f"고점 {high:,.0f}원 대비 {drop_pct:.1f}% 하락"
                                    + (f"\n잔여 {remain}주는 다음 사이클에 즉시 재시도합니다." if remain > 0 else "")
                                )
                                if not CHANNEL_SLIM:
                                    await send_report(fill_summary_line(
                                        name=pos.get('name', symbol), symbol=symbol, side_kr="매도",
                                        qty=sold_qty, price=_fill_price, pnl_rate=pnl_rate))
                                if remain > 0:
                                    pos["qty"] = remain
                                    pos["sellable_qty"] = remain
                                    self.positions[symbol] = pos
                                else:
                                    self.positions.pop(symbol, None)
                                    await cache.client.delete(half_lock_key, trailing_high_key)
                                    try:
                                        from common.alert_throttle import reset_symbol_alert
                                        await reset_symbol_alert(symbol, redis_client=cache.client)
                                    except Exception:
                                        pass
                                    try:
                                        from datetime import datetime as _dt
                                        _now = _dt.now()
                                        _eod = _now.replace(hour=23, minute=59, second=0)
                                        await cache.client.setex(
                                            f"rebuy_block:{symbol}",
                                            max(60, int((_eod - _now).total_seconds())), "tp")
                                    except Exception:
                                        pass
                                continue
                            elif result.get("pending"):
                                logger.info(f"⏳ 트레일링 스탑 매도 체결 확인 대기 [{symbol}] (pending)")
                            else:
                                logger.warning(f"트레일링 스탑 매도 실패 [{symbol}]: {result.get('error')}")
                except Exception as e:
                    logger.warning(f"절반확정/트레일링 처리 오류 [{symbol}]: {e}")

        # 마감 전 손실 정리(15:20 KST~, 하루 1회) — 보유 조회가 성공한 사이클에서만. 오류가 사이클을 막지 않게 격리.
        if positions_ok and config.EOD_CUT_ENABLED:
            try:
                await self._eod_loss_cut(datetime.now(KST))
            except Exception as e:
                logger.warning(f"마감 전 손실 정리 오류(무시): {e}")

        if not positions_ok:
            return

        # ② 신규 진입 신호 체크
        if len(self.positions) >= max_positions:
            logger.info(f"⚠️ 최대 보유 종목수 ({len(self.positions)}/{max_positions})")
            return

        # 당일 2회 이상 손절 → 신규 매수 중단 (틸트 방지)
        stop_cnt = await self._daily_stop_count()
        if stop_cnt >= 2:
            logger.info(f"🛑 오늘 손절 {stop_cnt}회 → 당일 신규 매수 중단")
            return

        try:
            symbols = await db.get_watchlist_symbols()
            if not symbols:
                symbols = config.STOCK_SYMBOLS
                logger.info("⚠️ watchlist 비어있음 → 환경변수 STOCK_SYMBOLS 사용")
        except Exception:
            symbols = config.STOCK_SYMBOLS

        # 잔고는 사이클 시작 시 1회만 조회해 재사용한다(종목마다 조회하면 KIS 호출이
        # 급증해 초당 거래건수 제한에 걸림). 매수 체결 때마다 체결 금액만큼 아래 cash를
        # 로컬에서 차감해 같은 사이클의 다음 종목 판단에 반영한다(실제 체결가/수량은
        # dashboard가 최종 사이징하므로 근사치지만, self.positions 등록 값과 동일 기준).
        available_cash = await self.trader.get_balance()
        cash = available_cash.get("cash", 0)
        cash_stale = bool(available_cash.get("stale"))
        if cash <= 0:
            try:
                cached = await cache.client.get("stock:balance")
                if cached:
                    bal = json.loads(cached)
                    cash = int(bal.get("cash", 0))
            except Exception:
                pass
        if cash <= 0:
            logger.warning("⚠️ 잔고 조회 실패 → 이번 사이클 신규 매수 스킵 (다음 사이클 재시도)")
            return
        equity = float(available_cash.get("total") or 0)
        if equity <= 0:
            # 총자산을 모르면 INITIAL_SEED_KRW로 대신 추정해 사이징하지 않고 이번 사이클 매수를 보류한다
            # ([AT] fix/balance-fields)
            logger.warning("⚠️ 총자산 조회 실패(total=0) → 이번 사이클 신규 매수 보류 (INITIAL_SEED_KRW 폴백 안 함)")
            return

        for symbol in symbols:
            if symbol in self.positions:
                continue

            rows = await db.get_recent_ohlcv(symbol, limit=100, asset="stock", daily=True)
            if len(rows) < 21:
                # [AT] fix/scan-surge-prefilter-and-collect-gate: 동작은 그대로(skip) — 가시화만 추가.
                await self._note_short_history_skip(symbol, len(rows))
                continue

            prices = [float(r["close"]) for r in rows]

            # 전략 신호 체크
            signal_type = "HOLD"
            triggered_strategy = ""
            for s_name, s_params in active_strategies:
                s_obj = self.build_strategy(s_name, s_params)
                if not s_obj:
                    continue
                sig = s_obj.generate_signal(symbol, prices)
                if sig == "BUY":
                    signal_type = "BUY"
                    triggered_strategy = s_name
                    break

            if signal_type != "BUY":
                continue

            logger.info(f"📈 [{symbol}] {triggered_strategy} 매수 신호 감지")

            cur_price = await self.trader.get_current_price(symbol)
            if cur_price <= 0:
                continue

            # 투자경고/VI 상태 체크 (신규·추가매수만 차단, 보유종목 강제매도는 하지 않음)
            warning = await self.trader.get_market_warning(symbol)
            if warning is None:
                logger.warning(f"⚠️ [{symbol}] 종목상태 확인 불가 → 안전을 위해 매수 스킵")
                continue
            warn_code = warning.get("mrkt_warn_cls_code", "")
            if warn_code != "00":
                logger.info(f"⚠️ [{symbol}] 투자경고 종목(mrkt_warn_cls_code={warn_code}) — 매수 스킵")
                continue

            # 재매수 금지 체크 (손절 쿨다운)
            allowed, cd_reason = await self._check_rebuy_cooldown(symbol, cur_price)
            if not allowed:
                logger.info(f"⛔ [{symbol}] {cd_reason}")
                continue
            elif cd_reason:
                logger.info(f"✅ [{symbol}] {cd_reason}")

            if cash < 100000:
                logger.info(f"💸 잔고 부족 ({cash:,}원) → 매수 스킵")
                continue

            # ML 예측 계산(ml_predictions 저장, 추후 모델 평가용 기준 데이터) — PM 승인(2026-10-02)으로
            # Jarvis 판단에는 더 이상 전달하지 않는다(buy_prob 90~100% 구간조차 적중률 43.9%/
            # 평균수익 -0.51%로 확률과 적중률 사이에 유의미한 관계가 없음이 확인됨).
            await self._get_ml_result(symbol, rows)

            # 리스크 기반 매수 금액 = 기본(자산×위험비율÷손절률) × 변동성배율.
            # 확신도 배율(EXECUTE=1.0/EXECUTE_SMALL=0.5)과 예수금 최종 캡은 AI 판단 이후
            # dashboard/main.py(jarvis_signal)에서 적용한다 — 판단 시점이 다르기 때문.
            stop_loss_pct = _resolve_stop_loss_pct(s_params.get("stop_loss"), f"사이징 {s_name}")
            base_amount = self._compute_base_amount(equity, stop_loss_pct, config.RISK_PER_TRADE_PCT)
            atr_pct = self._compute_atr_pct(rows, cur_price)
            vol_mult = self._volatility_multiplier(atr_pct)
            planned_amount = base_amount * vol_mult

            if planned_amount < cur_price:
                logger.info(
                    f"💸 [{symbol}] 리스크 기반 매수금액 부족 (기본×변동성={planned_amount:,.0f}원, "
                    f"1주={cur_price:,}원) → 매수 스킵"
                )
                continue
            qty = max(1, int(planned_amount // cur_price))

            # 수급 정보 수집
            supply_reason = "수급 데이터 없음"
            supply_ok = True
            try:
                async with db.pool.acquire() as conn:
                    sup = await conn.fetchrow("""
                        SELECT foreign_net, institution_net
                        FROM stock_supply
                        WHERE symbol=$1
                        ORDER BY date DESC LIMIT 1
                    """, symbol)
                if sup:
                    fn = int(sup["foreign_net"] or 0)
                    inst = int(sup["institution_net"] or 0)
                    supply_reason = f"외국인{fn:+,} 기관{inst:+,}"
                    supply_score = (1 if fn > 0 else -1 if fn < 0 else 0) + \
                                   (1 if inst > 0 else -1 if inst < 0 else 0)
                    if supply_score <= -2:
                        logger.info(f"⛔ [{symbol}] 수급 모두 매도 → 스킵")
                        supply_ok = False
            except Exception as e:
                logger.debug(f"수급 조회 실패: {e}")

            if not supply_ok:
                continue

            # 뉴스 감성 정보
            news_reason = "뉴스 데이터 없음"
            try:
                async with db.pool.acquire() as conn:
                    news = await conn.fetchrow("""
                        SELECT sentiment_score, signal, summary
                        FROM stock_news_sentiment
                        WHERE symbol=$1
                        ORDER BY date DESC LIMIT 1
                    """, symbol)
                if news:
                    news_score = int(news["sentiment_score"] or 0)
                    news_reason = (news["summary"] or news["signal"] or "감성 없음")[:50]
                    if news_score <= -2:
                        logger.info(f"⛔ [{symbol}] 뉴스 부정 → 스킵: {news_reason}")
                        continue
            except Exception as e:
                logger.debug(f"뉴스 조회 실패: {e}")

            # SKIP 쿨다운: 자비스가 30분 내 SKIP한 종목은 재판단 요청 안 함
            try:
                skip_key = f"jarvis:skip:{symbol}"
                if await cache.client.get(skip_key):
                    logger.debug(f"⏸️ [{symbol}] SKIP 쿨다운 중 → 판단 생략")
                    continue
                # 익절 매도 후 당일 재매수 금지
                if await cache.client.get(f"rebuy_block:{symbol}"):
                    logger.debug(f"🚫 [{symbol}] 익절 후 당일 재매수 금지")
                    continue
            except Exception:
                pass

            # ── Jarvis 최종 판단 (매수/매도 결정 + 실행 + 텔레그램 알림 모두 dashboard가 처리) ──
            buy_amount_krw = cur_price * qty
            cash_note = " ⚠️(마지막 확인: 지연됨)" if cash_stale else ""
            reason = (
                f"전략:{triggered_strategy} "
                f"| 수급:{supply_reason} | 뉴스:{news_reason} "
                f"| 예수금:{cash:,.0f}원{cash_note} | 매수예정:{buy_amount_krw:,.0f}원"
            )
            logger.info(f"🤖 [{symbol}] Jarvis 판단 요청 — 예수금 {cash:,.0f}원{cash_note} / 매수 {buy_amount_krw:,.0f}원 ({qty}주×{cur_price:,}원)")

            import aiohttp as http
            try:
                async with http.ClientSession() as session:
                    resp = await session.post(
                        f"{DASHBOARD_URL}/api/jarvis/signal",
                        json={
                            "bot": "stock_trader",
                            "action": "buy",
                            "symbol": symbol,
                            "name": await _resolve_stock_name(symbol),
                            "price": cur_price,
                            "qty": qty,
                            "strategy": triggered_strategy,
                            "reason": reason,
                            # 리스크 기반 사이징(PM 승인, 2026-09-30): 기본×변동성 금액과 예수금을
                            # 그대로 실어 보내 dashboard가 확신도 배율(EXECUTE/EXECUTE_SMALL)을
                            # 적용한 뒤 예수금 기준 최종 캡을 걸 수 있게 한다.
                            "base_amount": planned_amount,
                            "cash": cash,
                        },
                        timeout=http.ClientTimeout(total=60)
                    )
                    result = await resp.json() or {}

                if result.get("executed"):
                    logger.info(f"✅ Jarvis 매수 완료 [{symbol}] {cur_price:,}원 × {qty}주")
                    # positions에 즉시 등록 (중복 방지)
                    self.positions[symbol] = {
                        "symbol": symbol, "name": symbol,
                        "cur_price": cur_price, "avg_price": cur_price,
                        "qty": qty
                    }
                    # 체결 금액만큼 로컬 잔고를 차감해 같은 사이클의 다음 종목 판단에 반영
                    cash -= buy_amount_krw
                    # 최대 포지션 체크
                    if len(self.positions) >= max_positions:
                        break
                else:
                    jarvis_say = result.get("jarvis_reply", "SKIP")[:60]
                    logger.info(f"⏭️ Jarvis 스킵 [{symbol}]: {jarvis_say}")
                    # 30분 쿨다운 기록 (반복 판단·텔레그램 스팸 방지)
                    try:
                        await cache.client.setex(f"jarvis:skip:{symbol}", 1800, "1")
                    except Exception:
                        pass

            except Exception as e:
                logger.error(f"Jarvis 신호 전달 실패 [{symbol}]: {e}")

        # 상태 업데이트
        await cache.set_bot_status("stock_trader", {
            "status":     "running",
            "last_cycle": datetime.now().isoformat(),
            "positions":  len(self.positions),
            "strategy":   strat_name,
        })

    # ── ML 예측 (Jarvis 참고용) ──────────────────────────
    async def _get_ml_result(self, symbol: str, ohlcv_rows: list) -> dict:
        """ML 예측 결과. 성공 시 predict() 결과(success=True, buy_prob 포함) 그대로,
        실패 시 확률을 만들어 내지 않고 {"success": False, "reason": 짧은 사유}만 반환한다."""
        try:
            from ml.model import MLModelManager
            ml = MLModelManager(db_pool=db.pool)
            ohlcv = [{"date": str(r.get("ts",""))[:10].replace("-",""),
                      "open": float(r.get("open",0)), "high": float(r.get("high",0)),
                      "low": float(r.get("low",0)), "close": float(r.get("close",0)),
                      "volume": float(r.get("volume",0))} for r in ohlcv_rows]
            result = await ml.predict(symbol, ohlcv)
        except Exception as e:  # CancelledError/KeyboardInterrupt 는 BaseException 이라 삼키지 않는다
            logger.warning(f"⚠️ [{symbol}] ML 예측 예외: {type(e).__name__}: {str(e)[:200]}")
            return {"success": False, "reason": f"예외:{type(e).__name__}"}

        if not isinstance(result, dict) or not result.get("success"):
            err = (result.get("error") if isinstance(result, dict) else None) or ""
            reason = "모델 없음" if "모델 없음" in err else (err[:40] or "예측 없음")
            logger.info(f"ℹ️ [{symbol}] ML 예측 없음: {reason}")
            return {"success": False, "reason": reason}
        if not isinstance(result.get("buy_prob"), (int, float)):
            logger.warning(f"⚠️ [{symbol}] ML 예측 결과에 buy_prob 없음")
            return {"success": False, "reason": "예측 없음"}
        return result

    @staticmethod
    def _compute_base_amount(equity: float, stop_loss_pct: float, risk_per_trade_pct: float) -> float:
        """기본 매수금액 계산 (common/position_sizing.py로 이관, 여기선 얇은 위임만 유지)."""
        return position_sizing.compute_base_amount(equity, stop_loss_pct, risk_per_trade_pct)

    @staticmethod
    def _compute_atr_pct(rows: list, cur_price: float, period: int = None) -> float:
        """ATR% 계산 (common/position_sizing.py로 이관, 여기선 얇은 위임만 유지)."""
        return position_sizing.compute_atr_pct(rows, cur_price, period)

    @classmethod
    def _volatility_multiplier(cls, atr_pct: float) -> float:
        """변동성 배율 (common/position_sizing.py로 이관, 여기선 얇은 위임만 유지)."""
        return position_sizing.volatility_multiplier(atr_pct)

    # ── 즉시 텔레그램 알림 (손절/익절용) ─────────────────
    async def _notify_trade(self, action: str, symbol: str, name: str,
                             price: int, qty: int, pnl: float = 0,
                             pnl_rate: float = 0, strategy: str = ""):
        """손절/익절 즉시 텔레그램 전송 (Jarvis 경유하지 않고 직접 체결된 경우)"""
        try:
            from common.telegram import send_stock
            now_kst = datetime.now(KST).strftime("%m/%d %H:%M")
            emoji = "🎯" if pnl >= 0 else "🛑"
            msg = (
                f"{emoji} <b>{name}({symbol}) {action} 체결</b>\n"
                f"가격: {price:,}원 × {qty}주\n"
                f"손익: {pnl:+,.0f}원 ({pnl_rate:+.1f}%)\n"
                f"전략: {strategy}\n"
                f"시각: {now_kst}"
            )
            await send_stock(msg)
            logger.info(f"📣 텔레그램: {action} {symbol} {pnl:+,.0f}원")
        except Exception as e:
            logger.warning(f"텔레그램 알림 실패: {e}")

    # ── 6시간 통합 리포트 ────────────────────────────────
    @staticmethod
    def _six_hour_window_has_no_market_overlap(window_start: datetime, window_end: datetime) -> bool:
        """[window_start, window_end) 구간에 평일 장시간(MARKET_OPEN~MARKET_CLOSE)이
        전혀 포함되지 않으면 True. 주말·휴장일은 is_trading_day()로 걸러진다."""
        day = window_start.replace(hour=0, minute=0, second=0, microsecond=0)
        while day < window_end:
            if day.weekday() < 5 and is_trading_day(day.date()):
                open_dt = day.replace(hour=MARKET_OPEN.hour, minute=MARKET_OPEN.minute)
                close_dt = day.replace(hour=MARKET_CLOSE.hour, minute=MARKET_CLOSE.minute)
                if window_start < close_dt and window_end > open_dt:
                    return False
            day += timedelta(days=1)
        return True

    @staticmethod
    def _format_six_hour_report(window_start, window_end, trades, positions, cum_rate, stop_loss,
                                 max_trades=10):
        """6시간 리포트 본문을 만드는 순수 함수(DB·네트워크 접근 없음).
        채널 메시지 금액 정책(PM 승인): 예수금·총자산·평가손익 금액·거래 총액은 절대 넣지
        않고, 주당 체결가와 %만 쓴다.
        - trades: [{side, name, price, quantity, pnl, created_at(tz-aware)}...] (정렬 불필요,
          내부에서 시간순으로 다시 정렬한다)
        - positions: [{name, pnl_rate}...]
        - cum_rate: float 또는 None(None이면 '누적 수익률' 줄 생략 — stale/집계 시작 전 등)
        - stop_loss: float 또는 None(예: -7.0; None이면 손절선 줄 생략)
        """
        if window_start.date() == window_end.date():
            period = f"{window_start.strftime('%m/%d %H:%M')}~{window_end.strftime('%H:%M')}"
        else:
            period = f"{window_start.strftime('%m/%d %H:%M')}~{window_end.strftime('%m/%d %H:%M')}"

        from common.telegram import format_fill_lines

        trades_sorted = sorted(trades, key=lambda t: t['created_at'])
        buys = [t for t in trades_sorted if t['side'] == 'BUY']
        sells = [t for t in trades_sorted if t['side'] == 'SELL']

        lines = [f"📊 주식 6시간 리포트 ({period})", "",
                 f"체결: 매수 {len(buys)}건 / 매도 {len(sells)}건"]
        lines.extend(format_fill_lines(trades_sorted, max_trades=max_trades, with_time=True))

        lines.append("")
        pos_sorted = sorted(positions, key=lambda p: float(p.get('pnl_rate', 0)), reverse=True)
        if pos_sorted:
            lines.append(f"보유 {len(pos_sorted)}종목 (손익률 순)")
            lines.append(" · " + " · ".join(
                f"{p.get('name', '?')} {float(p.get('pnl_rate', 0)):+.1f}%" for p in pos_sorted))
        else:
            lines.append("보유 0종목")

        tail = []
        if pos_sorted and stop_loss is not None:
            worst = min(pos_sorted, key=lambda p: float(p.get('pnl_rate', 0)))
            worst_rate = float(worst.get('pnl_rate', 0))
            if worst_rate < 0:
                tail.append(f"⚠️ 손절선({stop_loss:+.0f}%)까지 가장 가까운 종목: "
                            f"{worst.get('name', '?')} {worst_rate:+.1f}%")
        if cum_rate is not None:
            tail.append(f"누적 수익률 {cum_rate:+.2f}%")
        if tail:
            lines.append("")
            lines.extend(tail)

        return "\n".join(lines)

    async def _six_hour_report(self):
        while self.running:
            now = datetime.now(KST)
            next_hour = ((now.hour // 6) + 1) * 6
            if next_hour >= 24:
                next_run = now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
            else:
                next_run = now.replace(hour=next_hour, minute=0, second=0, microsecond=0)
            await asyncio.sleep((next_run - now).total_seconds())

            try:
                # [AT] feat/six-hour-report-readable (PM 승인): sleep 전 now(루프 시작 시각)를
                # 제목에 그대로 쓰면 실제 전송 시각과 어긋난다(예: 전송 18:00인데 제목 17:43).
                # sleep이 끝난 뒤 다시 구한 시각으로 window_start/window_end를 한 번만 계산해
                # DB 조회와 제목 양쪽에 동일한 값을 쓴다.
                window_end = datetime.now(KST)
                window_start = window_end - timedelta(hours=6)

                # [AT] feat/telegram-routing: 채널 메시지에서는 예수금·손익 금액 같은 계좌
                # 잔고 규모를 드러내는 금액을 빼고 수량·%만 쓴다(포맷은 CHANNEL_SLIM과 무관하게
                # 유지). [AT] feat/channel-slim: 목적지는 CHANNEL_SLIM=True면 개인방(send_stock),
                # False면 기존처럼 채널(send_report)로 되돌아간다.
                from common.telegram import CHANNEL_SLIM, send_report, send_stock
                async with db.pool.acquire() as conn:
                    trades = await conn.fetch("""
                        SELECT t.side, COALESCE(s.name, t.symbol) AS name,
                               t.price, t.quantity, t.pnl, t.created_at
                        FROM trade_history t
                        LEFT JOIN stocks s ON s.symbol = t.symbol
                        WHERE t.bot='stock_trader'
                        AND t.created_at >= $1 AND t.created_at < $2
                        ORDER BY t.created_at ASC
                    """, window_start, window_end)

                # [AT] feat/six-hour-report-readable (PM 승인): 거래가 없고 이 구간에 평일
                # 장시간이 전혀 포함되지 않으면(00:00·06:00 전송분, 주말) 전송을 건너뛴다.
                if (self.SIX_HOUR_REPORT_SKIP_IDLE and not trades
                        and self._six_hour_window_has_no_market_overlap(window_start, window_end)):
                    logger.info("📭 6시간 리포트 건너뜀(거래 없음 + 장시간 미포함 구간)")
                    continue

                trade_dicts = [
                    {"side": t["side"], "name": t["name"], "price": t["price"],
                     "quantity": t["quantity"], "pnl": t["pnl"],
                     "created_at": t["created_at"].astimezone(KST)}
                    for t in trades
                ]
                pos_list = [
                    {"name": pos.get("name", sym), "pnl_rate": float(pos.get("pnl_rate", 0))}
                    for sym, pos in self.positions.items()
                ]

                acct = await self.trader.get_balance()
                total_eval = acct.get('total', 0)
                cum_rate = None
                if total_eval > 0 and not acct.get('stale'):
                    _, cum_rate = compute_total_pnl(total_eval)

                active = self.get_all_active_strategies()
                stop_loss = -self.DEFAULT_STOP_LOSS_PCT
                if active:
                    _, first_params = active[0]
                    stop_loss = -_resolve_stop_loss_pct(first_params.get("stop_loss"), "6시간 리포트")

                report = self._format_six_hour_report(
                    window_start, window_end, trade_dicts, pos_list, cum_rate, stop_loss)
                # 길이 제한(4096자) 초과 시 체결 건수를 줄여 다시 생성
                max_trades = 10
                while len(report) > 4096 and max_trades > 0:
                    max_trades -= 1
                    report = self._format_six_hour_report(
                        window_start, window_end, trade_dicts, pos_list, cum_rate, stop_loss,
                        max_trades=max_trades)

                if CHANNEL_SLIM:
                    await send_stock(report)
                    logger.info("📨 6시간 주식 리포트 전송(개인방)")
                else:
                    await send_report(report)
                    logger.info("📨 6시간 주식 리포트 전송(채널)")
            except Exception as e:
                logger.error(f"주식 리포트 실패: {e}")

    @staticmethod
    def _next_balance_snapshot_window_start(now: datetime) -> datetime:
        """다음 날의 기록 창(15:35) 시작 시각. 주말/휴장일 여부는 루프가 다시 돌 때 재확인한다."""
        tomorrow = now + timedelta(days=1)
        return tomorrow.replace(
            hour=BALANCE_SNAPSHOT_WINDOW_START.hour, minute=BALANCE_SNAPSHOT_WINDOW_START.minute,
            second=0, microsecond=0,
        )

    async def _try_record_balance_snapshot(self) -> tuple:
        """오늘 치 일별 총자산 기록을 1회 시도한다. 반환: (기록 성공 여부, 실패 시 사유).
        get_balance()가 stale이거나 total=0(조회 실패)이면 기록하지 않고 (False, 사유)를
        반환해 다음 시도로 넘긴다(기존 규칙 유지). get_balance()의 total은 180초 이내
        신선한 캐시가 없으면 이 호출 안에서 직접 재조회된다([AT] fix/balance-total-source)."""
        acct = await self.trader.get_balance()
        total = acct.get("total", 0) or 0
        cash = acct.get("cash", 0) or 0
        if acct.get("stale") or total <= 0:
            reason = acct.get("error") or ("total=0" if total <= 0 else "stale")
            return False, reason
        # eval_krw = KIS 주식평가금액(inquire-balance scts_evlu_amt). 예전에는 total - cash(주문가능
        # 현금 기준)라 보유 0개인데도 예수금-주문가능현금 차액(약 4.6만원)이 찍혔다([AT]
        # fix/balance-fields). 과거 행은 수정하지 않는다. 컬럼 구조 변경 없음.
        eval_krw = acct.get("stock_eval")
        if eval_krw is None:
            return False, "stock_eval 미확인"
        await db.insert_balance_snapshot("stock_trader", total, cash, eval_krw)
        return True, ""

    async def _warn_balance_snapshot_failed(self, day, reason: str):
        """창(15:35~16:30) 안에서 총자산 조회/기록이 끝까지 실패한 날 텔레그램 경고를 일 1회 보낸다."""
        if getattr(self, "_balance_snapshot_warned_for", None) == day:
            return
        self._balance_snapshot_warned_for = day
        try:
            from common.telegram import send_stock
            await send_stock(
                f"⚠️ {day:%Y-%m-%d} 일별 총자산 기록 실패 — 15:35~16:30 창 안에서 끝까지 조회하지 못했습니다 "
                f"(사유: {reason or '사유 미상'}). 해당 일자 스냅샷은 추정값으로 채우지 않고 비워 둡니다."
            )
        except Exception as e:
            logger.warning(f"일별 총자산 실패 경고 전송 실패(무시): {e}")

    async def _daily_balance_snapshot(self):
        """거래일(common.market_calendar.is_trading_day) 15:35~16:30 KST 사이, 매매 사이클(_run_cycle)과
        독립적으로 일별 총자산을 1회 기록한다. 기록 조건은 '오늘이 거래일이고 KIS 총자산 조회 성공'
        뿐이다(1분봉 존재 여부와 무관 — 분봉 수집이 멈춰도 기록한다). 주말·휴장일은 기록하지 않는다.
        조회 실패 시 창 안에서 1분 간격으로 재시도하고, 창이 끝날 때까지 실패하면 텔레그램 경고를
        일 1회 보낸다(추정값 기록 없음). 재시작 등으로 창에 늦게 들어온 날은 시도 자체가 없으므로
        경고하지 않는다."""
        while self.running:
            try:
                now = datetime.now(KST)

                if not is_trading_day(now.date()):
                    await asyncio.sleep((self._next_balance_snapshot_window_start(now) - now).total_seconds())
                    continue

                window_start = now.replace(
                    hour=BALANCE_SNAPSHOT_WINDOW_START.hour, minute=BALANCE_SNAPSHOT_WINDOW_START.minute,
                    second=0, microsecond=0,
                )
                window_end = now.replace(
                    hour=BALANCE_SNAPSHOT_WINDOW_END.hour, minute=BALANCE_SNAPSHOT_WINDOW_END.minute,
                    second=0, microsecond=0,
                )

                if now < window_start:
                    await asyncio.sleep((window_start - now).total_seconds())
                    continue
                if now > window_end:
                    if getattr(self, "_balance_snapshot_handled_for", None) != now.date():
                        self._balance_snapshot_handled_for = now.date()
                        # 창 안에서 시도했으나 실패한 날만 경고한다(기록 성공 시 failed_for가 None).
                        if getattr(self, "_balance_snapshot_failed_for", None) == now.date():
                            await self._warn_balance_snapshot_failed(
                                now.date(), getattr(self, "_balance_snapshot_last_fail_reason", ""))
                    await asyncio.sleep((self._next_balance_snapshot_window_start(now) - now).total_seconds())
                    continue

                try:
                    recorded, fail_reason = await self._try_record_balance_snapshot()
                except Exception as e:
                    logger.warning(f"일별 총자산 기록 시도 실패(무시): {e}")
                    recorded, fail_reason = False, str(e)

                if recorded:
                    self._balance_snapshot_handled_for = now.date()
                    self._balance_snapshot_failed_for = None
                    await asyncio.sleep((self._next_balance_snapshot_window_start(now) - now).total_seconds())
                else:
                    self._balance_snapshot_failed_for = now.date()
                    self._balance_snapshot_last_fail_reason = fail_reason
                    # 원인을 알 수 있도록 5분마다 한 번만 WARNING을 남긴다(스팸 방지)
                    last_warn_ts = getattr(self, "_balance_snapshot_last_warn_ts", 0.0)
                    now_ts = _time.time()
                    if now_ts - last_warn_ts >= 300:
                        logger.warning(f"일별 총자산 조회 실패({fail_reason or '사유 미상'}) — 재시도 중")
                        self._balance_snapshot_last_warn_ts = now_ts
                    await asyncio.sleep(BALANCE_SNAPSHOT_RETRY_SEC)
            except Exception as e:
                logger.warning(f"일별 총자산 기록 코루틴 예외(무시): {e}")
                await asyncio.sleep(BALANCE_SNAPSHOT_RETRY_SEC)

    async def _notify_error(self, error: str):
        try:
            from common.telegram import notify_error
            await notify_error("stock_trader", error)
        except:
            pass

    async def stop(self):
        logger.info("🛑 stock-trader 종료 중...")
        self.running = False
        await self.trader.stop()
        await db.disconnect()
        await cache.disconnect()
        logger.info("✅ 종료 완료")


async def main():
    trader = StockTrader()
    loop = asyncio.get_event_loop()

    def shutdown():
        loop.create_task(trader.stop())

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, shutdown)

    await trader.start()


if __name__ == "__main__":
    asyncio.run(main())
# redeploy 1787544092
# weekend-fix 1787963538
