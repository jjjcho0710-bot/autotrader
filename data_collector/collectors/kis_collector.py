import asyncio
import logging
import re
import time as _time
import math
from datetime import datetime, time, timedelta, timezone

import aiohttp

from common.config import config
from common.database import db, cache
from common.market_calendar import is_trading_day

logger = logging.getLogger(__name__)

# [AT] fix/collector-observability
REQUEST_TIMEOUT_SEC = 10          # get_price 단건 HTTP 타임아웃(aiohttp 기본 약 300초에 의존하지 않는다)
RATE_LIMIT_RETRIES = 2            # EGW00201(초당 거래건수 초과) 백오프 재시도 횟수
RATE_LIMIT_BACKOFF_SEC = 1.5      # 재시도 n회차 대기 = BACKOFF * n
TOKEN_EXPIRED_CODES = ("EGW00121", "EGW00123")
TOKEN_REISSUE_COOLDOWN_SEC = 60   # KIS 토큰 발급은 분당 1회 제한 — 종목마다 재발급하지 않도록 쿨다운

# [AT] fix/minute-candle-collector — 진짜 1분봉 수집 설계 상수
KST = timezone(timedelta(hours=9))
MINUTE_SESSION_START = time(9, 0)      # 저장하는 분봉 라벨 범위(KST, 양끝 포함). 장외·시간외 캔들은 저장하지 않는다
MINUTE_SESSION_END = time(15, 30)
MINUTE_FETCH_START = time(9, 1)        # 09:00 봉은 09:01에 확정 — 그 전에는 분봉 조회를 하지 않는다
MINUTE_FETCH_END = time(15, 35)        # data_collector 수집 창 끝과 같다
MINUTE_FINAL_SWEEP_AT = time(15, 31)   # 15:30 봉 확정 시각 — 이후 아직 이 봉을 못 받은 종목을 우선 조회
MINUTE_REFETCH_SEC = 600               # 종목당 분봉 재조회 간격(1회 30개 ≈ 30분 분량이라 연속 2회 실패까지 메워진다)
MINUTE_RETRY_SEC = 120                 # 조회 실패한 종목의 재시도 간격
MINUTE_DUE_TOLERANCE_SEC = 30          # 사이클 주기 지터 흡수(60초 사이클이 599초로 판정돼 한 사이클 밀리는 것 방지)
MINUTE_MIN_CAP_PER_CYCLE = 6
MINUTE_PAGE_SIZE = 30                  # inquire-time-itemchartprice 1회 최대 캔들 수
MINUTE_MAX_PAGES = 3                   # 누락 구간 재보충 시 종목당 한 번에 최대 3페이지(약 90분)
MINUTE_EXTRA_PAGE_DEADLINE_RATIO = 0.85  # 사이클 시작 후 이 비율을 넘으면 추가 페이지(재보충)는 다음 사이클로 미룬다
PRICE_CALL_COST_SEC = 0.65             # get_price 1건(≈0.15초) + 종목당 sleep 0.5. 종전 insert 뒤 sleep 0.3은 DB 저장이 빠져 제거(44종목 약 40초 실측 → 종목당 0.9초에서 0.3 제외)
MINUTE_CALL_COST_SEC = 0.8             # 분봉 1건(응답 30캔들, 현재가보다 느릴 수 있어 0.3 가정) + sleep 0.5
MINUTE_CALL_SLEEP_SEC = 0.5            # 분봉 호출 사이 대기(종목당 sleep 0.5와 동일)
_MASK = "********"
_BEARER_RE = re.compile(r"(?i)bearer\s+[A-Za-z0-9._\-]+")
_JWT_RE = re.compile(r"eyJ[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+")


def mask_secrets(text) -> str:
    """로그에 남길 문자열에서 토큰·앱키·시크릿·계좌번호를 가린다."""
    out = str(text)
    candidates = []
    try:
        acct = config.kis_account_no or ""
        candidates += [KISCollector._shared_token, config.kis_app_key, config.kis_app_secret,
                       acct, acct.split("-")[0], acct[:8]]
    except Exception:
        pass
    for secret in candidates:
        if secret and len(secret) >= 6:
            out = out.replace(secret, _MASK)
    out = _BEARER_RE.sub("Bearer " + _MASK, out)
    out = _JWT_RE.sub(_MASK, out)
    return out


def plan_minute_budget(n_symbols: int, interval_sec: float, refetch_sec: float = MINUTE_REFETCH_SEC) -> dict:
    """분봉 호출량 계산(순수 함수). 현재가 패스(종목당 PRICE_CALL_COST_SEC)를 먼저 소화한 뒤
    남는 시간 안에서 사이클당 분봉 호출 수 상한을 정한다.
      target   = 종목 전체를 refetch_sec마다 한 번씩 돌 때 사이클당 필요한 호출 수(정상 상태)
      headroom = 사이클 주기의 90% 안에서 현재가 패스 후 더 쓸 수 있는 호출 수
      cap      = 평소 사이클 상한(장 시작·재시작 직후 따라잡기용으로 target의 2배까지 허용)
      final_cap= 15:31 마감 스윕 사이클 상한(headroom까지 허용)
      fits     = 예상 사이클 시간(현재가 패스 + cap×분봉 호출)이 주기 이내인지"""
    n = max(0, int(n_symbols))
    interval = max(1.0, float(interval_sec))
    price_pass = n * PRICE_CALL_COST_SEC
    target = math.ceil(n * interval / refetch_sec) if n else 0
    headroom = math.floor((interval * 0.9 - price_pass) / MINUTE_CALL_COST_SEC)
    cap = min(n, max(MINUTE_MIN_CAP_PER_CYCLE, min(headroom, target * 2))) if n else 0
    final_cap = min(n, max(cap, headroom)) if n else 0
    cycle_est = price_pass + cap * MINUTE_CALL_COST_SEC
    return {
        "symbols": n, "interval_sec": interval, "price_pass_sec": round(price_pass, 1),
        "target_calls_per_cycle": target, "headroom_calls": headroom, "cap": cap,
        "final_cap": final_cap, "cycle_est_sec": round(cycle_est, 1), "fits": cycle_est <= interval,
    }


def _to_int(value) -> int:
    """KIS 숫자 문자열 → int. 비었거나 숫자가 아니면 ValueError(방어적 파싱)."""
    if value is None or isinstance(value, bool):
        raise ValueError("empty")
    text = str(value).strip()
    if not text:
        raise ValueError("empty")
    return int(float(text))


def _new_stats() -> dict:
    return {"invalid": 0, "unconfirmed": 0, "outside": 0, "parse_error": 0}


def parse_minute_candles(rows, now_kst: datetime):
    """KIS inquire-time-itemchartprice output2 → 저장 가능한 확정 분봉 목록(오름차순).
    - ts = stck_bsop_date + stck_cntg_hour 를 KST로 해석한 tz-aware(+09:00) datetime(분 단위).
    - 장외(09:00~15:30 KST 밖), 아직 확정 전(ts+60초 > 지금), 시가/고가/저가/종가 ≤ 0, high<low 등
      OHLC 모순 캔들은 버리고 건수를 stats로 돌려준다.
    반환: (candles, stats, raw_min_ts) — raw_min_ts는 유효성과 무관한 응답 내 가장 오래된 ts(페이징용)."""
    stats = _new_stats()
    out = {}
    raw_min = None
    for row in rows or []:
        try:
            date = str(row.get("stck_bsop_date", "")).strip()
            hour = str(row.get("stck_cntg_hour", "")).strip()
            ts = datetime.strptime(date + hour, "%Y%m%d%H%M%S").replace(tzinfo=KST, second=0)
        except (ValueError, TypeError, AttributeError):
            stats["parse_error"] += 1
            continue
        if raw_min is None or ts < raw_min:
            raw_min = ts
        if not (MINUTE_SESSION_START <= ts.time() <= MINUTE_SESSION_END):
            stats["outside"] += 1
            continue
        if ts + timedelta(seconds=60) > now_kst:
            stats["unconfirmed"] += 1       # 진행 중인 분 — 확정 전이라 저장하지 않는다(다음 사이클에 덮어씀)
            continue
        try:
            o, h, l, c = (_to_int(row.get(k)) for k in ("stck_oprc", "stck_hgpr", "stck_lwpr", "stck_prpr"))
            v = _to_int(row.get("cntg_vol"))
        except (ValueError, TypeError, OverflowError):
            stats["parse_error"] += 1
            continue
        if min(o, h, l, c) <= 0 or v < 0 or h < l or h < max(o, c) or l > min(o, c):
            stats["invalid"] += 1
            continue
        out[ts] = {"ts": ts, "open": o, "high": h, "low": l, "close": c, "volume": v}
    return [out[k] for k in sorted(out)], stats, raw_min


class KISCollector:
    """한국투자증권 KIS API — 주식 시세 수집"""

    BASE_URL = config.kis_base_url
    _shared_token: str = ""
    _token_expires: datetime = datetime.min
    _last_reissue_at: float = -1e9      # monotonic
    _last_reissue_ok: bool = False

    def __init__(self):
        self.session: aiohttp.ClientSession = None
        self._minute_state = {}            # symbol → {day, newest, next_due, final_done} (프로세스 메모리)
        self._plan_warned = False
        self.last_minute_stats = None

    async def start(self):
        self.session = aiohttp.ClientSession()
        await self._get_token()
        logger.info("✅ KIS Collector 시작")

    async def stop(self):
        if self.session:
            await self.session.close()

    @property
    def access_token(self):
        return KISCollector._shared_token

    # ── 인증 ───────────────────────────────────────────
    async def _get_token(self, force_new: bool = False) -> bool:
        """토큰 확보. 반환: 사용 가능한 토큰이 있으면 True.
        force_new=True면 Redis 키와 메모리 토큰을 버리고 새로 발급한다(만료 오류 복구용)."""
        # 모의/실전 계좌 토큰은 서로 호환되지 않으므로 키를 분리 — 분리하지 않으면
        # 이 프로세스가 다른 모드로 발급받은 토큰을 실주문 프로세스와 같은 키로 공유하게 되어
        # "모의투자 주문이 불가한 계좌입니다" 류의 주문 거부를 유발할 수 있다.
        redis_key = "kis:paper_token" if config.KIS_IS_PAPER else "kis:access_token"
        now = datetime.now()
        if force_new:
            KISCollector._shared_token = ""
            KISCollector._token_expires = datetime.min
            try:
                await cache.client.delete(redis_key)
            except Exception as e:
                logger.warning(f"Redis 토큰 삭제 실패: {mask_secrets(e)}")
        else:
            # Redis에서 토큰 확인 (재시작해도 재사용)
            try:
                cached = await cache.client.get(redis_key)
                if cached:
                    # bytes → str 변환
                    if isinstance(cached, bytes):
                        cached = cached.decode('utf-8')
                    KISCollector._shared_token = cached
                    logger.info("✅ KIS 토큰 Redis에서 복원")
                    return True
            except Exception as e:
                logger.warning(f"Redis 토큰 조회 실패: {mask_secrets(e)}")

            # 클래스 변수 확인
            if KISCollector._shared_token and KISCollector._token_expires > now:
                logger.info(f"✅ KIS 토큰 재사용 (만료까지 {int((KISCollector._token_expires - now).total_seconds() / 60)}분)")
                return True

        # 새 토큰 발급
        try:
            url = f"{self.BASE_URL}/oauth2/tokenP"
            payload = {
                "grant_type": "client_credentials",
                "appkey": config.kis_app_key,
                "appsecret": config.kis_app_secret,
            }
            async with self.session.post(url, json=payload) as resp:
                data = await resp.json()
                token = data.get("access_token", "")
                if token:
                    KISCollector._shared_token = token
                    KISCollector._token_expires = now + timedelta(hours=23)
                    try:
                        await cache.client.setex(redis_key, 23 * 3600, token)
                    except Exception as e:
                        logger.warning(f"Redis 토큰 저장 실패: {mask_secrets(e)}")
                    logger.info("✅ KIS 토큰 발급 완료 (23시간 유효)")
                    return True
                logger.error(f"❌ KIS 토큰 발급 실패: {mask_secrets(data)}")
        except Exception as e:
            logger.error(f"❌ KIS 토큰 발급 오류: {mask_secrets(e)}")
        return False

    async def _refresh_token(self) -> bool:
        """만료 오류 시 재발급. 쿨다운 안에서는 직전 재발급 결과를 그대로 돌려준다
        (여러 종목이 연달아 만료 오류를 만나도 토큰 발급 API를 두드리지 않기 위함)."""
        now = _time.monotonic()
        if now - KISCollector._last_reissue_at < TOKEN_REISSUE_COOLDOWN_SEC:
            return KISCollector._last_reissue_ok and bool(KISCollector._shared_token)
        KISCollector._last_reissue_at = now
        ok = await self._get_token(force_new=True)
        KISCollector._last_reissue_ok = bool(ok)
        return bool(ok)

    def _headers(self, tr_id: str) -> dict:
        return {
            "Content-Type": "application/json",
            "authorization": f"Bearer {KISCollector._shared_token}",
            "appkey": config.kis_app_key,
            "appsecret": config.kis_app_secret,
            "tr_id": tr_id,
            "custtype": "P",
        }


    # ── 현재가 조회 ─────────────────────────────────────
    async def get_price(self, symbol: str) -> dict:
        """주식 현재가 조회. 실패하면 {} (오류 응답의 rt_cd/msg_cd/msg1은 마스킹 후 로그에 남긴다)."""
        url = f"{self.BASE_URL}/uapi/domestic-stock/v1/quotations/inquire-price"
        params = {
            "FID_COND_MRKT_DIV_CODE": "J",
            "FID_INPUT_ISCD": symbol,
        }
        rate_retry = 0
        reissued = False
        while True:
            try:
                async with self.session.get(
                    url,
                    headers=self._headers("FHKST01010100"),
                    params=params,
                    timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT_SEC),
                ) as resp:
                    data = await resp.json()
                    http_status = getattr(resp, "status", None)
            except Exception as e:
                logger.error(f"KIS 현재가 조회 실패 [{symbol}]: {mask_secrets(e) or type(e).__name__}")
                return {}

            if not isinstance(data, dict):
                data = {}
            rt_cd = data.get("rt_cd")
            output = data.get("output")
            if rt_cd in (None, "0") and isinstance(output, dict) and output:
                break  # 정상 응답

            msg_cd = data.get("msg_cd", "")
            msg1 = data.get("msg1", "")
            logger.warning(
                f"⚠️ KIS 현재가 오류 [{symbol}] http={http_status} rt_cd={rt_cd} "
                f"msg_cd={msg_cd} msg1={mask_secrets(msg1)}"
            )

            if (msg_cd == "EGW00201" or "초당" in str(msg1)) and rate_retry < RATE_LIMIT_RETRIES:
                rate_retry += 1
                await asyncio.sleep(RATE_LIMIT_BACKOFF_SEC * rate_retry)
                continue

            if msg_cd in TOKEN_EXPIRED_CODES and not reissued:
                reissued = True
                logger.warning(f"⚠️ KIS 토큰 만료 감지(msg_cd={msg_cd}) → Redis 키 삭제 후 재발급·1회 재시도 [{symbol}]")
                if await self._refresh_token():
                    continue
            return {}

        try:
            return {
                "symbol": symbol,
                "price": int(output.get("stck_prpr", 0)),       # 현재가
                "open":  int(output.get("stck_oprc", 0)),       # 시가
                "high":  int(output.get("stck_hgpr", 0)),       # 고가
                "low":   int(output.get("stck_lwpr", 0)),       # 저가
                "volume":int(output.get("acml_vol", 0)),        # 누적거래량
                "change_rate": float(output.get("prdy_ctrt", 0)),  # 전일대비율
                "ts": datetime.now().isoformat(),
            }
        except (ValueError, TypeError) as e:
            logger.error(f"KIS 현재가 파싱 실패 [{symbol}]: {mask_secrets(e)}")
            return {}

    # ── 1분봉 OHLCV 조회 ──────────────────────────────
    async def get_minute_ohlcv(self, symbol: str, hour_cursor: str = None):
        """당일 1분봉 조회(최대 30개, 최신→과거). hour_cursor: KST HHMMSS(기본: 지금). 
        반환: output2 행(dict) 리스트(빈 응답은 []), 조회 실패는 None.
        get_price와 같은 수준으로 타임아웃·EGW00201 백오프·토큰 만료 재발급(1회)을 처리한다."""
        url = f"{self.BASE_URL}/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice"
        params = {
            "FID_ETC_CLS_CODE": "",
            "FID_COND_MRKT_DIV_CODE": "J",
            "FID_INPUT_ISCD": symbol,
            "FID_INPUT_HOUR_1": hour_cursor or self._now_kst().strftime("%H%M%S"),   # 서버 로컬(UTC)이 아니라 KST
            "FID_PW_DATA_INCU_YN": "Y",
        }
        rate_retry = 0
        reissued = False
        while True:
            try:
                async with self.session.get(
                    url,
                    headers=self._headers("FHKST03010200"),
                    params=params,
                    timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT_SEC),
                ) as resp:
                    data = await resp.json()
                    http_status = getattr(resp, "status", None)
            except Exception as e:
                logger.error(f"KIS 1분봉 조회 실패 [{symbol}]: {mask_secrets(e) or type(e).__name__}")
                return None

            if not isinstance(data, dict):
                data = {}
            rt_cd = data.get("rt_cd")
            rows = data.get("output2")
            if rt_cd in (None, "0") and isinstance(rows, list):
                return [r for r in rows if isinstance(r, dict)]

            msg_cd = data.get("msg_cd", "")
            msg1 = data.get("msg1", "")
            logger.warning(
                f"⚠️ KIS 1분봉 오류 [{symbol}] http={http_status} rt_cd={rt_cd} "
                f"msg_cd={msg_cd} msg1={mask_secrets(msg1)}"
            )
            if (msg_cd == "EGW00201" or "초당" in str(msg1)) and rate_retry < RATE_LIMIT_RETRIES:
                rate_retry += 1
                await asyncio.sleep(RATE_LIMIT_BACKOFF_SEC * rate_retry)
                continue
            if msg_cd in TOKEN_EXPIRED_CODES and not reissued:
                reissued = True
                logger.warning(f"⚠️ KIS 토큰 만료 감지(msg_cd={msg_cd}) → 재발급·1회 재시도 [분봉 {symbol}]")
                if await self._refresh_token():
                    continue
            return None

    # ── 분봉 수집 상태·스케줄 ───────────────────────────
    @staticmethod
    def _now_kst() -> datetime:
        return datetime.now(KST)

    def _minute_state_for(self, symbol: str, day) -> dict:
        st = self._minute_state.get(symbol)
        if st is None or st["day"] != day:
            st = {"day": day, "newest": None, "next_due": -1e18, "final_done": False}
            self._minute_state[symbol] = st
        return st

    @staticmethod
    def _minute_fetch_window(now_kst: datetime) -> bool:
        """분봉 조회 허용 구간: 거래일 09:01~15:35 KST(09:00 봉은 09:01에 확정)."""
        return is_trading_day(now_kst.date()) and MINUTE_FETCH_START <= now_kst.time() <= MINUTE_FETCH_END

    async def _fetch_and_store_minutes(self, symbol: str, now_kst: datetime, deadline: float) -> dict:
        """한 종목의 확정 분봉을 조회해 stock_ohlcv에 upsert한다.
        폴백 없음: 조회 실패·빈 응답이면 아무것도 저장하지 않는다(현재가 스냅샷을 분봉으로 끼우지 않는다).
        첫 페이지가 직전 저장분(newest)과 겹치지 않으면(누락 구간) 최대 MINUTE_MAX_PAGES 페이지까지 과거로 이어서 받는다."""
        st = self._minute_state_for(symbol, now_kst.date())
        res = {"status": "ok", "saved": 0, "pages": 0, "gap": False, **_new_stats()}
        cursor = min(now_kst.time(), MINUTE_SESSION_END).strftime("%H%M%S")
        collected = {}
        while True:
            rows = await self.get_minute_ohlcv(symbol, cursor)
            res["pages"] += 1
            await asyncio.sleep(MINUTE_CALL_SLEEP_SEC)
            if rows is None:
                if res["pages"] == 1:
                    res["status"] = "fail"
                else:
                    res["gap"] = True
                break
            if not rows:
                if res["pages"] == 1:
                    res["status"] = "empty"
                break
            candles, stats, raw_min = parse_minute_candles(rows, now_kst)
            for k, v in stats.items():
                res[k] += v
            for cd in candles:
                collected[cd["ts"]] = cd
            if raw_min is None or len(rows) < MINUTE_PAGE_SIZE:
                break                                   # 응답을 해석할 수 없거나 당일 처음까지 다 받았다
            if st["newest"] is not None and raw_min <= st["newest"]:
                break                                   # 이미 저장한 구간과 겹친다 → 누락 없음
            if raw_min.time() <= MINUTE_SESSION_START:
                break
            if res["pages"] >= MINUTE_MAX_PAGES or _time.monotonic() > deadline:
                res["gap"] = True                       # 더 거슬러 올라가야 하지만 이번 사이클 한도 도달
                break
            cursor = (raw_min - timedelta(minutes=1)).strftime("%H%M%S")

        if collected:
            batch = [(symbol, cd["ts"], cd["open"], cd["high"], cd["low"], cd["close"], cd["volume"])
                     for cd in (collected[k] for k in sorted(collected))]
            try:
                await db.insert_stock_ohlcv_batch(batch)
            except Exception as e:
                logger.error(f"분봉 DB 저장 실패 [{symbol}] {len(batch)}건: {mask_secrets(e)}")
                res["status"] = "fail"
                res["gap"] = False
                return res
            res["saved"] = len(batch)
            if res["gap"]:
                # 연속 구간의 과거 쪽 끝이 비어 있다 — newest를 그 직전으로 두어 다음 조회가 겹칠 때까지 거슬러 올라가며 메운다
                st["newest"] = min(collected) - timedelta(minutes=1)
            else:
                newest = max(collected)
                st["newest"] = newest if st["newest"] is None else max(st["newest"], newest)
        return res

    async def _collect_minutes(self, symbols: list, now_kst: datetime, cycle_t0: float) -> dict:
        """이번 사이클에 조회할 종목(재조회 시각이 된 것 중 오래된 순, 사이클 상한 이내)의 분봉을 받아 저장한다."""
        agg = {"attempted": 0, "failed": 0, "empty": 0, "saved_rows": 0, "saved_symbols": 0, "gap": 0,
               "due": 0, "pages": 0, **_new_stats()}
        if not symbols or not self._minute_fetch_window(now_kst):
            return agg
        interval = float(config.COLLECT_INTERVAL_SEC)
        plan = plan_minute_budget(len(symbols), interval)
        if not plan["fits"] and not self._plan_warned:
            self._plan_warned = True
            logger.warning(f"⚠️ 분봉 호출량 계획: 예상 사이클 {plan['cycle_est_sec']}초 > 주기 {interval:.0f}초 "
                           f"(종목 {plan['symbols']}개) — 종목 수 축소 또는 COLLECT_INTERVAL_SEC 상향 필요")
        sweep = now_kst.time() >= MINUTE_FINAL_SWEEP_AT
        mono = _time.monotonic()
        due = []
        for sym in symbols:
            st = self._minute_state_for(sym, now_kst.date())
            if sweep:
                if not st["final_done"]:
                    due.append((st["next_due"], sym))
            elif st["next_due"] <= mono + MINUTE_DUE_TOLERANCE_SEC:
                due.append((st["next_due"], sym))
        due.sort(key=lambda x: x[0])
        agg["due"] = len(due)
        cap = plan["final_cap"] if sweep else plan["cap"]
        deadline = cycle_t0 + interval * MINUTE_EXTRA_PAGE_DEADLINE_RATIO
        for _, sym in due[:cap]:
            agg["attempted"] += 1
            try:
                res = await self._fetch_and_store_minutes(sym, now_kst, deadline)
            except Exception as e:
                logger.error(f"분봉 수집 예외 [{sym}]: {mask_secrets(e)}")
                res = {"status": "fail", "saved": 0, "pages": 0, "gap": False, **_new_stats()}
            st = self._minute_state_for(sym, now_kst.date())
            agg["pages"] += res["pages"]
            for k in ("invalid", "unconfirmed", "outside", "parse_error"):
                agg[k] += res[k]
            if res["status"] == "fail":
                agg["failed"] += 1
                st["next_due"] = _time.monotonic() + MINUTE_RETRY_SEC
                continue
            if res["status"] == "empty":
                agg["empty"] += 1
            if res["gap"]:
                agg["gap"] += 1
            if res["saved"]:
                agg["saved_rows"] += res["saved"]
                agg["saved_symbols"] += 1
            st["next_due"] = _time.monotonic() + MINUTE_REFETCH_SEC
            if sweep:
                st["final_done"] = True
        return agg

    # ── 전체 수집 루프 ──────────────────────────────────
    async def collect_all(self) -> int:
        """설정된 전체 종목: ① 현재가 조회 → Redis 캐시(매 사이클) ② 분봉 조회 → DB upsert(종목별 10분 순환).
        반환: 이번 사이클에 분봉이 DB에 저장된 종목 수(insert 중단 경보의 기준)."""
        cycle_t0 = _time.monotonic()
        try:
            symbols = await db.get_watchlist_symbols()
            if not symbols:
                symbols = config.STOCK_SYMBOLS
        except Exception:
            symbols = config.STOCK_SYMBOLS
        logger.info(f"📊 주식 수집 시작 — {len(symbols)}종목")

        priced = 0
        price_failed = 0
        for symbol in symbols:
            try:
                if await self._collect_one(symbol):
                    priced += 1
                else:
                    price_failed += 1
            except Exception as e:
                price_failed += 1
                logger.error(f"수집 실패 [{symbol}]: {mask_secrets(e)}")
            await asyncio.sleep(0.5)  # 레이트 리밋 방지 (실전 API: 초당 20건)

        try:
            m = await self._collect_minutes(list(symbols), self._now_kst(), cycle_t0)
        except Exception as e:
            logger.error(f"분봉 수집 사이클 예외: {mask_secrets(e)}")
            m = {"attempted": 0, "failed": 0, "empty": 0, "saved_rows": 0, "saved_symbols": 0, "gap": 0,
                 "due": 0, "pages": 0, **_new_stats()}
        self.last_minute_stats = {**m, "priced": priced, "price_failed": price_failed}

        detail = (f"분봉 조회 {m['attempted']}종목/{m['pages']}회(대상 {m['due']}) · 저장 {m['saved_rows']}캔들/{m['saved_symbols']}종목 · "
                  f"조회실패 {m['failed']} · 빈응답 {m['empty']} · 비정상 제외 {m['invalid']} · 파싱실패 {m['parse_error']} · "
                  f"미확정 제외 {m['unconfirmed']} · 장외 제외 {m['outside']} · 미보충 구간 {m['gap']}")
        if m["attempted"] and m["saved_symbols"] == 0:
            logger.error(f"❌ 주식 수집 사이클 insert 0건 — 현재가 {priced}/{len(symbols)} 갱신, {detail}")
        else:
            logger.info(f"✅ 주식 수집 완료 — 현재가 {priced}/{len(symbols)} 갱신(실패·스킵 {price_failed}), "
                        f"insert {m['saved_symbols']}종목, {detail}")
        return m["saved_symbols"]

    async def _collect_one(self, symbol: str) -> bool:
        """단일 종목 현재가 조회 → Redis 실시간 캐시 갱신. DB에는 쓰지 않는다
        (예전에는 현재가의 당일 누적 시·고·저가를 1분봉으로 저장해 오염시켰다 — 분봉은 _collect_minutes가 담당).
        반환: 시세를 얻었으면 True, 조회 실패·0원이면 False."""
        price_data = await self.get_price(symbol)
        if not price_data:
            return False

        # price가 0이면 1번 재시도
        if price_data.get("price", 0) <= 0:
            await asyncio.sleep(0.5)
            price_data = await self.get_price(symbol)
            if not price_data or price_data.get("price", 0) <= 0:
                logger.warning(f"⚠️ [{symbol}] 시세 0 — 캐시 갱신 스킵")
                return False

        # Redis 캐시 저장 (실시간)
        try:
            await cache.set_price(f"stock:price:{symbol}", price_data, ttl=120)
        except Exception as e:
            logger.warning(f"Redis 시세 캐시 저장 실패 [{symbol}]: {mask_secrets(e)}")
        return True
