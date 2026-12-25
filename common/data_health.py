"""common/data_health.py - [AT] feat/data-health-signals

대시보드 "데이터 신뢰 신호등" — 지금 데이터를 믿어도 되는지 한눈에 보는 읽기 전용 지표 4개.
매매·알림·보호규칙과 무관한 관찰 전용이다(SELECT만, 새 테이블·컬럼 없음, 외부 호출 없음).

지표(각각 {status: ok|warn|unknown, value, detail})
  index_daily        market_index_daily 최근 30거래일 중 누락 거래일 수(코스피·코스닥 중 한쪽이라도 없으면 그 날은 누락)
  surge_data         최근 7일 stark_decisions.features_json.surge 진단 중 급등 판정용 일봉을 못 구한 비율
  fill_link          최근 7일(PR #140 배포 이후만) 체결된 AI BUY 중 features_json.fill 이 연결된 비율
  daily_ohlcv_fresh  stock_daily_ohlcv 마지막 봉 날짜가 직전 거래일과 같은지

원칙
  - 쿼리는 읽기 전용 트랜잭션 + SET LOCAL statement_timeout 으로 실행한다.
  - 지표별로 실패를 격리한다: 한 지표가 실패하면 그 지표만 unknown 이고 전체는 항상 정상 응답한다.
  - 예외 메시지는 DB URL·계정 정보가 섞일 수 있으므로 응답에 넣지 않고 예외 클래스명만 넣는다.
"""
import asyncio
import logging
import os
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from common.market_calendar import is_trading_day

logger = logging.getLogger("common.data_health")

KST = timezone(timedelta(hours=9))

OK, WARN, UNKNOWN = "ok", "warn", "unknown"

STATEMENT_TIMEOUT_MS = 5000        # 쿼리 1건 상한(SET LOCAL statement_timeout)
HARD_TIMEOUT_SEC = 8.0             # 지표 1개 상한(커넥션 대기 포함)
INDEX_TRADING_DAYS = 30            # index_daily 점검 창(거래일)
INDEX_CODES = ("0001", "1001")     # 코스피, 코스닥
INDEX_COLLECT_DONE_HHMM = (17, 0)  # 당일 지수는 이 시각(KST) 이후부터 누락으로 센다(수집창 15:41~16:30)
LOOKBACK_DAYS = 7                  # surge_data·fill_link 점검 창
SURGE_WARN_RATIO = 0.10            # 이 비율 초과면 값 강조
FILL_OK_RATIO = 0.80               # 이 비율 이상이면 ok
# 일봉은 거래일 D의 봉이 (서버 UTC 기준 16:00 수집) D+1 01:00~01:04 KST에 들어온다 — 1시간 여유를 둔 D+1 02:00 KST 이후부터 "있어야 한다"로 본다.
DAILY_READY_HOUR_KST = 2

# PR #140(feat/decision-fill-link) main 머지 시각(2026-12-25 20:11 KST). 실제 배포는 이보다 늦을 수 있으므로
# 배포 시각이 확인되면 env DATA_HEALTH_FILL_LINK_SINCE(ISO 8601)로 덮어쓴다. 이전 체결은 fill 연결이 없어 제외한다.
FILL_LINK_DEPLOYED_AT = datetime(2026, 12, 25, 20, 11, tzinfo=KST)
FILL_MATCH_BEFORE_SEC = 60         # 체결 기록 ts가 결정 시각보다 이만큼 앞서도 같은 건으로 본다
FILL_MATCH_AFTER_SEC = 300         # filled_at_kst(확정 시각) 이후 이만큼까지 허용
FILL_FALLBACK_UPPER_SEC = 3600     # filled_at_kst 를 못 읽으면 결정 후 이 시간까지만 본다
ROW_LIMIT = 5000


# ── 공통 ────────────────────────────────────────────────────────────
def _metric(status: str, value: Any, detail: str, **extra: Any) -> Dict[str, Any]:
    d = {"status": status, "value": value, "detail": detail}
    d.update(extra)
    return d


def unknown_metric(detail: str) -> Dict[str, Any]:
    return _metric(UNKNOWN, None, detail)


def _md(d: date) -> str:
    return d.strftime("%m-%d")


def _fill_link_since(now_kst: datetime) -> datetime:
    """집계 시작 시각 = max(now-7일, 배포 시각). 배포 시각은 상수, env DATA_HEALTH_FILL_LINK_SINCE 로 덮어쓴다."""
    deployed = FILL_LINK_DEPLOYED_AT
    raw = os.getenv("DATA_HEALTH_FILL_LINK_SINCE")
    if raw:
        try:
            dt = datetime.fromisoformat(raw.strip())
            deployed = dt if dt.tzinfo else dt.replace(tzinfo=KST)
        except ValueError:
            pass
    return max(now_kst - timedelta(days=LOOKBACK_DAYS), deployed)


# ── 기대 날짜 계산(순수 함수) ───────────────────────────────────────
def expected_index_days(now_kst: datetime, n: int = INDEX_TRADING_DAYS) -> List[date]:
    """지수가 저장돼 있어야 할 최근 n거래일(오래된 순). 당일은 17:00(KST) 이후에만 포함한다."""
    today = now_kst.date()
    d = today
    if not (is_trading_day(d) and (now_kst.hour, now_kst.minute) >= INDEX_COLLECT_DONE_HHMM):
        d = today - timedelta(days=1)
    days: List[date] = []
    while len(days) < n:
        if is_trading_day(d):
            days.append(d)
        d -= timedelta(days=1)
        if (today - d).days > 400:  # 안전장치
            break
    return sorted(days)


def expected_daily_date(now_kst: datetime) -> date:
    """stock_daily_ohlcv 에 이미 들어와 있어야 하는 가장 최근 거래일(직전 거래일).
    거래일 D의 봉은 D+1 02:00 KST 이후부터 있어야 하는 것으로 본다."""
    d = now_kst.date()
    for _ in range(30):
        ready_at = datetime(d.year, d.month, d.day, DAILY_READY_HOUR_KST, tzinfo=KST) + timedelta(days=1)
        if is_trading_day(d) and now_kst >= ready_at:
            return d
        d -= timedelta(days=1)
    return d


# ── 지표 계산(순수 함수) ────────────────────────────────────────────
def evaluate_index_daily(expected_days: Iterable[date], present: Dict[date, Iterable[str]]) -> Dict[str, Any]:
    """expected_days 중 코스피·코스닥 행이 모두 있지 않은 날을 누락으로 센다. 0이면 ok, 1 이상 warn."""
    days = list(expected_days)
    if not days:
        return unknown_metric("점검할 거래일 없음")
    need = set(INDEX_CODES)
    missing = [d for d in days if not need.issubset(set(present.get(d, ())))]
    if not missing:
        return _metric(OK, 0, f"최근 {len(days)}거래일 지수 누락 없음")
    shown = ", ".join(_md(d) for d in missing[-3:])
    return _metric(WARN, len(missing), f"최근 {len(days)}거래일 중 {len(missing)}일 누락 (최근 누락: {shown})")


def evaluate_surge_data(total: Optional[int], bad: Optional[int]) -> Dict[str, Any]:
    """표본 0 → unknown, 0건 → ok, 0 초과 → warn(10% 초과는 emphasis=true)."""
    total = int(total or 0)
    bad = int(bad or 0)
    if total <= 0:
        return unknown_metric(f"최근 {LOOKBACK_DAYS}일 급등 진단 표본 없음")
    ratio = bad / total
    pct = round(ratio * 100, 1)
    if bad == 0:
        return _metric(OK, 0.0, f"최근 {LOOKBACK_DAYS}일 급등 판정 데이터 부족 0건 (표본 {total}건)")
    if ratio <= SURGE_WARN_RATIO:
        return _metric(WARN, pct, f"급등 판정 데이터 부족 {bad}건 / 표본 {total}건 ({pct}%)", emphasis=False)
    return _metric(WARN, pct, f"급등 판정 데이터 부족 {pct}% ({bad}건 / 표본 {total}건) — 10% 초과", emphasis=True)


def _parse_dt(v: Any) -> Optional[datetime]:
    if isinstance(v, datetime):
        return v if v.tzinfo else v.replace(tzinfo=KST)
    if isinstance(v, str) and v:
        try:
            dt = datetime.fromisoformat(v)
            return dt if dt.tzinfo else dt.replace(tzinfo=KST)
        except ValueError:
            return None
    return None


def count_fill_links(trades: List[Dict[str, Any]], decisions: List[Dict[str, Any]]) -> Tuple[int, int]:
    """(연결된 BUY 수, 전체 BUY 수). trades: {symbol, ts}, decisions: {symbol, decided_at, filled_at}(fill 이 있는 결정).
    같은 종목의 fill 결정 중 [decided_at-60초, filled_at+300초] 안에 trade.ts 가 들어오면 연결된 것으로 본다."""
    by_sym: Dict[str, List[Tuple[datetime, datetime]]] = {}
    for d in decisions:
        dec_at = _parse_dt(d.get("decided_at"))
        if dec_at is None:
            continue
        upper = _parse_dt(d.get("filled_at")) or (dec_at + timedelta(seconds=FILL_FALLBACK_UPPER_SEC))
        by_sym.setdefault(str(d.get("symbol")), []).append((dec_at, upper))
    linked = 0
    for t in trades:
        ts = _parse_dt(t.get("ts"))
        if ts is None:
            continue
        lo_pad = timedelta(seconds=FILL_MATCH_BEFORE_SEC)
        hi_pad = timedelta(seconds=FILL_MATCH_AFTER_SEC)
        if any(a - lo_pad <= ts <= b + hi_pad for a, b in by_sym.get(str(t.get("symbol")), ())):
            linked += 1
    return linked, len(trades)


def evaluate_fill_link(linked: int, total: int, since: Optional[datetime] = None) -> Dict[str, Any]:
    """표본 0 → unknown, 80% 이상 ok, 미만 warn."""
    since_txt = f" ({since.astimezone(KST).strftime('%m-%d %H:%M')} 이후)" if since else ""
    if total <= 0:
        return unknown_metric(f"집계 대상 AI 매수 체결 없음{since_txt}")
    pct = round(linked / total * 100, 1)
    detail = f"체결 {total}건 중 {linked}건 연결 ({pct}%){since_txt}"
    return _metric(OK if linked / total >= FILL_OK_RATIO else WARN, pct, detail)


def evaluate_daily_fresh(last_ts: Optional[date], expected: date) -> Dict[str, Any]:
    """마지막 봉이 직전 거래일과 같거나 이후면 ok, 거래일 기준 하루 이상 뒤처지면 warn."""
    if last_ts is None:
        return unknown_metric("일봉 데이터 없음")
    if isinstance(last_ts, datetime):
        last_ts = last_ts.date()
    if last_ts >= expected:
        return _metric(OK, last_ts.isoformat(), f"마지막 일봉 {last_ts.isoformat()} = 직전 거래일")
    lag = 0
    d = last_ts + timedelta(days=1)
    while d <= expected:
        if is_trading_day(d):
            lag += 1
        d += timedelta(days=1)
    return _metric(WARN, last_ts.isoformat(),
                   f"마지막 일봉 {last_ts.isoformat()} — 직전 거래일 {expected.isoformat()} 대비 {lag}거래일 뒤처짐")


def overall_status(metrics: Dict[str, Dict[str, Any]]) -> str:
    sts = [m.get("status") for m in metrics.values()]
    if WARN in sts:
        return WARN
    if UNKNOWN in sts:
        return UNKNOWN
    return OK


# ── 쿼리(읽기 전용) ─────────────────────────────────────────────────
async def _run_readonly(pool: Any, fn: Callable[[Any], Any]) -> Any:
    """읽기 전용 트랜잭션 + statement_timeout 으로 fn(conn)을 실행한다."""
    async def _go():
        async with pool.acquire() as conn:
            async with conn.transaction(readonly=True):
                await conn.execute(f"SET LOCAL statement_timeout = {int(STATEMENT_TIMEOUT_MS)}")
                return await fn(conn)
    return await asyncio.wait_for(_go(), timeout=HARD_TIMEOUT_SEC)


SQL_INDEX = ("SELECT date, index_code FROM market_index_daily "
             "WHERE date >= $1 AND date <= $2 AND index_code = ANY($3::text[])")
SQL_SURGE = (
    "SELECT count(*) AS total, "
    "count(*) FILTER (WHERE COALESCE(features_json->'surge'->>'reason', '') <> 'ok' "
    "OR features_json->'protection'->>'blocked' = 'surge_data_unavailable') AS bad "
    "FROM stark_decisions "
    "WHERE decided_at >= $1 AND jsonb_typeof(features_json->'surge') = 'object'")
SQL_FILL_TRADES = ("SELECT symbol, ts, strategy FROM trade_history "
                   "WHERE bot = 'stock_trader' AND UPPER(side) = 'BUY' AND ts >= $1 "
                   "ORDER BY ts LIMIT " + str(ROW_LIMIT))
SQL_FILL_DECISIONS = ("SELECT symbol, decided_at, features_json->'fill'->>'filled_at_kst' AS filled_at "
                      "FROM stark_decisions "
                      "WHERE decided_at >= $1 AND jsonb_typeof(features_json->'fill') = 'object' "
                      "ORDER BY decided_at LIMIT " + str(ROW_LIMIT))
SQL_DAILY = "SELECT max(ts) AS last_ts FROM stock_daily_ohlcv"


def _row_get(row: Any, key: str, idx: int) -> Any:
    try:
        return row[key]
    except (KeyError, TypeError, IndexError):
        try:
            return row[idx]
        except Exception:
            return None


async def check_index_daily(pool: Any, now_kst: datetime) -> Dict[str, Any]:
    days = expected_index_days(now_kst)

    async def q(conn):
        return await conn.fetch(SQL_INDEX, days[0], days[-1], list(INDEX_CODES))
    rows = await _run_readonly(pool, q)
    present: Dict[date, set] = {}
    for r in rows or []:
        d = _row_get(r, "date", 0)
        if isinstance(d, datetime):
            d = d.date()
        present.setdefault(d, set()).add(str(_row_get(r, "index_code", 1)))
    return evaluate_index_daily(days, present)


async def check_surge_data(pool: Any, now_kst: datetime) -> Dict[str, Any]:
    since = now_kst - timedelta(days=LOOKBACK_DAYS)

    async def q(conn):
        return await conn.fetchrow(SQL_SURGE, since)
    row = await _run_readonly(pool, q)
    if row is None:
        return evaluate_surge_data(0, 0)
    return evaluate_surge_data(_row_get(row, "total", 0), _row_get(row, "bad", 1))


async def check_fill_link(pool: Any, now_kst: datetime) -> Dict[str, Any]:
    from common.decision_fill_link import is_ai_strategy
    since = _fill_link_since(now_kst)

    async def q(conn):
        trades = await conn.fetch(SQL_FILL_TRADES, since)
        decs = await conn.fetch(SQL_FILL_DECISIONS, since - timedelta(days=1))
        return trades, decs
    trades, decs = await _run_readonly(pool, q)
    # 수동 지시·제안 승인·지연체결 확인·대사 보정 등 AI 결정과 무관한 BUY 는 분모에서 뺀다.
    ai_trades = [{"symbol": _row_get(t, "symbol", 0), "ts": _row_get(t, "ts", 1)}
                 for t in (trades or []) if is_ai_strategy(_row_get(t, "strategy", 2))]
    dec_rows = [{"symbol": _row_get(d, "symbol", 0), "decided_at": _row_get(d, "decided_at", 1),
                 "filled_at": _row_get(d, "filled_at", 2)} for d in (decs or [])]
    linked, total = count_fill_links(ai_trades, dec_rows)
    return evaluate_fill_link(linked, total, since)


async def check_daily_ohlcv_fresh(pool: Any, now_kst: datetime) -> Dict[str, Any]:
    async def q(conn):
        return await conn.fetchrow(SQL_DAILY)
    row = await _run_readonly(pool, q)
    last = _row_get(row, "last_ts", 0) if row is not None else None
    return evaluate_daily_fresh(last, expected_daily_date(now_kst))


_CHECKS = (
    ("index_daily", check_index_daily),
    ("surge_data", check_surge_data),
    ("fill_link", check_fill_link),
    ("daily_ohlcv_fresh", check_daily_ohlcv_fresh),
)


async def build_report(pool: Any, now_kst: Optional[datetime] = None) -> Dict[str, Any]:
    """4개 지표 보고서. 어떤 경우에도 예외를 던지지 않는다(실패한 지표만 unknown)."""
    now_kst = (now_kst or datetime.now(KST)).astimezone(KST)
    metrics: Dict[str, Dict[str, Any]] = {}
    for name, fn in _CHECKS:
        if pool is None:
            metrics[name] = unknown_metric("DB 연결 없음")
            continue
        try:
            metrics[name] = await fn(pool, now_kst)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # 해당 지표만 unknown — 예외 문구(접속 정보 가능성)는 노출하지 않는다
            logger.warning(f"데이터 신뢰 지표 조회 실패 [{name}]: {type(e).__name__}")
            kind = "시간 초과" if isinstance(e, asyncio.TimeoutError) else f"조회 실패({type(e).__name__})"
            metrics[name] = unknown_metric(kind)
    out: Dict[str, Any] = {"success": True, "generated_at": now_kst.isoformat(timespec="seconds"),
                           "overall": overall_status(metrics)}
    out.update(metrics)
    return out


def unavailable_report(now_kst: Optional[datetime] = None) -> Dict[str, Any]:
    """보고서 생성 자체가 실패했을 때의 안전한 응답(전부 unknown)."""
    now_kst = (now_kst or datetime.now(KST)).astimezone(KST)
    out: Dict[str, Any] = {"success": True, "generated_at": now_kst.isoformat(timespec="seconds"),
                           "overall": UNKNOWN}
    for name, _ in _CHECKS:
        out[name] = unknown_metric("집계 실패")
    return out
