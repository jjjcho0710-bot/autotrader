"""보유 종목 자비스 "보유/매도 의견" shadow 기록 — 관찰 전용 ([AT] feat/exit-shadow-judgment).

실제 매도·주문·손절에는 어떤 영향도 주지 않는다. stock_trader가 보유 종목마다 장중 30분 간격으로
dashboard /api/jarvis/exit_shadow 를 호출하고, 의견 1건을 기존 stark_decisions 에 INSERT 한다
(새 테이블·컬럼·마이그레이션 없음). 기록 실패·호출 실패는 매매 흐름과 무관하도록 모두 격리한다.

기존 집계 오염 방지(common/exit_decision_log.py와 같은 규칙):
  - decision: EXIT_SHADOW_HOLD/HALF/ALL(성공), EXIT_SHADOW_FAIL(실패). VARCHAR(20) 이내, 기존 값과 불일치.
  - source='exit_shadow' — decision_outcome_report(source IN ('ai','rule')), decision_fill_link(decision IN EXECUTE*) 밖.
  - reason 에 헬스리포트 차단 게이트 이름을 넣지 않는다.
  - features_json 키는 'exit_shadow' 하나만('surge'/'fill' 미사용 — data_health 집계 보호).
  - trade_journal 은 쓰지 않는다(채점·집계 오염 방지).
"""
import asyncio
import json
import logging
import os
import re
from datetime import datetime, time, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

logger = logging.getLogger("common.exit_shadow_log")

KST = timezone(timedelta(hours=9))
EXIT_SHADOW_SOURCE = "exit_shadow"
EXIT_SHADOW_FAIL = "EXIT_SHADOW_FAIL"
OPINIONS = ("HOLD", "SELL_HALF", "SELL_ALL")
DECISION_LABELS = {"HOLD": "EXIT_SHADOW_HOLD", "SELL_HALF": "EXIT_SHADOW_HALF", "SELL_ALL": "EXIT_SHADOW_ALL"}
CONFIDENCES = ("LOW", "MID", "HIGH")
SESSION_ID = "exit_shadow"                 # /api/jarvis/exit_decision(daily_plan)과 세션을 섞지 않는다
INSERT_TIMEOUT_SEC = 5.0
CALL_TIMEOUT_SEC = 20                      # dashboard 호출 상한(요구: 20초 이하)
REASON_MAX = 300
WINDOW_START = time(9, 0)                  # 장중 호출 구간(KST, 양끝 포함)
WINDOW_END = time(15, 20)
PEAK_KEY = "shadow_peak:{symbol}"          # 기존 trailing_high 키와 별개
COOL_KEY = "exit_shadow_cool:{symbol}"
PEAK_TTL_SEC = 30 * 86400
DEFAULT_INTERVAL_SEC = 1800


# ── 환경변수 스위치 ─────────────────────────────────────
def shadow_enabled() -> bool:
    """EXIT_SHADOW_ENABLED(기본 true). 0/false/no/off 면 호출·기록을 하지 않는다."""
    return os.getenv("EXIT_SHADOW_ENABLED", "true").strip().lower() not in ("0", "false", "no", "off", "")


def shadow_interval_sec() -> int:
    """EXIT_SHADOW_INTERVAL_SEC(기본 1800). 잘못된 값은 기본값, 하한 60초."""
    try:
        return max(60, int(float(os.getenv("EXIT_SHADOW_INTERVAL_SEC", str(DEFAULT_INTERVAL_SEC)))))
    except (TypeError, ValueError):
        return DEFAULT_INTERVAL_SEC


def in_shadow_window(now_kst: datetime) -> bool:
    """거래일 09:00~15:20 KST 인지(서버 TZ와 무관하게 호출부가 KST aware 값을 넘긴다)."""
    from common.market_calendar import is_trading_day
    return is_trading_day(now_kst.date()) and WINDOW_START <= now_kst.time() <= WINDOW_END


def max_calls_per_day(n_symbols: int, interval_sec: int = DEFAULT_INTERVAL_SEC) -> int:
    """하루 최대 호출 수(순수 계산): 구간 길이/간격 + 1 (구간 첫 호출 포함). 09:00~15:20=380분, 1800초 → 13회."""
    span = (WINDOW_END.hour * 60 + WINDOW_END.minute) - (WINDOW_START.hour * 60 + WINDOW_START.minute)
    return max(0, n_symbols) * (int(span * 60 // max(1, interval_sec)) + 1)


# ── 순수 함수 ──────────────────────────────────────────
def band_label(pnl_rate: Optional[float]) -> Optional[str]:
    """수익 밴드 라벨 — 손실 / <1 / 1~5 / 5~10 / 10%+ (stock_trader.classify_exit_band 경계와 동일)."""
    v = _num(pnl_rate)
    if v is None:
        return None
    if v < 0:
        return "손실"
    if v < 1:
        return "<1"
    if v < 5:
        return "1~5"
    if v < 10:
        return "5~10"
    return "10%+"


def drawdown_from_peak_pct(peak: Optional[float], cur: Optional[float]) -> Optional[float]:
    """고점 대비 등락률(%) = (현재가/고점 - 1) * 100 (고점 이하이면 0 이하)."""
    p, c = _num(peak), _num(cur)
    if p is None or c is None or p <= 0:
        return None
    return round((c / p - 1.0) * 100.0, 2)


def holding_start(trades: List[Dict[str, Any]]) -> Optional[datetime]:
    """trade_history(시간순)에서 '현재 보유'의 시작 = 순보유수량이 0 이하에서 양수로 넘어간 마지막 BUY 시각.
    (전량 청산 후 재매수한 경우 재매수 시점부터 센다. 부분 매도는 시작을 바꾸지 않는다.)"""
    net = 0.0
    start = None
    for t in sorted(trades, key=lambda x: (x.get("ts") is None, x.get("ts"), x.get("id") or 0)):
        side = str(t.get("side") or "").upper()
        q = _num(t.get("quantity")) or 0.0
        if side == "BUY":
            if net <= 0 and q > 0:
                start = t.get("ts")
            net += q
        elif side == "SELL":
            net -= q
            if net <= 0:
                net = 0.0
                start = None
    return start


def holding_minutes(trades: List[Dict[str, Any]], now: datetime) -> Optional[int]:
    s = holding_start(trades)
    if s is None:
        return None
    if s.tzinfo is None:
        s = s.replace(tzinfo=KST)
    return max(0, int((now.astimezone(timezone.utc) - s.astimezone(timezone.utc)).total_seconds() // 60))


def stop_distance_pct(pnl_rate: Optional[float], stop_loss_pct: Optional[float]) -> Optional[float]:
    """손절선까지 거리(%p) = 현재 손익률 - 손절선(음수). 예: +1.5%, 손절 -5% → 6.5."""
    p, s = _num(pnl_rate), _num(stop_loss_pct)
    if p is None or s is None:
        return None
    return round(p - s, 2)


def parse_stop_loss_display(text: Any) -> Optional[float]:
    m = re.search(r"[-+]?\d+(?:\.\d+)?", str(text or ""))
    return float(m.group(0)) if m else None


def parse_opinion(out: Any) -> Tuple[Optional[str], Optional[str], str]:
    """모델 출력 → (opinion, confidence, reason). 의견은 출력에서 처음 나오는 SELL_ALL/SELL_HALF/HOLD.
    형식 `HOLD | MID | 이유` 를 요청하지만 다른 형태도 처리한다. 의견이 없으면 opinion=None."""
    text = str(out or "").strip()
    up = text.upper()
    m = re.search(r"\b(SELL_ALL|SELL_HALF|HOLD)\b", up)
    if not m:
        return None, None, text[:REASON_MAX]
    opinion = m.group(1)
    conf = None
    mc = re.search(r"\b(LOW|MID|HIGH)\b", up[m.end():])
    if mc:
        conf = mc.group(1)
    reason = text[m.end():]
    reason = re.sub(r"\b(LOW|MID|HIGH)\b", "", reason, count=1, flags=re.I)
    reason = re.sub(r"^[\s|:\-–—·,/\[\]()]+", "", reason).strip()
    reason = re.sub(r"^(확신도|이유)\s*[:：]\s*", "", reason).strip(" |:-")
    return opinion, conf, (reason or text)[:REASON_MAX]


def _na(v: Any, fmt: str = "{}") -> str:
    return "없음" if v is None else fmt.format(v)


def build_prompt(ctx: Dict[str, Any]) -> str:
    """프롬프트 생성(순수). 값이 없으면 '없음'으로 명시한다."""
    hm = ctx.get("holding_minutes")
    hold_txt = "없음" if hm is None else f"{hm // 60}시간 {hm % 60}분 ({hm}분)"
    dd = ctx.get("drawdown_pct")
    peak = ctx.get("peak_price")
    stop = ctx.get("stop_loss_pct")
    dist = ctx.get("stop_distance_pct")
    mk, mq = ctx.get("kospi_rate"), ctx.get("kosdaq_rate")
    stop_rule = (f"손절 {stop:+.0f}%는 시스템이 별도로 강제한다. 너는 그 위에서 보유/매도를 판단하라."
                 if stop is not None else "손절선(%)은 시스템이 별도로 강제한다. 너는 그 위에서 보유/매도를 판단하라.")
    return f"""너는 한국 주식 트레이더 한강뷰매니저다. 보유 중인 종목을 '지금 계속 들고 갈지' 스스로 판단하라.
(손익률이 마이너스여도, 플러스여도 같은 질문이다. 이 판단은 기록용 의견이며 실제 주문에는 쓰이지 않는다.)

[종목] {ctx.get('name') or ctx.get('symbol')}({ctx.get('symbol')})
[보유] {_na(ctx.get('qty'), '{}주')}, 평단 {_na(ctx.get('avg_price'), '{:,.0f}원')}, 현재가 {_na(ctx.get('cur_price'), '{:,.0f}원')}, 손익률 {_na(ctx.get('pnl_rate'), '{:+.1f}%')}
[보유 경과] {hold_txt} (이 종목 최초 매수 체결 시각 기준)
[보유 후 고점] {_na(peak, '{:,.0f}원')} (고점 대비 {_na(dd, '{:+.1f}%')}) — 고점은 시스템 배포 이후 관측분만이다
[손절선] {_na(stop, '{:+.0f}%')}, 현재 손익률 기준 손절선까지 거리 {_na(dist, '{:.1f}%p')}
[오늘 시장] 코스피 {_na(mk, '{:+.2f}%')} · 코스닥 {_na(mq, '{:+.2f}%')}

[차트 분석]
{ctx.get('chart') or '없음'}

[PM 지시사항]
{ctx.get('directives') or '없음'}

[학습한 매매 원칙]
{ctx.get('knowledge') or '없음'}

[최근 교훈]
{ctx.get('lessons') or '없음'}

[오늘 이 종목에 대한 내 매수 판단 이력]
{ctx.get('self_history') or '없음'}

{stop_rule}
출력 형식(한 줄, 이 순서 그대로): 의견 | 확신도 | 이유
- 의견: HOLD(계속 보유) / SELL_HALF(절반 매도) / SELL_ALL(전량 매도) 중 하나로 시작
- 확신도: LOW / MID / HIGH 중 하나
- 이유: 한 줄"""


def _num(v: Any) -> Optional[float]:
    try:
        f = float(v)
        return f if f == f else None
    except (TypeError, ValueError):
        return None


def build_record(*, opinion: Any, confidence: Any, reason: Any, status: Optional[str], call_error: Optional[str],
                 qty: Any, avg_price: Any, cur_price: Any, pnl_rate: Any, peak_price: Any = None,
                 meta: Optional[Dict[str, Any]] = None, elapsed_ms: Optional[int] = None) -> Dict[str, Any]:
    """순수 함수: 호출 결과 → stark_decisions label/reason/features. DB 접근 없음.
    meta: 엔드포인트가 돌려준 값(holding_minutes, stop_loss_pct, stop_distance_pct, kospi_rate, kosdaq_rate)."""
    meta = meta or {}
    reason_txt = str(reason or "").strip()[:REASON_MAX]
    op = str(opinion or "").upper()
    fail: Optional[str] = None
    if call_error:
        fail = call_error
    elif status and status != "ok":
        fail = status
    elif op not in OPINIONS:
        fail = "invalid_opinion"
    conf = str(confidence or "").upper()
    conf = conf if conf in CONFIDENCES else None
    if fail:
        label = EXIT_SHADOW_FAIL
        if not reason_txt:
            reason_txt = f"의견 실패: {fail}"
    else:
        label = DECISION_LABELS[op]
    pnl = _num(pnl_rate)
    cur = _num(cur_price)
    peak = _num(peak_price)
    info = {
        "opinion": None if fail else op,
        "confidence": None if fail else conf,
        "status": fail or "ok",
        "failed": bool(fail),
        "fail_reason": fail,
        "pnl_rate": pnl, "avg_price": _num(avg_price), "cur_price": cur, "qty": _num(qty),
        "holding_minutes": meta.get("holding_minutes"),
        "peak_price": peak,
        "drawdown_from_peak_pct": drawdown_from_peak_pct(peak, cur),
        "stop_loss_pct": _num(meta.get("stop_loss_pct")),
        "stop_distance_pct": _num(meta.get("stop_distance_pct")),
        "kospi_rate": _num(meta.get("kospi_rate")), "kosdaq_rate": _num(meta.get("kosdaq_rate")),
        "band": band_label(pnl),
        "elapsed_ms": elapsed_ms,
    }
    return {"decision": label, "reason": reason_txt, "features": {"exit_shadow": info}}


async def log_exit_shadow(pool: Any, *, symbol: str, name: Optional[str], strategy: Optional[str],
                          opinion: Any, confidence: Any, reason: Any, status: Optional[str] = None,
                          call_error: Optional[str] = None, qty: Any = None, avg_price: Any = None,
                          cur_price: Any = None, pnl_rate: Any = None, peak_price: Any = None,
                          meta: Optional[Dict[str, Any]] = None, elapsed_ms: Optional[int] = None) -> Optional[int]:
    """의견 1건을 stark_decisions 에 기록. 실패해도 예외를 내지 않고 None 반환(관찰 전용)."""
    try:
        if pool is None or not symbol:
            logger.warning(f"shadow 의견 기록 건너뜀 [{symbol}]: DB pool 없음 또는 종목코드 없음")
            return None
        rec = build_record(opinion=opinion, confidence=confidence, reason=reason, status=status,
                           call_error=call_error, qty=qty, avg_price=avg_price, cur_price=cur_price,
                           pnl_rate=pnl_rate, peak_price=peak_price, meta=meta, elapsed_ms=elapsed_ms)

        async def _insert():
            async with pool.acquire() as conn:
                return await conn.fetchval(
                    """
                    INSERT INTO stark_decisions
                        (symbol, name, decision, reason, strategy, source, executed,
                         price, quantity, features_json)
                    VALUES ($1,$2,$3,$4,$5,$6,FALSE,$7,$8,$9)
                    RETURNING id
                    """,
                    symbol, (name or None) and str(name)[:50], rec["decision"], rec["reason"],
                    (str(strategy)[:50] if strategy else None), EXIT_SHADOW_SOURCE,
                    _num(cur_price), _num(qty), json.dumps(rec["features"], ensure_ascii=False))

        return await asyncio.wait_for(_insert(), timeout=INSERT_TIMEOUT_SEC)
    except Exception as e:  # noqa: BLE001
        logger.warning(f"shadow 의견 기록 실패(무시) [{symbol}]: {type(e).__name__}: {str(e)[:120]}")
        return None


# ── 고점 추적 (Redis shadow_peak:{symbol}) ─────────────────
def _s(v: Any) -> Optional[str]:
    if v is None:
        return None
    return v.decode() if isinstance(v, bytes) else str(v)


async def update_peak(redis: Any, symbol: str, cur_price: Any) -> Optional[float]:
    """사이클 가격으로 보유 후 최고가를 갱신하고 현재 고점을 돌려준다. 기존 trailing_high 키는 건드리지 않는다."""
    cur = _num(cur_price)
    if redis is None or not symbol or cur is None or cur <= 0:
        return None
    key = PEAK_KEY.format(symbol=symbol)
    prev = _num(_s(await redis.get(key)))
    if prev is None or cur > prev:
        await redis.setex(key, PEAK_TTL_SEC, str(cur))
        return cur
    return prev


async def clear_peaks(redis: Any, held_symbols: Any, known: Optional[set] = None) -> List[str]:
    """포지션이 없는 종목의 shadow_peak 키를 삭제한다. known: 이전 사이클에 추적하던 종목(메모리).
    Redis 에 남은 키(재시작 전 청산분)는 scan_iter 가 있으면 함께 정리한다. 삭제한 종목 목록을 반환."""
    held = set(held_symbols or ())
    stale = set(s for s in (known or set()) if s not in held)
    scan = getattr(redis, "scan_iter", None)
    if scan is not None:
        try:
            prefix = PEAK_KEY.format(symbol="")
            async for k in scan(match=prefix + "*"):
                sym = (_s(k) or "")[len(prefix):]
                if sym and sym not in held:
                    stale.add(sym)
        except Exception as e:  # noqa: BLE001
            logger.debug(f"shadow_peak 스캔 실패(무시): {e}")
    for sym in sorted(stale):
        await redis.delete(PEAK_KEY.format(symbol=sym))
    return sorted(stale)
