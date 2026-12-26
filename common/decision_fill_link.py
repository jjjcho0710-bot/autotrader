"""common/decision_fill_link.py - [AT] feat/decision-fill-link

체결 결과를 원래 결정 행(stark_decisions)의 features_json.fill에 병합한다(관찰 전용, 스키마 변경 없음).

배경: stark_decisions.executed는 판단 시점 기록이라 BUY 결정에서 항상 False로 남는다. 응답 불명 주문은
common/uncertain_order_tracker가 나중에 체결을 확정하고 trade_history/trade_journal에만 기록해(결정 행은 그대로)
결정→체결을 이을 수 없었다. 이 모듈은 체결이 확정되는 모든 시점(즉시 체결, 응답불명 재확인, 부분체결 후 추가체결)에
결정 행에 아래 값을 병합한다.

    fill = {executed: true, late: bool, filled_qty, avg_price, filled_at_kst, delay_sec, source}
    source: immediate(즉시 체결) / recon(4초 재확인) / uncertain(응답불명 추적기) / late_fill(부분체결 후 추가체결)
    filled_at_kst는 체결 "확정(기록)" 시각이다(거래소 실제 체결 시각은 알 수 없음). 추가체결은 누적 수량으로 덮어쓴다.

결정 행을 찾는 방법
 1) decision_id가 주문 추적 데이터(Redis ctx)에 있으면 그 id로 정확히 병합한다(stark/execution_guard.execute가 전달).
 2) 없으면(배포 전에 등록된 추적 키 등) 같은 종목의 주문 직전(기본 10분 이내) EXECUTE/EXECUTE_SMALL 결정 중 가장 가까운
    1건을 쓴다. 후보가 둘 이상이고 가장 가까운 두 건이 120초 이내로 붙어 있으면(어느 쪽인지 불확실) 병합하지 않고 로그만 남긴다.
    수동 지시/제안 승인/지연체결확인 등 AI 결정과 무관한 전략 태그는 폴백에서 제외한다.
모든 함수는 예외를 밖으로 던지지 않는다(매매 영향 없음).

이 모듈은 stark/를 import하지 않는다(stock-trader 이미지에는 stark/가 없다). stark/decision_snapshot.merge_decision_features가
여기 merge_features를 그대로 재사용한다.
"""
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional, Tuple

logger = logging.getLogger("common.decision_fill_link")
KST = timezone(timedelta(hours=9))

FALLBACK_LOOKBACK_SEC = 600      # 주문 시각 이전 이 시간 안의 결정만 폴백 후보
AMBIGUOUS_GAP_SEC = 120          # 가장 가까운 두 결정이 이 안에 붙어 있으면 불확실
# AI 결정과 무관한 주문(채팅 수동/제안 승인/자동 매도/지연체결 확인 등) — 폴백 매칭 금지
_NON_AI_STRATEGIES = ("수동지시", "제안승인", "자동AI매도")
_NON_AI_SUFFIXES = ("지연체결확인", "(응답지연)", "RECONCILE_BACKFILL")


async def merge_features(pool: Any, decision_id: Optional[int], patch: Dict[str, Any]) -> bool:
    """stark_decisions.features_json에 patch를 병합한다(JSONB ||, 같은 키는 patch가 덮어씀). 실패해도 False만 반환."""
    if pool is None or not decision_id or not patch:
        return False
    try:
        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE stark_decisions SET features_json = COALESCE(features_json, '{}'::jsonb) || $2::jsonb "
                "WHERE id = $1",
                decision_id, json.dumps(patch, ensure_ascii=False, default=str))
        return True
    except Exception as e:
        logger.warning(f"결정 스냅샷 병합 실패(무시) [id={decision_id}]: {e}")
        return False


def _num(v: Any) -> Optional[float]:
    try:
        return None if v is None else float(v)
    except (TypeError, ValueError):
        return None


def _as_aware(dt: Any) -> Optional[datetime]:
    if not isinstance(dt, datetime):
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=KST)


def build_fill(*, late: bool, filled_qty: Any, avg_price: Any, source: str,
               decided_at: Optional[datetime] = None, filled_at: Optional[datetime] = None,
               extra: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """features_json.fill 값을 만든다. delay_sec = 체결 확정 시각 - 결정 시각(결정 시각을 모르면 None)."""
    filled_at = (_as_aware(filled_at) or datetime.now(KST)).astimezone(KST)
    dec = _as_aware(decided_at)
    qty = _num(filled_qty)
    if qty is not None and qty == int(qty):
        qty = int(qty)
    price = _num(avg_price)
    fill = {
        "executed": True,
        "late": bool(late),
        "filled_qty": qty,
        "avg_price": None if price is None else round(price, 2),
        "filled_at_kst": filled_at.isoformat(timespec="seconds"),
        "delay_sec": None if dec is None else max(0, int((filled_at - dec).total_seconds())),
        "source": source,
    }
    if extra:   # [AT] fix/overfill-detection: 과다 체결 감지 시 overfill/requested_qty/overfill_qty (기본 호출은 불변)
        fill.update(extra)
    return fill


def is_ai_strategy(strategy: Optional[str]) -> bool:
    s = str(strategy or "")
    if s in _NON_AI_STRATEGIES:
        return False
    return not any(s.endswith(suf) for suf in _NON_AI_SUFFIXES)


def _parse_features(raw: Any) -> Dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        try:
            v = json.loads(raw)
            return v if isinstance(v, dict) else {}
        except ValueError:
            return {}
    return {}


async def _fetch_decided_at(pool: Any, decision_id: int) -> Optional[datetime]:
    try:
        async with pool.acquire() as conn:
            row = await conn.fetchrow("SELECT decided_at FROM stark_decisions WHERE id = $1", decision_id)
        if row is None:
            return None
        return _as_aware(row["decided_at"] if not isinstance(row, (list, tuple)) else row[0])
    except Exception as e:
        logger.warning(f"결정 시각 조회 실패(delay_sec 없이 진행) [id={decision_id}]: {e}")
        return None


async def find_preceding_decision(
    pool: Any, symbol: str, order_ts: float, *, lookback_sec: int = FALLBACK_LOOKBACK_SEC,
    skip_if_filled: bool = False,
) -> Optional[Tuple[int, datetime]]:
    """주문 시각(epoch) 직전 lookback_sec 이내, 같은 종목의 EXECUTE/EXECUTE_SMALL 결정 중 가장 가까운 1건.
    불확실(가장 가까운 두 건이 AMBIGUOUS_GAP_SEC 이내)이거나 후보가 없으면 None(로그만)."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id, decided_at, features_json FROM stark_decisions "
            "WHERE symbol = $1 AND decision IN ('EXECUTE', 'EXECUTE_SMALL') AND source IN ('ai', 'rule') "
            "AND decided_at <= to_timestamp($2) AND decided_at >= to_timestamp($3) "
            "ORDER BY decided_at DESC LIMIT 3",
            symbol, float(order_ts), float(order_ts) - lookback_sec)
    rows = [dict(r) if not isinstance(r, dict) else r for r in (rows or [])]
    if not rows:
        logger.info(f"체결→결정 연결 안 함 [{symbol}]: 직전 {lookback_sec}초 안에 EXECUTE 결정 없음")
        return None
    best = rows[0]
    best_at = _as_aware(best["decided_at"])
    if len(rows) > 1:
        second_at = _as_aware(rows[1]["decided_at"])
        if best_at and second_at and (best_at - second_at).total_seconds() <= AMBIGUOUS_GAP_SEC:
            logger.warning(f"체결→결정 연결 안 함 [{symbol}]: 직전 결정 {len(rows)}건이 {AMBIGUOUS_GAP_SEC}초 안에 "
                           f"붙어 있어 매칭 불확실(id={best['id']}, {rows[1]['id']})")
            return None
    if skip_if_filled and isinstance(_parse_features(best.get("features_json")).get("fill"), dict):
        logger.info(f"체결→결정 연결 안 함 [{symbol}]: 후보 결정 id={best['id']}에 이미 fill이 있음")
        return None
    return int(best["id"]), best_at


async def link_fill(
    pool: Any, *, symbol: str, side: str, strategy: Optional[str], decision_id: Optional[int],
    filled_qty: Any, avg_price: Any, late: bool, source: str,
    order_ts: Optional[float] = None, skip_if_filled: bool = False,
    extra_fill: Optional[Dict[str, Any]] = None,
) -> Optional[int]:
    """체결 확정 결과를 결정 행에 병합한다. 병합한 결정 id 또는 None. 어떤 예외도 던지지 않는다.
    BUY만 대상(매도는 결정 행과 연결하지 않는다)."""
    try:
        if pool is None or str(side).lower() != "buy":
            return None
        decided_at = None
        did = decision_id
        if did:
            decided_at = await _fetch_decided_at(pool, did)
        else:
            if not is_ai_strategy(strategy):
                logger.info(f"체결→결정 연결 안 함 [{symbol}]: AI 결정 무관 전략({strategy})")
                return None
            if not order_ts:
                return None
            match = await find_preceding_decision(pool, symbol, order_ts, skip_if_filled=skip_if_filled)
            if match is None:
                return None
            did, decided_at = match
        fill = build_fill(late=late, filled_qty=filled_qty, avg_price=avg_price, source=source,
                          decided_at=decided_at, extra=extra_fill)
        ok = await merge_features(pool, did, {"fill": fill})
        if ok:
            logger.info(f"체결→결정 연결 [{symbol}] decision_id={did} source={source} "
                        f"late={late} qty={fill['filled_qty']} delay={fill['delay_sec']}s "
                        f"({'id 전달' if decision_id else '폴백 매칭'})")
        return did if ok else None
    except Exception as e:
        logger.warning(f"체결→결정 연결 실패(무시, 매매 영향 없음) [{symbol}]: {e}")
        return None
