"""
stark/decision_snapshot.py - [AT] feat/decision-feature-snapshot (3층-a: 저장만)

자비스(AI) 결정마다 그 시점의 판단 근거를 기존 stark_decisions.features_json(JSONB)에 남긴다.
스키마 변경 없음. 매매 판단·임계값·사이징·차단 로직에는 관여하지 않는다(관찰 전용).

1) build_snapshot(): AI 결정 행을 쓰기 "전에" 만든다(가격·가격대·전략·수량 요청·시장 지수·KST 시각).
   값이 없으면 null로 두고 missing{키: 사유}에 이유를 적는다.
2) finalize(): 보호규칙/사이징/체결 결과가 나온 "뒤에" 같은 AI 행(decision_id)에 병합(UPDATE ... ||)한다.
   AI 행은 surge 판정보다 먼저 기록되므로 surge_diag·pct5·pct1·보호규칙 결과는 이때 붙는다.
모든 함수는 예외를 밖으로 던지지 않는다(저장 실패가 매매를 막으면 안 된다).
"""
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

logger = logging.getLogger("stark.decision_snapshot")
KST = timezone(timedelta(hours=9))
SNAPSHOT_VERSION = 1

BAND_LT_5K, BAND_5K_20K, BAND_GTE_20K = "lt_5000", "5000_20000", "gte_20000"


def price_band(price: Any) -> Optional[str]:
    """현재가 구간: <5천 / 5천~2만(5천 이상 2만 미만) / ≥2만. 값이 없거나 0 이하면 None."""
    try:
        p = float(price)
    except (TypeError, ValueError):
        return None
    if p <= 0:
        return None
    if p < 5000:
        return BAND_LT_5K
    if p < 20000:
        return BAND_5K_20K
    return BAND_GTE_20K


def _num(v: Any) -> Optional[float]:
    try:
        return None if v is None else float(v)
    except (TypeError, ValueError):
        return None


def build_snapshot(signal: Dict[str, Any], shadow: Optional[Dict[str, Any]],
                   now: Optional[datetime] = None) -> Dict[str, Any]:
    """AI 결정 직전 스냅샷. shadow = protective_rules.build_shadow_features() 결과(없을 수 있음).
    shadow의 기존 키(kst_time, kst_hour_band, kospi_rate, kosdaq_rate, realized_pnl_today)는 그대로 유지한다."""
    snap: Dict[str, Any] = dict(shadow) if isinstance(shadow, dict) else {}
    missing: Dict[str, str] = {}
    try:
        now = (now or datetime.now(KST)).astimezone(KST)
        price = _num(signal.get("price"))
        snap.update({
            "snapshot_v": SNAPSHOT_VERSION,
            "decided_at_kst": now.isoformat(timespec="seconds"),
            "price": price,
            "price_band": price_band(price),
            "strategy": signal.get("strategy") or None,
            "action": signal.get("action"),
            "qty_requested": signal.get("qty"),
            "base_amount": _num(signal.get("base_amount")),
        })
        if price is None or price <= 0:
            missing["price"] = "price_missing"
        if not snap.get("strategy"):
            missing["strategy"] = "strategy_missing"
        is_buy = str(signal.get("action") or "").lower() == "buy"
        if not is_buy:
            pass  # 매도 결정은 지수·당일 pnl 섀도를 만들지 않는다(대상 아님)
        elif not isinstance(shadow, dict):
            for k in ("kospi_rate", "kosdaq_rate", "realized_pnl_today"):
                snap.setdefault(k, None)
                missing[k] = "shadow_unavailable"
        else:
            if snap.get("kospi_rate") is None:
                missing["kospi_rate"] = "index_unavailable"
            if snap.get("kosdaq_rate") is None:
                missing["kosdaq_rate"] = "index_unavailable"
            if snap.get("realized_pnl_today") is None:
                missing["realized_pnl_today"] = "pnl_unavailable"
        snap["missing"] = missing
    except Exception as e:  # 관찰 전용 — 실패해도 원래 shadow를 그대로 돌려준다
        logger.warning(f"결정 스냅샷 생성 실패(무시): {e}")
        return dict(shadow) if isinstance(shadow, dict) else {}
    return snap


def build_outcome_patch(signal: Dict[str, Any], decision: Optional[Dict[str, Any]],
                        result: Optional[Dict[str, Any]], final_qty: Any = None) -> Dict[str, Any]:
    """보호규칙·사이징·체결 결과 패치. result=None이면 AI가 SKIP해서 실행 레이어에 가지 않은 것."""
    decision = decision or {}
    feats = signal.get("shadow_features") if isinstance(signal.get("shadow_features"), dict) else {}
    missing: Dict[str, str] = dict(feats.get("missing") or {})
    action = (signal.get("action") or "").lower()
    diag = feats.get("surge_diag") if isinstance(feats.get("surge_diag"), dict) else None

    if diag is not None:
        pct5, pct1 = diag.get("pct5"), diag.get("pct1")
        if pct5 is None:
            missing["pct5"] = f"surge_{diag.get('reason') or 'unknown'}"
        if pct1 is None:
            missing["pct1"] = f"surge_{diag.get('reason') or 'unknown'}"
        surge = {"source": diag.get("source"), "reason": diag.get("reason"), "cache": bool(diag.get("cache"))}
    else:
        pct5 = pct1 = None
        surge = None
        if action not in ("buy",):
            why = "not_buy"
        elif result is None:
            why = "ai_skip_guard_not_run"
        else:
            why = f"guard_not_reached:{result.get('blocked') or 'unknown'}"
        missing["pct5"] = missing["pct1"] = why

    blocked = (result or {}).get("blocked")
    executed = bool((result or {}).get("executed"))
    if result is None:
        protection = {"evaluated": False, "passed": None, "blocked": None, "reason": None}
    else:
        protection = {"evaluated": diag is not None or bool(blocked), "passed": not blocked,
                      "blocked": blocked, "reason": (result.get("reason") or None)}

    try:
        fq = signal.get("qty") if final_qty is None else final_qty
    except Exception:
        fq = None
    sizing = {
        "strategy_mult": signal.get("strategy_mult"),
        "qty_before_strategy_mult": signal.get("qty_before_strategy_mult"),
        "qty_requested": signal.get("qty_requested", feats.get("qty_requested")),
        "final_qty": fq,
        "base_amount": _num(signal.get("base_amount")),
    }
    patch = {
        "verdict": decision.get("verdict"),
        "is_small": decision.get("is_small"),
        "confidence": decision.get("confidence"),
        "ai_failed": decision.get("ai_failed"),
        "pct5": None if pct5 is None else round(float(pct5), 2),
        "pct1": None if pct1 is None else round(float(pct1), 2),
        "surge": surge,
        "protection": protection,
        "sizing": sizing,
        "outcome": {"executed": executed, "blocked": blocked, "skipped": result is None or bool((result or {}).get("skipped"))},
        "missing": missing,
    }
    if diag is not None:
        patch["surge_diag"] = diag
    return patch


async def merge_decision_features(pool: Any, decision_id: Optional[int], patch: Dict[str, Any]) -> bool:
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


async def finalize(pool: Any, decision: Optional[Dict[str, Any]], signal: Dict[str, Any],
                   result: Optional[Dict[str, Any]], final_qty: Any = None) -> bool:
    """AI 결정 행에 보호규칙·사이징·체결 결과를 붙인다. 어떤 예외도 던지지 않는다."""
    try:
        decision_id = (decision or {}).get("decision_id")
        if not decision_id:
            return False
        patch = build_outcome_patch(signal, decision, result, final_qty)
        return await merge_decision_features(pool, decision_id, patch)
    except Exception as e:
        logger.warning(f"결정 스냅샷 finalize 실패(무시): {e}")
        return False
