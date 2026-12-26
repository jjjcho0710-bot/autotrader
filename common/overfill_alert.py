"""과다 체결 의심 감지 후 경고(로그 + 텔레그램 종목당 하루 1회) — 관찰 전용 ([AT] fix/overfill-detection).

배경: 11/9 035420(주문 1주)·006360(주문 11주)에서 trade_history가 2주·22주로 기록됐다. KIS가 주문 수량보다 큰
체결수량을 보고하면 resolve_filled_quantity()가 그대로 돌려줘 장부에 그대로 기록된다. 진짜 초과 체결인지 조회 오류인지는
DB로 알 수 없으므로 기록값은 바꾸지 않고(min() 금지) 감지·알림만 한다.

이 모듈의 함수는 어떤 예외도 밖으로 내보내지 않는다 — 체결 기록·주문 흐름에 영향을 주지 않는다.
"""
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

from common.fill_recording import detect_overfill

logger = logging.getLogger("common.overfill_alert")
KST = timezone(timedelta(hours=9))
ALERT_TTL_SEC = 36 * 3600
_MEMORY_SENT: Dict[str, bool] = {}   # Redis 장애 시 폴백(프로세스 메모리, 날짜 키 포함)


def overfill_fill_extra(filled_qty: Any, requested_qty: Any) -> Optional[Dict[str, Any]]:
    """features_json.fill 에 덧붙일 키. 과다 체결이 아니면 None."""
    ex = detect_overfill(filled_qty, requested_qty)
    if ex <= 0:
        return None
    return {"overfill": True, "requested_qty": _n(requested_qty), "overfill_qty": _n(ex)}


def _n(v: Any):
    f = float(v)
    return int(f) if f == int(f) else f


def alert_text(name: str, symbol: str, side_kr: str, requested_qty: Any, filled_qty: Any, excess: float,
               order_no: Optional[str]) -> str:
    return (
        f"⚠️ <b>{name}({symbol}) {side_kr} 과다 체결 의심</b>\n"
        f"주문 {_n(requested_qty)}주 → KIS 체결 {_n(filled_qty)}주 (초과 {_n(excess)}주)"
        + (f"\n주문번호 {order_no}" if order_no else "")
        + "\n과다 체결 의심 — KIS 체결내역과 보유수량을 확인하세요."
        "\n(장부에는 KIS가 보고한 체결수량 그대로 기록했습니다)"
    )


async def report_overfill(*, symbol: str, name: Optional[str], side: str, requested_qty: Any, filled_qty: Any,
                          order_no: Optional[str], redis: Any, send_telegram_fn: Any,
                          source: str = "") -> float:
    """과다 체결이면 warning 로그 + 텔레그램(종목당 하루 1회)을 남기고 초과분을 돌려준다. 아니면 0.0. 예외 없음."""
    try:
        excess = detect_overfill(filled_qty, requested_qty)
        if excess <= 0:
            return 0.0
        side_kr = "매수" if str(side).lower() == "buy" else "매도"
        logger.warning(
            f"⚠️ 과다 체결 의심 [{symbol}] {side_kr} 주문번호={order_no or '없음'} "
            f"요청 {_n(requested_qty)}주 / 체결 {_n(filled_qty)}주 (초과 {_n(excess)}주){' — ' + source if source else ''}")
        if send_telegram_fn is None:
            return excess
        day = datetime.now(KST).date().isoformat()
        key = f"overfill_alert:{symbol}:{day}"
        already = False
        use_memory = redis is None
        if not use_memory:
            try:
                already = bool(await redis.get(key))
                if not already:
                    await redis.setex(key, ALERT_TTL_SEC, "1")
            except Exception as e:  # Redis 장애 → 메모리 폴백
                logger.warning(f"과다 체결 알림 중복 확인 실패(메모리 폴백) [{symbol}]: {e}")
                use_memory = True
        if use_memory:
            already = _MEMORY_SENT.get(key, False)
            _MEMORY_SENT[key] = True
        if already:
            return excess
        try:
            await send_telegram_fn(alert_text(name or symbol, symbol, side_kr, requested_qty, filled_qty, excess, order_no))
        except Exception as e:
            logger.warning(f"과다 체결 알림 전송 실패(무시) [{symbol}]: {type(e).__name__}")
        return excess
    except Exception as e:  # noqa: BLE001
        logger.warning(f"과다 체결 감지 처리 실패(무시) [{symbol}]: {type(e).__name__}: {str(e)[:120]}")
        return 0.0
