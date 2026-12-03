"""
router/handlers/setting_handler.py - 전략 설정(손절/익절/매수금액) 실시간 변경 처리기

dashboard/main.py의 _handle_setting_command(구 4169행)·_apply_strategy_settings(구 4232행)·
_validate_setting(구 4256행)를 이관. strategy_config 테이블을 직접 갱신하고 redis pub/sub로
봇에 즉시 반영한다(배포 없이 1분 내 반영) — 단위는 항상 '퍼센트 숫자 그대로'로 저장한다는
기존 관례를 그대로 유지한다(과거 단위 추측 로직이 값이 계속 줄어드는 연쇄 버그를 낸 적이 있어
추측 로직은 완전히 제거된 상태).
"""
import json
import logging
import re
from typing import Any, Optional, Tuple

from common import strategy_audit
from common.position_sizing import STOP_LOSS_MAX_PCT, STOP_LOSS_MIN_PCT

logger = logging.getLogger("router.handlers.setting")


# 손절 안전 범위(퍼센트, 저장 관례 -15 ~ -2) — [AT] fix/strategy-config-guard
STOP_LOSS_RANGE_ERROR = f"손절 허용범위 -{STOP_LOSS_MIN_PCT:g}~-{STOP_LOSS_MAX_PCT:g}%"


def stop_loss_in_range(v: float) -> bool:
    return -STOP_LOSS_MAX_PCT <= v <= -STOP_LOSS_MIN_PCT


MAX_POSITIONS_MIN = 1
MAX_POSITIONS_MAX = 100
MAX_POSITIONS_ERROR = f"최대 보유 종목수는 {MAX_POSITIONS_MIN}~{MAX_POSITIONS_MAX} 사이의 정수여야 합니다"


def validate_max_positions(v) -> Tuple[bool, Any]:
    """(ok, int 값 or 오류메시지). 1~100 정수만 허용 (bool·소수·문자 거부)."""
    if isinstance(v, bool):
        return False, MAX_POSITIONS_ERROR
    if isinstance(v, str):
        v = v.strip()
        if not re.fullmatch(r"\d+", v):
            return False, MAX_POSITIONS_ERROR
        v = int(v)
    elif isinstance(v, float):
        if not v.is_integer():
            return False, MAX_POSITIONS_ERROR
        v = int(v)
    elif not isinstance(v, int):
        return False, MAX_POSITIONS_ERROR
    if not (MAX_POSITIONS_MIN <= v <= MAX_POSITIONS_MAX):
        return False, MAX_POSITIONS_ERROR
    return True, v


def validate_setting(k: str, v) -> Tuple[bool, Any]:
    """(ok, normalized_value or 오류메시지)"""
    if k == "max_positions":
        return validate_max_positions(v)
    try:
        v = float(v)
    except Exception:
        return False, f"{k} 값이 숫자가 아님"
    if k == "stop_loss":
        v = -abs(v)
        return (stop_loss_in_range(v), v if stop_loss_in_range(v) else STOP_LOSS_RANGE_ERROR)
    if k == "take_profit":
        v = abs(v)
        return ((0.5 <= v <= 20), v if 0.5 <= v <= 20 else "익절 허용범위 0.5~20%")
    if k == "buy_amount":
        return ((50000 <= v <= 5000000), int(v) if 50000 <= v <= 5000000 else "매수금액 허용범위 5만~500만원")
    if k == "max_num_stocks":
        return ((1 <= v <= 20), int(v) if 1 <= v <= 20 else "보유종목 허용범위 1~20개")
    if k == "max_buy_percent_of_cash":
        v = v / 100 if v > 1 else v  # "70" 또는 "0.7" 둘 다 허용
        return ((0.05 <= v <= 1.0), v if 0.05 <= v <= 1.0 else "예수금 비율 허용범위 5~100%")
    return False, f"알 수 없는 설정 {k}"


async def apply_strategy_settings(pool: Any, redis: Any, changes: dict, *,
                                  path: str = "미상", actor: str = "미상",
                                  audit_out: Optional[list] = None) -> list:
    """전략 설정 변경 공용 적용기 (검증된 changes만 받음). 반환: 적용 전략명.
    stop_loss는 여기서도 안전 범위를 다시 검증한다(방어적 이중 검사). 전략마다 before/after를
    감사 기록(common.strategy_audit)에 남기고, audit_out 리스트가 주어지면 항목을 담아 호출부가
    텔레그램 알림에 쓸 수 있게 한다([AT] fix/strategy-config-guard)."""
    if "stop_loss" in changes:
        try:
            sl = -abs(float(changes["stop_loss"]))
        except (TypeError, ValueError):
            raise ValueError(f"stop_loss 값이 숫자가 아님: {changes['stop_loss']!r}")
        if not stop_loss_in_range(sl):
            raise ValueError(f"stop_loss {sl} 안전 범위 밖 ({STOP_LOSS_RANGE_ERROR})")
    applied = []
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id, name, is_active, params FROM strategy_config WHERE bot='stock_trader'")
        for r in rows:
            params = r["params"] if isinstance(r["params"], dict) else json.loads(r["params"] or "{}")
            before = dict(params)
            for k, v in changes.items():
                params[k] = v
            await conn.execute(
                "UPDATE strategy_config SET params=$1, updated_at=NOW() WHERE id=$2",
                json.dumps(params), r["id"])
            try:
                await redis.publish("strategy:update", json.dumps({
                    "bot": "stock_trader", "name": r["name"],
                    "is_active": r["is_active"], "params": params}))
            except Exception:
                pass
            applied.append(r["name"])
            entry = strategy_audit.build_entry(
                path=path, actor=actor, bot="stock_trader", name=r["name"],
                before=before, after=dict(params))
            await strategy_audit.record(redis, entry)
            if audit_out is not None:
                audit_out.append(entry)
    return applied


_SETTING_VERB_RE = re.compile(r"(변경|바꿔|바꾸|설정|해줘|올려|내려|조정)")
_SL_RE = re.compile(r"손절[을를]?\s*(-?\d+(?:\.\d+)?)\s*%")
_TP_RE = re.compile(r"익절[을를]?\s*(\+?\d+(?:\.\d+)?)\s*%")
_AMT_RE = re.compile(r"매수\s*금액[을를]?\s*(\d+(?:\.\d+)?)\s*(만원|원)")


def detect_setting_change(user_msg: str) -> list:
    """handle()이 전략 설정(손절/익절/매수금액)을 바꿀 문구인지 저장 없이 판별한다.
    바뀔 항목 이름 목록(stop_loss/take_profit/buy_amount)을 반환하고, 해당 없으면 빈 목록
    ([AT] fix/advice-sell-label-and-config-lock — AI 자동 경로의 설정 변경 차단용)."""
    msg = user_msg.replace(",", "").strip()
    if not _SETTING_VERB_RE.search(msg):
        return []
    keys = []
    if _SL_RE.search(msg):
        keys.append("stop_loss")
    if _TP_RE.search(msg):
        keys.append("take_profit")
    if _AMT_RE.search(msg):
        keys.append("buy_amount")
    return keys


async def handle(user_msg: str, pool: Any, redis: Any, send_telegram_fn) -> Optional[str]:
    """전략 설정 실시간 변경 (배포 없음). 해당 없으면 None"""
    msg = user_msg.replace(",", "").strip()

    # 패턴: 손절 -7% / 익절 3% / 매수금액 100만원(또는 1000000원) + 변경/바꿔/설정/해줘
    if not _SETTING_VERB_RE.search(msg):
        return None
    # 손절 입력에 숫자가 둘 이상이면(예: "손절 -7%에서 -5%로") 어느 쪽이 목표인지 알 수 없어 저장하지 않고
    # 되묻는다([AT] fix/balance-fields). "손절" 이후 익절/매수금액 앞까지의 구간만 센다.
    _sl_seg = re.search(r"손절[을를]?(.*?)(?=익절|매수\s*금액|$)", msg)
    if _sl_seg and re.search(r"손절", msg):
        _nums = re.findall(r"-?\d+(?:\.\d+)?\s*%", "손절" + _sl_seg.group(1))
        if len(_nums) >= 2:
            return (f"⚠️ 손절 값이 여러 개({', '.join(n.replace(' ', '') for n in _nums)})라 어느 값으로 "
                    f"바꿀지 알 수 없어 저장하지 않았습니다. 하나만 지정해 다시 말씀해 주세요. 예: \"손절 -5%로 변경\"")
    m_sl = _SL_RE.search(msg)
    m_tp = _TP_RE.search(msg)
    m_amt = _AMT_RE.search(msg)
    if not (m_sl or m_tp or m_amt):
        return None

    changes = {}
    if m_sl:
        v = -abs(float(m_sl.group(1)))
        if not stop_loss_in_range(v):
            return (f"⚠️ 손절 {v}%는 허용 범위(-{STOP_LOSS_MIN_PCT:g}% ~ -{STOP_LOSS_MAX_PCT:g}%)를 "
                    f"벗어나 적용하지 않았습니다.")
        changes["stop_loss"] = v
    if m_tp:
        v = abs(float(m_tp.group(1)))
        if not (0.5 <= v <= 20):
            return f"⚠️ 익절 {v}%는 허용 범위(0.5% ~ 20%)를 벗어나 적용하지 않았습니다."
        changes["take_profit"] = v
    if m_amt:
        v = float(m_amt.group(1)) * (10000 if m_amt.group(2) == "만원" else 1)
        if not (50000 <= v <= 5000000):
            return f"⚠️ 매수금액 {v:,.0f}원은 허용 범위(5만~500만원)를 벗어나 적용하지 않았습니다."
        changes["buy_amount"] = int(v)

    audit = []
    applied = await apply_strategy_settings(
        pool, redis, changes, path="채팅 설정 명령(setting_handler.handle)",
        actor="채팅 지시(텔레그램/웹 채팅 사용자 메시지)", audit_out=audit)

    desc = " · ".join(
        [f"손절 {changes['stop_loss']}%" if "stop_loss" in changes else "",
         f"익절 {changes['take_profit']}%" if "take_profit" in changes else "",
         f"매수금액 {changes['buy_amount']:,}원" if "buy_amount" in changes else ""])
    desc = " · ".join([d for d in desc.split(" · ") if d])
    tp_note = "\n※ 익절은 참고용 설정이며 실제 청산에는 반영되지 않습니다(청산은 손익 구간별 로직으로 동작)." \
        if "take_profit" in changes else ""
    first = audit[0]["changes"] if audit else {}
    before_after = (" / before→after: " + ", ".join(f"{k} {bv}→{av}" for k, (bv, av) in first.items())
                    if first else "")
    await send_telegram_fn(
        f"⚙️ 전략 설정 변경 (채팅 지시)\n{desc}\n적용 전략: {', '.join(applied)}{before_after}\n"
        f"경로: 채팅 설정 명령{tp_note}", broadcast=True)
    return (f"⚙️ 설정 변경 완료 — {desc}\n"
            f"적용: {', '.join(applied)} (봇이 1분 내 자동 반영, 배포 없음){tp_note}")
