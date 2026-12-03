"""
common/position_sizing.py - 리스크 기반 포지션 사이징 공용 로직 (PM 승인, 2026-09-30)

stock_trader(자동매매 스캔)와 router/handlers/order_handler.py(채팅 직접 매매) 양쪽이
동일한 기준으로 종목당 매수 금액 상한을 계산하도록 stock_trader/main.py에 있던 구현을
이곳으로 옮겼다(중복 구현 금지).

ML 정확도(42~64%)가 확신도 기반 사이징의 근거가 되기엔 약해 "종목당 최대 손실 고정"
방식을 쓴다: 기본 매수금액 = 자산 × RISK_PER_TRADE_PCT(%) ÷ |손절률(%)|, 여기에
ATR(20일) 변동성 구간별 배율을 곱해 최종 상한을 정한다.

종목당 비중 상한([AT] feat/single-stock-cap, PM 승인)도 같은 원칙으로 이 모듈에 둔다 —
AI 자동매수(stark/execution_guard.py)와 수동 채팅매수·제안승인 매수(router/handlers/
order_handler.py)가 compute_projected_weight_pct() 하나를 공용으로 쓴다.
"""

import json
import logging
import os
from typing import Optional

logger = logging.getLogger("common.position_sizing")

# [AT] feat/strategy-size-multiplier: 전략별 매수금액 배율(JSON). AI 자동매수 사이징의 확신도 배율 이후,
# 종목당 비중 상한 적용 이전에 곱한다. 환경변수 STRATEGY_SIZE_MULT로 덮어쓴다. 없는 전략은 1.0.
DEFAULT_STRATEGY_SIZE_MULT = '{"RSI반등":0.5}'

DEFAULT_STOP_LOSS_PCT = 7.0
# strategy_config.stop_loss 안전 범위(퍼센트 크기 기준, 저장 관례는 -15 ~ -2) — [AT]
# fix/strategy-config-guard. 10/26 stop_loss가 -0.5로 저장돼 사이징 기본금액이 총자산의 150%가 된
# 사고 재발 방지: 범위 밖 값은 저장을 거부하고, 이미 저장된 값은 사용 시 DEFAULT_STOP_LOSS_PCT로 폴백한다.
STOP_LOSS_MIN_PCT = 2.0
STOP_LOSS_MAX_PCT = 15.0
# ATR(20일, stock_daily_ohlcv)을 현재가 대비 %로 환산한 변동성 구간별 배율 — (상한%, 배율) 오름차순.
VOLATILITY_BANDS = ((2.0, 1.00), (4.0, 0.75), (6.0, 0.50))
VOLATILITY_MULT_HIGH = 0.30        # 6% 초과
VOLATILITY_MULT_FALLBACK = 0.75    # ATR 계산 불가(데이터 부족) 시 보수적 처리
ATR_PERIOD = 20


def compute_base_amount(equity: float, stop_loss_pct: float, risk_per_trade_pct: float) -> float:
    """기본 매수금액 = 자산 × RISK_PER_TRADE_PCT(%) ÷ |손절률(%)|.
    equity/stop_loss_pct/risk_per_trade_pct 는 모두 퍼센트 단위가 아닌 실제 원/퍼센트 숫자
    (예: stop_loss_pct=7.0 은 -7%)."""
    stop_loss_pct = abs(stop_loss_pct)
    if equity <= 0 or stop_loss_pct <= 0:
        return 0.0
    return equity * (risk_per_trade_pct / 100) / (stop_loss_pct / 100)


def compute_atr_pct(rows: list, cur_price: float, period: int = None) -> float:
    """최근 `period`일 ATR(True Range 단순평균)을 현재가 대비 %로 환산.
    데이터 부족(period+1개 미만)이거나 가격이 0 이하면 None (호출부가 보수적 배율로 폴백)."""
    period = period or ATR_PERIOD
    if not cur_price or cur_price <= 0 or len(rows) < period + 1:
        return None
    try:
        highs = [float(r["high"]) for r in rows]
        lows = [float(r["low"]) for r in rows]
        closes = [float(r["close"]) for r in rows]
    except (KeyError, TypeError, ValueError):
        return None
    trs = [
        max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
        for i in range(1, len(rows))
    ]
    recent = trs[-period:]
    if len(recent) < period:
        return None
    atr = sum(recent) / period
    return (atr / cur_price) * 100


def volatility_multiplier(atr_pct: float) -> float:
    """ATR%(현재가 대비) 구간별 변동성 배율. atr_pct=None(계산 불가)이면 보수적 기본값."""
    if atr_pct is None:
        return VOLATILITY_MULT_FALLBACK
    for upper, mult in VOLATILITY_BANDS:
        if atr_pct <= upper:
            return mult
    return VOLATILITY_MULT_HIGH


def compute_projected_weight_pct(
    current_value: float, buy_amount: float, equity: float
) -> Optional[float]:
    """매수 후 예상 비중(%) = (해당 종목 현재 평가금액 + 이번 매수금액) ÷ 총자산 × 100.

    종목당 비중 상한([AT] feat/single-stock-cap)을 검사하는 모든 경로(AI 자동매수·
    수동 채팅매수·제안승인 매수)가 이 계산 하나만 공용으로 쓴다 — 경로별로 복제하지 않는다.
    equity<=0(총자산 조회 실패/알 수 없음)이면 계산 불가로 None을 반환한다. None일 때의
    동작(차단 보류 vs 경고 후 통과)은 경로별 정책이 달라 호출부가 결정한다."""
    if equity is None or equity <= 0:
        return None
    return (max(current_value, 0.0) + max(buy_amount, 0.0)) / equity * 100


def max_qty_within_cap(
    current_value: float, price: float, equity: float, max_pct: float
) -> Optional[int]:
    """종목당 비중 상한(max_pct %) 안에서 추가로 살 수 있는 최대 수량(정수, 0 이상).

    허용 금액 = 총자산 × max_pct% − 기존 보유 평가금액. 이 금액을 1주 가격으로 나눠 내림한다
    ([AT] fix/sizing-exceeds-single-stock-cap). equity<=0 또는 price<=0이면 계산 불가로 None."""
    if equity is None or equity <= 0 or price is None or price <= 0:
        return None
    room = equity * (max_pct / 100.0) - max(current_value, 0.0)
    if room <= 0:
        return 0
    return int(room / price + 1e-9)


def resolve_stop_loss_pct(raw, default: float = DEFAULT_STOP_LOSS_PCT):
    """strategy_config.stop_loss를 사이징·손절에 쓸 값(양수 퍼센트 크기)으로 해석한다.
    반환: (pct, ok). 숫자가 아니거나 STOP_LOSS_MIN_PCT~STOP_LOSS_MAX_PCT(크기 기준) 밖이면
    (default, False) — 호출부는 ok=False일 때 경고를 남겨야 한다. raw=None(키 없음)은 (default, True)."""
    if raw is None:
        return float(default), True
    try:
        pct = abs(float(raw))
    except (TypeError, ValueError):
        return float(default), False
    if pct != pct or not (STOP_LOSS_MIN_PCT <= pct <= STOP_LOSS_MAX_PCT):  # NaN 포함
        return float(default), False
    return pct, True


def get_strategy_size_mults() -> dict:
    """STRATEGY_SIZE_MULT(JSON {전략명: 배율})를 읽는다. JSON 파싱 오류면 {}(전부 1.0)+경고,
    배율이 숫자가 아니거나 0 이하인 항목은 제외(1.0)+경고 — 매매를 막지 않는다."""
    raw = os.getenv("STRATEGY_SIZE_MULT", DEFAULT_STRATEGY_SIZE_MULT)
    try:
        parsed = json.loads(raw)
        if not isinstance(parsed, dict):
            raise ValueError("JSON 객체가 아님")
    except Exception as e:
        logger.warning(f"STRATEGY_SIZE_MULT 파싱 오류 — 전 전략 배율 1.0으로 되돌림: {e}")
        return {}
    result = {}
    for k, v in parsed.items():
        try:
            m = float(v)
        except (TypeError, ValueError):
            logger.warning(f"STRATEGY_SIZE_MULT[{k}]={v!r} 숫자 아님 — 1.0으로 되돌림")
            continue
        if m != m or m <= 0:
            logger.warning(f"STRATEGY_SIZE_MULT[{k}]={v!r} 0 이하 — 1.0으로 되돌림")
            continue
        result[str(k)] = m
    return result


def strategy_size_multiplier(strategy: Optional[str]) -> float:
    """전략별 사이징 배율(없으면 1.0)."""
    if not strategy:
        return 1.0
    return get_strategy_size_mults().get(strategy, 1.0)
