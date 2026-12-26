"""5~10% 익절 구간 자비스 판단(HOLD/HALF/ALL) 기록 — 관찰 전용 ([AT] feat/exit-decision-log).

stock_trader/main.py가 /api/jarvis/exit_decision 호출을 끝낼 때마다 판단 1건을 기존 stark_decisions
테이블에 INSERT한다(새 테이블·컬럼·마이그레이션 없음). 매매 흐름은 이 기록의 성공/실패와 무관해야 하므로
log_exit_judgment는 어떤 예외도 밖으로 내보내지 않고, DB 대기도 짧은 타임아웃으로 끊는다.

기존 집계 오염 방지 규칙(코드로 확인한 소비처 기준):
  - decision 은 EXIT_JUDGE_HOLD/HALF/ALL(성공) 또는 EXIT_JUDGE_FAIL(호출·파싱 실패)로, 기존 값
    (BUY/SELL/EXECUTE/EXECUTE_SMALL/SKIP/SIZE_REDUCED 등)과 겹치지 않는다. VARCHAR(20) 이내.
  - source 는 'exit_judge' — decision_outcome_report(source IN ('ai','rule')), decision_fill_link
    (decision IN EXECUTE*) 조회에 걸리지 않는다.
  - reason/rationale 에 헬스리포트 차단 게이트 이름(momentum_gate 등)을 넣지 않는다(사유는 모델 원문 200자).
  - features_json 키는 'exit_judge' 하나만 쓴다('surge'/'fill' 키 미사용 — data_health 집계 보호).
trade_journal 은 쓰지 않는다: 채점(_score_journal)·주간/일일 집계·self_history가 jarvis_decision 필터 없이
행을 읽는 곳이 많아 오염 위험이 크다.
"""
import asyncio
import json
import logging
from typing import Any, Dict, Optional

logger = logging.getLogger("common.exit_decision_log")

EXIT_JUDGE_SOURCE = "exit_judge"
EXIT_JUDGE_FAIL = "EXIT_JUDGE_FAIL"
VALID_DECISIONS = ("HOLD", "HALF", "ALL")
DECISION_LABELS = {d: f"EXIT_JUDGE_{d}" for d in VALID_DECISIONS}
INSERT_TIMEOUT_SEC = 5.0
REASON_MAX = 300
# 엔드포인트가 status 를 주지 않는 구버전 응답에서 사유 문구로 실패를 추정한다.
_LEGACY_ERROR_PREFIX = "판단 오류"
_LEGACY_NO_DATA = "데이터 부족"


def build_record(*, decision: Any, reason: Any, status: Optional[str], call_error: Optional[str],
                 qty: Any, avg_price: Any, cur_price: Any, pnl_rate: Any,
                 elapsed_ms: Optional[int] = None) -> Dict[str, Any]:
    """순수 함수: 호출 결과 -> stark_decisions 에 넣을 label/reason/features. DB 접근 없음."""
    reason_txt = str(reason or "").strip()[:REASON_MAX]
    dec = str(decision or "").upper()
    fail_status: Optional[str] = None
    status_inferred = False
    if call_error:                       # 타임아웃·연결 실패·JSON 오류 등(응답 자체를 못 받음)
        fail_status = call_error
    else:
        st = status
        if not st:                        # 구버전 dashboard 응답(status 없음)
            status_inferred = True
            if reason_txt.startswith(_LEGACY_ERROR_PREFIX):
                st = "error"
            elif reason_txt == _LEGACY_NO_DATA:
                st = "no_data"
            else:
                st = "ok"
        if st != "ok":
            fail_status = st
        elif dec not in VALID_DECISIONS:
            fail_status = "invalid_decision"
    if fail_status:
        label = EXIT_JUDGE_FAIL
        effective = "HOLD"  # stock_trader 는 실패 시 HOLD(매도 없음)로 진행한다
        if not reason_txt:
            reason_txt = f"판단 실패: {fail_status}"
    else:
        label = DECISION_LABELS[dec]
        effective = dec
    info = {
        "judge": effective if not fail_status else None,
        "effective_action": effective,
        "status": fail_status or "ok",
        "failed": bool(fail_status),
        "status_inferred": status_inferred,
        "pnl_rate": _num(pnl_rate), "avg_price": _num(avg_price),
        "cur_price": _num(cur_price), "qty": _num(qty),
        "elapsed_ms": elapsed_ms,
        "band": "5~10%",
    }
    return {"decision": label, "reason": reason_txt, "features": {"exit_judge": info}}


def _num(v: Any) -> Optional[float]:
    try:
        f = float(v)
        return f if f == f else None
    except (TypeError, ValueError):
        return None


async def log_exit_judgment(pool: Any, *, symbol: str, name: Optional[str], strategy: Optional[str],
                            decision: Any, reason: Any, status: Optional[str] = None,
                            call_error: Optional[str] = None, qty: Any = None, avg_price: Any = None,
                            cur_price: Any = None, pnl_rate: Any = None,
                            elapsed_ms: Optional[int] = None) -> Optional[int]:
    """판단 1건을 stark_decisions 에 기록. 실패해도 예외를 내지 않고 None 을 반환한다(관찰 전용)."""
    try:
        if pool is None or not symbol:
            logger.warning(f"익절 판단 기록 건너뜀 [{symbol}]: DB pool 없음 또는 종목코드 없음")
            return None
        rec = build_record(decision=decision, reason=reason, status=status, call_error=call_error,
                           qty=qty, avg_price=avg_price, cur_price=cur_price, pnl_rate=pnl_rate,
                           elapsed_ms=elapsed_ms)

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
                    (str(strategy)[:50] if strategy else None), EXIT_JUDGE_SOURCE,
                    _num(cur_price), _num(qty), json.dumps(rec["features"], ensure_ascii=False))

        return await asyncio.wait_for(_insert(), timeout=INSERT_TIMEOUT_SEC)
    except Exception as e:  # noqa: BLE001 — 관찰 기록 실패는 매매에 영향을 주지 않는다
        logger.warning(f"익절 판단 기록 실패(무시) [{symbol}]: {type(e).__name__}: {str(e)[:120]}")
        return None
