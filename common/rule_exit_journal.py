"""규칙 매도(손절·마감 전 손실 정리) 체결을 trade_journal에 1행 남긴다 ([AT] fix/rule-exit-journal).

stock_trader/main.py 가 db.insert_trade(trade_history) 성공 직후 호출한다. trade_history가 체결 수량·금액·손익의
정본이고, 이 행은 "판단 로그"에 규칙 매도가 보이게 하는 부가 기록이다.

라벨 규칙(조사 결론):
  - jarvis_decision = RULE_EXIT_SELL (15자, VARCHAR(40) 이내). EXECUTE 로 시작하지 않고
    _STARK_BUY_DECISIONS/_HUMAN_BUY_DECISIONS/_ACTIONED_DECISIONS 어디에도 없다.
  - 채점·주간/일일 집계·복기·self_history·/api/journal 등 jarvis_decision 필터 없이 읽는 소비처에서는
    같은 PR에서 'RULE_EXIT_SELL' 제외 조건을 넣었다(tests/test_rule_exit_journal.py가 소비처 전부를 고정).
  - jarvis_reason 에 '근거원칙:'(principle_stats 누적)과 게이트명(momentum_gate 등, 헬스리포트 ILIKE 집계)을
    넣지 않는다. principles 컬럼은 비운다. source 는 VARCHAR(10) 이내.

중복 방지: 1 trade_history INSERT = 1 journal 행(호출부가 insert_trade 성공 뒤 한 번만 호출). 부분체결 후 늘어나는
증분은 register_partial_fill(journal_source 미전달)이 trade_history에만 쓰므로 journal에는 남기지 않는다.

매매 흐름 보호: log_rule_exit_journal 은 어떤 예외도 밖으로 내보내지 않고, DB 대기(acquire 포함)는 짧은 타임아웃으로 끊는다.
"""
import asyncio
import logging
from typing import Any, Dict, Optional

logger = logging.getLogger("common.rule_exit_journal")

RULE_EXIT_JOURNAL_DECISION = "RULE_EXIT_SELL"
RULE_EXIT_JOURNAL_SOURCE = "rule"
RULE_EXIT_KIND_STOP_LOSS = "손절"
RULE_EXIT_KIND_EOD_CUT = "마감 전 손실 정리"
INSERT_TIMEOUT_SEC = 2.0


def build_rule_exit_record(*, kind: str, symbol: str, name: Optional[str], strategy: Optional[str],
                           price: Any, qty: Any, pnl: Any, pnl_rate: Any = None) -> Dict[str, Any]:
    """순수 함수: 체결 값 -> trade_journal 행 값. 수량·체결가·pnl·strategy는 호출부 값을 그대로 쓴다."""
    reason = f"규칙 매도({kind}) 체결 {float(qty):,.0f}주 @ {float(price):,.0f}원"
    if pnl is not None:
        reason += f", 손익 {float(pnl):+,.0f}원"
    if pnl_rate is not None:
        reason += f" ({float(pnl_rate):+.1f}%)"
    return {
        "bot": "stock_trader",
        "symbol": str(symbol)[:15],
        "name": (str(name) if name else str(symbol))[:50],
        "action": "sell",
        "strategy": (strategy or "")[:50],
        "signal_reason": f"규칙 매도: {kind}",
        "jarvis_decision": RULE_EXIT_JOURNAL_DECISION,
        "jarvis_reason": reason[:300],
        "executed": True,
        "order_success": True,
        "price": float(price or 0),
        "qty": float(qty or 0),
        "source": RULE_EXIT_JOURNAL_SOURCE,
    }


async def log_rule_exit_journal(pool: Any, *, kind: str, symbol: str, name: Optional[str],
                                strategy: Optional[str], price: Any, qty: Any, pnl: Any,
                                pnl_rate: Any = None) -> bool:
    """규칙 매도 1건을 trade_journal에 INSERT. 성공 True, 건너뜀/실패 False. 예외는 절대 던지지 않는다."""
    try:
        if pool is None or not qty or float(qty) <= 0:
            return False
        rec = build_rule_exit_record(kind=kind, symbol=symbol, name=name, strategy=strategy,
                                     price=price, qty=qty, pnl=pnl, pnl_rate=pnl_rate)

        async def _insert():
            async with pool.acquire() as conn:
                await conn.execute("""
                    INSERT INTO trade_journal (bot,symbol,name,action,strategy,signal_reason,
                     jarvis_decision,jarvis_reason,executed,order_success,price,qty,source)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
                """, rec["bot"], rec["symbol"], rec["name"], rec["action"], rec["strategy"],
                    rec["signal_reason"], rec["jarvis_decision"], rec["jarvis_reason"],
                    rec["executed"], rec["order_success"], rec["price"], rec["qty"], rec["source"])

        await asyncio.wait_for(_insert(), timeout=INSERT_TIMEOUT_SEC)
        return True
    except asyncio.CancelledError:
        raise
    except Exception as e:  # 기록 실패는 매매 흐름에 영향을 주지 않는다
        try:
            logger.warning(f"규칙 매도 매매일지 기록 실패(무시) [{symbol}]: {type(e).__name__}")
        except Exception:
            pass
        return False
