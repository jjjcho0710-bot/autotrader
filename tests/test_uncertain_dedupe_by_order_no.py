"""[AT] fix/uncertain-dedupe-by-order-no 회귀 테스트.

배경: 11/9 006360 BUY 11주(11:02, 두 번째 주문)와 035420 BUY 1주(11:04)가 체결됐는데
trade_history에 없었다. common/uncertain_order_tracker._already_recorded가 같은 bot·종목·방향·
수량·당일 행(첫 매수 id474/id473)을 중복으로 오판해 INSERT를 건너뛴 것이 유력 원인.
이제 order_no가 있으면 주문번호로, 없으면 등록 시각 이후 생성 행만 중복으로 본다.
"""
import json
import sys
import time
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

# order_handler가 common.telegram을 지연 임포트하므로 aiohttp 대역을 둔다(test_buy_lock_chat_path.py와 동일).
try:
    import aiohttp  # noqa: F401
except ImportError:
    _stub = types.ModuleType("aiohttp")
    _stub.ClientSession = object
    _stub.TCPConnector = lambda *a, **kw: None
    _stub.ClientTimeout = lambda *a, **kw: None
    sys.modules["aiohttp"] = _stub

from common import uncertain_order_tracker as uot  # noqa: E402
from tests.test_uncertain_order_recheck import FakeRedis, _ctx  # noqa: E402


class SmartConn:
    """fetchval을 쿼리 종류별로 응답하고 호출 인자를 기록한다."""

    def __init__(self, audit_row=None, same_qty_row=None):
        self.audit_row = audit_row
        self.same_qty_row = same_qty_row
        self.fetch_calls = []
        self.inserted = []

    async def execute(self, query, *args):
        self.inserted.append(args)

    async def fetchval(self, query, *args):
        self.fetch_calls.append((query, args))
        if "reconcile_audit" in query:
            return self.audit_row
        return self.same_qty_row


class _Acq:
    def __init__(self, c):
        self.c = c

    async def __aenter__(self):
        return self.c

    async def __aexit__(self, *a):
        return False


class SmartPool:
    def __init__(self, **kw):
        self.conn = SmartConn(**kw)

    def acquire(self):
        return _Acq(self.conn)


async def _positions():
    return {"success": True, "data": [{"symbol": "006360", "qty": 11, "avg_price": 30850}]}


def _ctx_gs(order_no, elapsed=91):
    return _ctx(checkpoint_idx=1, elapsed=elapsed, qty=11, extra={
        "symbol": "006360", "name": "GS건설", "price": 30850, "order_no": order_no})


class TestDedupeByOrderNo(unittest.IsolatedAsyncioTestCase):
    async def _run(self, redis, pool):
        sent = []

        async def send(text):
            sent.append(text)

        journal = AsyncMock()
        await uot.poll_uncertain_orders_once(redis, pool, _positions, None, send, journal)
        return sent, journal

    async def test_same_day_same_qty_row_does_not_block_insert_when_order_no_differs(self):
        """11/9 시나리오: 같은 날 같은 수량 BUY 행(첫 주문)이 있어도 order_no가 다르면 INSERT한다."""
        redis = FakeRedis({"uncertain_order_pending:0000123": json.dumps(_ctx_gs("0000123"))})
        pool = SmartPool(audit_row=None, same_qty_row=474)  # 수량 비교 행은 있지만 이 주문과 무관
        with patch.object(uot, "_get_held_qty", new=AsyncMock(return_value=11.0)):
            sent, journal = await self._run(redis, pool)
        self.assertEqual(len(pool.conn.inserted), 1)
        self.assertEqual(pool.conn.inserted[0][2], "006360")
        self.assertEqual(pool.conn.inserted[0][3], "BUY")
        self.assertTrue(any("체결 확인(지연)" in t for t in sent))
        self.assertFalse(any("중복 방지" in t for t in sent))
        journal.assert_awaited()
        # 이 경로는 수량·날짜 기반 쿼리를 쓰지 않는다
        self.assertTrue(all("reconcile_audit" in q for q, _ in pool.conn.fetch_calls))

    async def test_insert_leaves_redis_marker_for_order_no(self):
        redis = FakeRedis({"uncertain_order_pending:0000123": json.dumps(_ctx_gs("0000123"))})
        pool = SmartPool()
        with patch.object(uot, "_get_held_qty", new=AsyncMock(return_value=11.0)):
            await self._run(redis, pool)
        self.assertIn(f"{uot.UNCERTAIN_RECORDED_KEY_PREFIX}0000123", redis.store)

    async def test_marker_for_same_order_no_skips_with_warning_and_telegram(self):
        redis = FakeRedis({
            "uncertain_order_pending:0000123": json.dumps(_ctx_gs("0000123")),
            f"{uot.UNCERTAIN_RECORDED_KEY_PREFIX}0000123": "1",
        })
        pool = SmartPool()
        with patch.object(uot, "_get_held_qty", new=AsyncMock(return_value=11.0)):
            with self.assertLogs("common.uncertain_order_tracker", level="WARNING") as lg:
                sent, journal = await self._run(redis, pool)
        self.assertEqual(pool.conn.inserted, [])
        self.assertEqual(len(sent), 1)
        self.assertIn("0000123", sent[0])
        joined = "\n".join(lg.output)
        self.assertIn("중복 방지로 skip", joined)
        self.assertIn("order_no=0000123", joined)
        self.assertNotIn("uncertain_order_pending:0000123", redis.store)

    async def test_reconcile_audit_odno_insert_row_is_duplicate_with_row_id(self):
        redis = FakeRedis({"uncertain_order_pending:0000123": json.dumps(_ctx_gs("0000123"))})
        pool = SmartPool(audit_row=555)
        with patch.object(uot, "_get_held_qty", new=AsyncMock(return_value=11.0)):
            with self.assertLogs("common.uncertain_order_tracker", level="WARNING") as lg:
                sent, _ = await self._run(redis, pool)
        self.assertEqual(pool.conn.inserted, [])
        self.assertIn("행 id=555", "\n".join(lg.output))
        self.assertIn("555", sent[0])
        like_arg = pool.conn.fetch_calls[0][1][0]
        self.assertIn("odno=0000123", like_arg)

    async def test_dup_telegram_once_per_symbol_per_day(self):
        redis = FakeRedis({
            "uncertain_order_pending:A1": json.dumps(_ctx_gs("A1")),
            "uncertain_order_pending:A2": json.dumps(_ctx_gs("A2")),
            f"{uot.UNCERTAIN_RECORDED_KEY_PREFIX}A1": "1",
            f"{uot.UNCERTAIN_RECORDED_KEY_PREFIX}A2": "1",
        })
        with patch.object(uot, "_get_held_qty", new=AsyncMock(return_value=11.0)):
            sent, _ = await self._run(redis, SmartPool())
        self.assertEqual(len(sent), 1)

    async def test_without_order_no_only_rows_created_after_registration_count(self):
        """order_no 없는 기존 경로: 쿼리가 등록 시각 이후(created_at) 조건을 쓰고 인자로 넘긴다."""
        redis = FakeRedis({"uncertain_order_pending:T1": json.dumps(_ctx_gs(None))})
        pool = SmartPool(same_qty_row=None)  # 등록 이후 행 없음 → 등록 전 같은 수량 행은 무시
        with patch.object(uot, "_get_held_qty", new=AsyncMock(return_value=11.0)):
            await self._run(redis, pool)
        self.assertEqual(len(pool.conn.inserted), 1)
        q, args = pool.conn.fetch_calls[0]
        self.assertIn("created_at >= to_timestamp", q)
        self.assertNotIn("DATE(ts", q)
        self.assertLess(time.time() - args[-1], 200)  # 등록 시각(약 91초 전)

    async def test_without_order_no_row_after_registration_is_duplicate(self):
        redis = FakeRedis({"uncertain_order_pending:T1": json.dumps(_ctx_gs(None))})
        pool = SmartPool(same_qty_row=700)
        with patch.object(uot, "_get_held_qty", new=AsyncMock(return_value=11.0)):
            sent, _ = await self._run(redis, pool)
        self.assertEqual(pool.conn.inserted, [])
        self.assertEqual(len(sent), 1)
        self.assertIn("700", sent[0])


class TestApprovedProposalDelayedBranchRegistersTracker(unittest.IsolatedAsyncioTestCase):
    async def test_proposal_uncertain_unknown_registers_tracker_with_order_no(self):
        """제안 승인 매수의 응답지연(uncertain) 분기가 unknown으로 끝나면 추적기에 등록된다."""
        from router.handlers import order_handler
        from stark import execution_guard

        execution_guard.reset_buy_lock()
        redis = FakeRedis({
            "proposal:latest": "006360",
            "proposal:006360": json.dumps(
                {"symbol": "006360", "name": "GS건설", "price": 30850, "qty": 11}),
        })
        # handle_proposal_response가 쓰는 redis 메서드 보강
        async def keys(pattern):
            return [k for k in redis.store if k.startswith("proposal:")]
        redis.keys = keys

        async def kis_order(symbol, price, qty, is_buy):
            return {"success": True, "fill_unconfirmed": True, "order_no": "0000777"}

        async def positions():
            return {"success": True, "data": [], "account": {"total_eval": 100_000_000}}

        async def noop(*a, **k):
            pass

        with patch("stark.execution_guard.asyncio.sleep", new=AsyncMock()), \
             patch.object(order_handler, "check_buy_position_limits", new=AsyncMock(return_value=None)):
            reply = await order_handler.handle_proposal_response(
                "사자", redis=redis, kis_order_fn=kis_order, log_journal_fn=noop,
                send_telegram_fn=noop, get_positions_fn=positions, pool=None,
            )
        self.assertIn("결과 불명", reply)
        key = f"{uot.UNCERTAIN_ORDER_KEY_PREFIX}0000777"
        self.assertIn(key, redis.store)
        ctx = json.loads(redis.store[key])
        self.assertEqual(ctx["symbol"], "006360")
        self.assertEqual(ctx["order_no"], "0000777")
        self.assertEqual(ctx["bot"], "stock_trader")


if __name__ == "__main__":
    unittest.main()
