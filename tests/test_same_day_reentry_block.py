"""[AT] feat/same-day-reentry-block 테스트.

오늘(KST) 같은 bot·종목 SELL이 trade_history에 있으면 BUY를 차단한다(전략명 무관).
신호(execute)·채팅(buy_gate)·제안승인(handle_proposal_response) 세 경로가 모두
check_buy_position_limits를 지나므로 이 한 곳에서 막힌다. 조회 실패는 fail-open(+경고).
"""
import json
import os
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

try:
    import aiohttp  # noqa: F401
except ImportError:
    _stub = types.ModuleType("aiohttp")
    _stub.ClientSession = object
    _stub.TCPConnector = lambda *a, **kw: None
    _stub.ClientTimeout = lambda *a, **kw: None
    sys.modules["aiohttp"] = _stub

from dashboard import health_report  # noqa: E402
from router.handlers import order_handler  # noqa: E402
from stark import execution_guard  # noqa: E402
from tests.test_execution_guard import FakePool, FakeRedis, make_decision, make_signal  # noqa: E402


def sold_pool(sold=True, raise_on_sell_query=False):
    pool = FakePool()
    conn = pool._conn
    orig = conn.fetchval
    conn.sell_queries = []

    async def fetchval(query, *args):
        if "side='SELL'" in query:
            conn.sell_queries.append((query, args))
            if raise_on_sell_query:
                raise RuntimeError("DB down")
            return 1 if sold else None
        return await orig(query, *args)

    conn.fetchval = fetchval
    return pool


async def ok_positions():
    return {"success": True, "data": []}


async def ok_warning(symbol):
    return {"mrkt_warn_cls_code": "00", "vi_cls_code": "N"}


class TestCheckBuyPositionLimits(unittest.IsolatedAsyncioTestCase):
    async def test_blocks_when_sold_today_regardless_of_strategy(self):
        pool = sold_pool(True)
        res = await execution_guard.check_buy_position_limits(
            "006360", 30850, pool=pool, redis=FakeRedis(), bot="stock_trader",
            get_positions_fn=ok_positions)
        self.assertEqual(res["blocked"], "reentry_same_day")
        q, args = pool._conn.sell_queries[0]
        self.assertNotIn("strategy", q)  # 전략명 무관
        self.assertIn("Asia/Seoul", q)   # 당일 = KST
        self.assertEqual(args, ("stock_trader", "006360"))

    async def test_passes_when_no_sell_today(self):
        res = await execution_guard.check_buy_position_limits(
            "006360", 30850, pool=sold_pool(False), redis=FakeRedis(), bot="stock_trader",
            get_positions_fn=ok_positions)
        self.assertIsNone(res)

    async def test_query_failure_is_fail_open_with_warning(self):
        with self.assertLogs("stark.execution_guard", level="WARNING") as lg:
            res = await execution_guard.check_buy_position_limits(
                "006360", 30850, pool=sold_pool(raise_on_sell_query=True), redis=FakeRedis(),
                bot="stock_trader", get_positions_fn=ok_positions)
        self.assertIsNone(res)
        self.assertIn("fail-open", "\n".join(lg.output))

    async def test_env_false_disables_block(self):
        with patch.dict(os.environ, {"REENTRY_SAME_DAY_BLOCK": "false"}):
            res = await execution_guard.check_buy_position_limits(
                "006360", 30850, pool=sold_pool(True), redis=FakeRedis(), bot="stock_trader",
                get_positions_fn=ok_positions)
        self.assertIsNone(res)

    async def test_env_default_is_enabled(self):
        env = {k: v for k, v in os.environ.items() if k != "REENTRY_SAME_DAY_BLOCK"}
        with patch.dict(os.environ, env, clear=True):
            self.assertTrue(execution_guard.reentry_block_enabled())

    async def test_telegram_once_per_symbol_per_day(self):
        sent, redis = [], FakeRedis()

        async def tg(text):
            sent.append(text)

        for _ in range(3):
            await execution_guard.check_buy_position_limits(
                "006360", 30850, pool=sold_pool(True), redis=redis, bot="stock_trader",
                get_positions_fn=ok_positions, send_telegram_fn=tg, name="GS건설")
        self.assertEqual(len(sent), 1)
        self.assertIn("reentry_same_day", sent[0])
        await execution_guard.check_buy_position_limits(
            "035420", 190000, pool=sold_pool(True), redis=redis, bot="stock_trader",
            get_positions_fn=ok_positions, send_telegram_fn=tg, name="NAVER")
        self.assertEqual(len(sent), 2)  # 다른 종목은 별도 1회


class TestExecutePath(unittest.IsolatedAsyncioTestCase):
    async def test_signal_buy_blocked_and_logged_as_skip_once(self):
        pool = sold_pool(True)
        redis = FakeRedis()
        sent, journaled, orders = [], [], []

        async def kis_order(*a):
            orders.append(a)
            return {"success": True}

        async def tg(text):
            sent.append(text)

        async def jr(*a, **k):
            journaled.append(a)

        async def noop(*a, **k):
            pass

        async def name(s):
            return "GS건설"

        res = await execution_guard.execute(
            make_signal(symbol="006360"), make_decision(), pool=pool, redis=redis,
            kis_order_fn=kis_order, send_telegram_fn=tg, log_journal_fn=jr,
            save_trade_memory_fn=noop, code_to_name_fn=name, get_positions_fn=ok_positions)
        self.assertEqual(res["blocked"], "reentry_same_day")
        self.assertEqual(orders, [])
        # stark_decisions SKIP 1건(헬스리포트 c 집계 대상), 저널 SKIP 1건
        self.assertEqual(len(pool._conn.decisions), 1)
        self.assertIn("reentry_same_day", str(pool._conn.decisions[0]))
        self.assertEqual(len(journaled), 1)
        self.assertEqual(journaled[0][6], "SKIP")
        self.assertEqual(len(sent), 1)


class TestChatAndProposalPaths(unittest.IsolatedAsyncioTestCase):
    async def test_buy_gate_blocks_chat_buy(self):
        res = await execution_guard.buy_gate(
            "006360", 30850, pool=sold_pool(True), redis=FakeRedis(),
            get_positions_fn=ok_positions, get_market_warning_fn=ok_warning)
        self.assertEqual(res["blocked"], "reentry_same_day")

    async def test_proposal_approval_blocked(self):
        redis = FakeRedis({
            "proposal:latest": "006360",
            "proposal:006360": json.dumps({"symbol": "006360", "name": "GS건설", "price": 30850, "qty": 11}),
        })
        orders, sent = [], []

        async def keys(pattern="*"):
            return [k for k in redis.store if k.startswith("proposal:")]
        redis.keys = keys

        async def kis_order(*a):
            orders.append(a)
            return {"success": True}

        async def tg(text, **kw):
            sent.append(text)

        async def noop(*a, **k):
            pass

        reply = await order_handler.handle_proposal_response(
            "사자", redis=redis, kis_order_fn=kis_order, log_journal_fn=noop,
            send_telegram_fn=tg, get_positions_fn=ok_positions, pool=sold_pool(True))
        self.assertIn("reentry_same_day", reply)
        self.assertEqual(orders, [])
        self.assertEqual(len(sent), 1)

    async def test_sell_is_never_blocked(self):
        # 재진입 차단은 매수 전용 함수에서만 동작한다 — SELL 경로는 check_buy_position_limits를 안 탄다
        res = await execution_guard.precheck("006360", "sell", "stock_trader", pool=sold_pool(True), redis=FakeRedis())
        self.assertIsNone(res)


class TestHealthReportCounts(unittest.TestCase):
    def test_gate_reasons_include_reentry(self):
        self.assertIn("reentry_same_day", health_report.GATE_REASONS)


if __name__ == "__main__":
    unittest.main()
