"""[AT] fix/late-fill-journal-and-finalize-guard 테스트.

작업 1) 부분체결 후 추가 체결 증분이 trade_history뿐 아니라 trade_journal에도 1행 기록된다
        (jarvis_decision=EXECUTE_LATE_FILL_INCREMENT, source는 원 체결과 동일, 기존 INSERT 값 불변).
작업 2) stark.execution_guard._finalize_filled_order의 부가 후처리(텔레그램·메모리·매매일지·추적 등록·결정 연결)
        예외가 이후 흐름(상태 정리·결과 반환)을 막지 않고, 로그에 시크릿이 남지 않는다.
"""
import json
import logging
import sys
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

try:  # aiohttp 없는 환경(샌드박스)에서도 단독 실행되도록 common.telegram만 대역으로 대체
    import common.telegram  # noqa: F401
except ModuleNotFoundError:
    import types
    _tg = types.ModuleType("common.telegram")
    _tg.CHANNEL_SLIM = False
    sys.modules["common.telegram"] = _tg

from common import late_fill_tracker as lft  # noqa: E402
from stark import execution_guard as eg  # noqa: E402
from tests.test_late_fill_tracker import FakePool, FakeRedis, _frozen_market_open  # noqa: E402


def _ctx(**kw):
    c = {
        "order_no": "O1", "symbol": "012200", "side": "BUY", "bot": "stock_trader",
        "requested_qty": 100, "recorded_qty": 64, "strategy": "MA크로스", "price": 2690,
        "cost_basis_avg_price": None, "registered_at": 0.0, "post_close_check_done": False,
        "name": "계양전기", "journal_source": "auto",
    }
    c.update(kw)
    return c


class TestLateFillJournalIncrement(unittest.IsolatedAsyncioTestCase):
    async def _poll(self, ctx, filled=(76, 2689.0), journal=None):
        redis, pool = FakeRedis(), FakePool()
        redis.store["late_fill_pending:O1"] = json.dumps(ctx)

        async def get_filled(order_no, symbol, is_buy):
            return filled

        with _frozen_market_open():
            await lft.poll_late_fills_once(redis, pool, get_filled, AsyncMock(), journal)
        return redis, pool

    async def test_increment_writes_exactly_one_journal_row(self):
        journal = AsyncMock()
        _, pool = await self._poll(_ctx(), journal=journal)
        self.assertEqual(len(pool._conn.inserted), 1)  # trade_history 증분 INSERT 유지
        journal.assert_awaited_once()
        a, kw = journal.await_args
        # (bot, symbol, name, action, strategy, signal_reason, decision, reason, executed, order_success, price, qty)
        self.assertEqual(a[0], "stock_trader")
        self.assertEqual(a[1], "012200")
        self.assertEqual(a[2], "계양전기")
        self.assertEqual(a[3], "buy")
        self.assertEqual(a[4], "MA크로스")
        self.assertEqual(a[6], "EXECUTE_LATE_FILL_INCREMENT")
        self.assertNotIn("근거원칙", a[7])
        self.assertTrue(a[8] and a[9])
        self.assertEqual(a[10], 2689.0)
        self.assertEqual(a[11], 12.0)  # 증분만(76-64)
        self.assertEqual(kw["source"], "auto")
        self.assertLessEqual(len(lft.LATE_FILL_JOURNAL_DECISION), 40)

    async def test_source_follows_original_fill(self):
        journal = AsyncMock()
        await self._poll(_ctx(journal_source="chat", side="SELL", cost_basis_avg_price=2700.0), journal=journal)
        a, kw = journal.await_args
        self.assertEqual(a[3], "sell")
        self.assertEqual(kw["source"], "chat")

    async def test_no_increment_no_journal_row(self):
        journal = AsyncMock()
        await self._poll(_ctx(), filled=(64, 2690.0), journal=journal)
        journal.assert_not_awaited()

    async def test_no_journal_source_no_row(self):
        """원 체결을 journal에 기록하지 않는 경로(journal_source 없음)는 증분 행도 만들지 않는다."""
        journal = AsyncMock()
        await self._poll(_ctx(journal_source=None), journal=journal)
        journal.assert_not_awaited()

    async def test_journal_failure_does_not_block_flow(self):
        journal = AsyncMock(side_effect=RuntimeError("db down"))
        sent = []

        async def tg(t):
            sent.append(t)

        redis, pool = FakeRedis(), FakePool()
        redis.store["late_fill_pending:O1"] = json.dumps(_ctx())

        async def get_filled(*a):
            return 76, 2689.0

        with _frozen_market_open():
            await lft.poll_late_fills_once(redis, pool, get_filled, tg, journal)
        self.assertEqual(len(pool._conn.inserted), 1)
        self.assertTrue(sent)  # 알림 계속
        self.assertEqual(json.loads(redis.store["late_fill_pending:O1"])["recorded_qty"], 76)  # 추적 갱신 계속

    async def test_register_stores_name_and_source(self):
        redis = FakeRedis()
        await lft.register_partial_fill(
            redis, order_no="O9", symbol="012200", side="BUY", bot="stock_trader", requested_qty=10,
            recorded_qty=4, strategy="x", price=100, name="계양전기", journal_source="auto")
        ctx = json.loads(redis.store["late_fill_pending:O9"])
        self.assertEqual(ctx["name"], "계양전기")
        self.assertEqual(ctx["journal_source"], "auto")


class _Conn:
    def __init__(self):
        self.inserted = []

    async def execute(self, q, *a):
        if "trade_history" in q:  # watchlist 활성화 등 다른 쿼리는 제외
            self.inserted.append(a)


class _Acq:
    def __init__(self, c):
        self.c = c

    async def __aenter__(self):
        return self.c

    async def __aexit__(self, *e):
        return False


class _Pool:
    def __init__(self):
        self.c = _Conn()

    def acquire(self):
        return _Acq(self.c)


class _Redis(FakeRedis):
    def __init__(self):
        super().__init__()
        self.deleted = []

    async def delete(self, *keys):
        self.deleted.extend(keys)
        await super().delete(*keys)


class TestFinalizeGuard(unittest.IsolatedAsyncioTestCase):
    async def _run(self, *, tg=None, memory=None, journal=None, channel=None, invalidate=None,
                   reg_exc=None, link_exc=None, qty=34, requested=100, decision_id=7):
        pool, redis = _Pool(), _Redis()
        tg = tg or AsyncMock()
        memory = memory or AsyncMock()
        journal = journal or AsyncMock()
        patches = [patch.object(eg, "register_partial_fill", AsyncMock(side_effect=reg_exc)),
                   patch.object(eg, "link_fill", AsyncMock(side_effect=link_exc))]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        res = await eg._finalize_filled_order(
            symbol="012200", name="계양전기", bot="stock_trader", action="buy", action_kr="매수",
            price=2690.0, qty=qty, requested_qty=requested, strategy="MA크로스", reason="r",
            is_buy=True, is_small=True, reply="ok", pre_avg_price=None, pool=pool, redis=redis,
            send_telegram_fn=tg, log_journal_fn=journal, save_trade_memory_fn=memory,
            invalidate_cache_fn=invalidate, send_channel_fn=channel, order_no="O1",
            decision_id=decision_id)
        return res, pool, redis, journal, memory

    async def test_baseline_all_steps_run(self):
        res, pool, redis, journal, memory = await self._run()
        self.assertTrue(res["success"])
        self.assertEqual(len(pool.c.inserted), 1)
        memory.assert_awaited_once()
        journal.assert_awaited_once()
        self.assertIn("cache:positions:stock", redis.deleted)

    async def test_telegram_failure_does_not_block(self):
        res, pool, redis, journal, memory = await self._run(tg=AsyncMock(side_effect=RuntimeError("tg down")))
        self.assertTrue(res["success"])
        memory.assert_awaited_once()
        journal.assert_awaited_once()
        self.assertIn("cache:positions:stock", redis.deleted)

    async def test_memory_failure_does_not_block_journal(self):
        res, pool, redis, journal, memory = await self._run(memory=AsyncMock(side_effect=RuntimeError("mem")))
        self.assertTrue(res["success"])
        journal.assert_awaited_once()

    async def test_journal_failure_still_returns_result(self):
        res, *_ = await self._run(journal=AsyncMock(side_effect=RuntimeError("j")))
        self.assertTrue(res["success"])
        self.assertTrue(res["executed"])

    async def test_link_fill_and_register_failure_do_not_block(self):
        res, pool, redis, journal, memory = await self._run(
            reg_exc=RuntimeError("redis"), link_exc=RuntimeError("link"))
        self.assertTrue(res["success"])
        memory.assert_awaited_once()
        journal.assert_awaited_once()
        self.assertIn("cache:positions:stock", redis.deleted)

    async def test_register_receives_journal_name_and_source(self):
        patcher = patch.object(eg, "register_partial_fill", AsyncMock())
        reg = patcher.start()
        self.addCleanup(patcher.stop)
        with patch.object(eg, "link_fill", AsyncMock()):
            await eg._finalize_filled_order(
                symbol="012200", name="계양전기", bot="stock_trader", action="buy", action_kr="매수",
                price=2690.0, qty=34, requested_qty=100, strategy="s", reason="r", is_buy=True,
                is_small=True, reply="ok", pre_avg_price=None, pool=_Pool(), redis=_Redis(),
                send_telegram_fn=AsyncMock(), log_journal_fn=AsyncMock(), save_trade_memory_fn=None,
                invalidate_cache_fn=None, order_no="O1")
        kw = reg.await_args.kwargs
        self.assertEqual(kw["name"], "계양전기")
        self.assertEqual(kw["journal_source"], "auto")

    async def test_logs_do_not_leak_secrets(self):
        secret = "https://api.telegram.org/bot123456:AAABBBCCC-secret/sendMessage"
        with self.assertLogs("stark.execution_guard", level=logging.WARNING) as cm:
            await self._run(tg=AsyncMock(side_effect=RuntimeError(f"fail {secret}")))
        text = "\n".join(cm.output)
        self.assertNotIn("AAABBBCCC", text)
        self.assertNotIn("123456:", text)
        self.assertIn("RuntimeError", text)

    def test_safe_exc_text_masks(self):
        out = eg._safe_exc_text(ValueError("x bot999:ZZZ_yy-1 y https://h.example/p?t=1"))
        self.assertNotIn("ZZZ", out)
        self.assertNotIn("h.example", out)


if __name__ == "__main__":
    unittest.main()
