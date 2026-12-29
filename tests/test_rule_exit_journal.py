"""[AT] fix/rule-exit-journal — 손절·마감 전 손실 정리 체결의 trade_journal 1행 기록과 소비처 제외 필터."""
import asyncio
import re
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, patch

REPO_ROOT = Path(__file__).resolve().parent.parent
for p in (REPO_ROOT, REPO_ROOT / "stock_trader"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from tests import test_stock_trader_stop_loss  # noqa: F401,E402  (의존성 스텁)
from tests.test_stock_trader_stop_loss_safety import _BaseCycleTest, _make_bot, _make_position, main  # noqa: E402
from tests.test_surge_block_eod_cut import TestEodLossCut, _pos  # noqa: E402
from common import rule_exit_journal as rej  # noqa: E402

KST = timezone(timedelta(hours=9))


class _Conn:
    def __init__(self, pool):
        self.pool = pool

    async def execute(self, q, *a):
        if self.pool.fail:
            raise RuntimeError("journal db down")
        if self.pool.hang:
            await asyncio.sleep(60)
        self.pool.rows.append((q, a))


class _Acq:
    def __init__(self, pool):
        self.pool = pool

    async def __aenter__(self):
        return _Conn(self.pool)

    async def __aexit__(self, *e):
        return False


class JournalPool:
    def __init__(self, fail=False, hang=False):
        self.rows, self.fail, self.hang = [], fail, hang

    def acquire(self):
        return _Acq(self)


# INSERT 인자 순서: bot,symbol,name,action,strategy,signal_reason,jarvis_decision,jarvis_reason,executed,order_success,price,qty,source
I_DEC, I_PRICE, I_QTY, I_STRAT, I_ACTION, I_SYM, I_SRC, I_REASON = 6, 10, 11, 4, 3, 1, 12, 7


class TestBuildRecord(unittest.TestCase):
    def test_label_rules(self):
        d = rej.RULE_EXIT_JOURNAL_DECISION
        self.assertEqual(d, "RULE_EXIT_SELL")
        self.assertLessEqual(len(d), 40)
        self.assertFalse(d.startswith("EXECUTE"))
        # 매수 적중/사람 개입 분류에 섞이지 않는다
        src = (REPO_ROOT / "dashboard" / "main.py").read_text(encoding="utf-8")
        m = re.search(r"_HUMAN_BUY_DECISIONS = \((.*?)\)\n_STARK_BUY_DECISIONS = \((.*?)\)", src, re.S)
        self.assertNotIn(d, m.group(1))
        self.assertNotIn(d, m.group(2))

    def test_record_values_and_no_pollution_text(self):
        r = rej.build_rule_exit_record(kind="손절", symbol="005930", name="삼성전자", strategy="MA크로스_손절",
                                       price=59500.0, qty=10, pnl=-105000, pnl_rate=-15.0)
        self.assertEqual((r["action"], r["executed"], r["order_success"], r["source"]), ("sell", True, True, "rule"))
        self.assertLessEqual(len(r["source"]), 10)
        self.assertEqual((r["price"], r["qty"], r["strategy"]), (59500.0, 10.0, "MA크로스_손절"))
        self.assertNotIn("근거원칙", r["jarvis_reason"])
        for gate in ("momentum_gate", "surge_block", "single_stock_cap"):
            self.assertNotIn(gate, r["jarvis_reason"] + r["signal_reason"])

    def test_health_gate_names_not_in_record(self):
        from dashboard.health_report import GATE_REASONS
        r = rej.build_rule_exit_record(kind="마감 전 손실 정리", symbol="1", name=None, strategy="마감전손실정리",
                                       price=1, qty=1, pnl=0)
        txt = (r["jarvis_reason"] + r["signal_reason"]).lower()
        for g in GATE_REASONS:
            self.assertNotIn(str(g).lower(), txt)


class TestLogFunction(unittest.IsolatedAsyncioTestCase):
    async def test_inserts_one_row(self):
        pool = JournalPool()
        ok = await rej.log_rule_exit_journal(pool, kind="손절", symbol="005930", name="n", strategy="s_손절",
                                             price=100, qty=3, pnl=-5)
        self.assertTrue(ok)
        self.assertEqual(len(pool.rows), 1)

    async def test_never_raises(self):
        self.assertFalse(await rej.log_rule_exit_journal(JournalPool(fail=True), kind="손절", symbol="1", name="n",
                                                         strategy="s", price=1, qty=1, pnl=0))
        self.assertFalse(await rej.log_rule_exit_journal(None, kind="손절", symbol="1", name="n",
                                                         strategy="s", price=1, qty=1, pnl=0))
        self.assertFalse(await rej.log_rule_exit_journal(JournalPool(), kind="손절", symbol="1", name="n",
                                                         strategy="s", price=1, qty=0, pnl=0))   # 0주는 기록 안 함
        self.assertFalse(await rej.log_rule_exit_journal(JournalPool(), kind="손절", symbol="1", name="n",
                                                         strategy="s", price="x", qty=1, pnl=0))   # 값 오류도 삼킴

    async def test_hang_is_cut_by_timeout(self):
        with patch.object(rej, "INSERT_TIMEOUT_SEC", 0.05):
            t0 = asyncio.get_event_loop().time()
            ok = await rej.log_rule_exit_journal(JournalPool(hang=True), kind="손절", symbol="1", name="n",
                                                 strategy="s", price=1, qty=1, pnl=0)
            self.assertFalse(ok)
            self.assertLess(asyncio.get_event_loop().time() - t0, 1.0)


class TestStopLossJournal(_BaseCycleTest):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.jpool = JournalPool()
        p = patch.object(main.db, "pool", self.jpool, create=True)
        p.start()
        self.addCleanup(p.stop)

    async def test_full_fill_writes_one_row_with_fill_values(self):
        bot = _make_bot(_make_position(qty=10))
        bot.trader.sell = AsyncMock(return_value={"success": True, "filled_qty": 10, "avg_fill_price": 59500.0,
                                                  "order_no": "1"})
        await bot._run_cycle()
        main.db.insert_trade.assert_awaited_once()
        self.assertEqual(len(self.jpool.rows), 1)
        a = self.jpool.rows[0][1]
        self.assertEqual(a[I_DEC], "RULE_EXIT_SELL")
        self.assertEqual((a[I_ACTION], a[I_SYM], a[I_SRC]), ("sell", "005930", "rule"))
        self.assertEqual((a[I_PRICE], a[I_QTY]), (59500.0, 10.0))
        kw = main.db.insert_trade.await_args.kwargs
        self.assertEqual(a[I_STRAT], kw["strategy"])
        self.assertTrue(a[I_STRAT].endswith("_손절"))
        self.assertIn(f"{kw['pnl']:+,}", a[I_REASON])
        self.assertNotIn("005930", bot.positions)

    async def test_partial_fill_records_filled_qty_only_and_retry_flow_unchanged(self):
        bot = _make_bot(_make_position(qty=10))
        bot.trader.sell = AsyncMock(return_value={"success": True, "filled_qty": 4, "order_no": "9"})
        with patch.object(main, "register_partial_fill", AsyncMock()) as reg:
            await bot._run_cycle()
        self.assertEqual(len(self.jpool.rows), 1)
        self.assertEqual(self.jpool.rows[0][1][I_QTY], 4.0)
        self.assertEqual(bot.positions["005930"]["qty"], 6)
        reg.assert_awaited_once()
        self.assertNotIn("journal_source", reg.await_args.kwargs)   # 증분은 journal에 안 남는다(중복 방지)

    async def test_journal_failure_does_not_affect_sell_flow(self):
        self.jpool.fail = True
        bot = _make_bot(_make_position(qty=10))
        bot.trader.sell = AsyncMock(return_value={"success": True, "filled_qty": 10, "order_no": "1"})
        await bot._run_cycle()
        main.db.insert_trade.assert_awaited_once()
        self.assertNotIn("005930", bot.positions)
        self.assertNotIn("sell_fail_suppress:005930", self.fake_redis.store)
        import common.telegram as tg
        tg.send_stock.assert_awaited()          # 손절 체결 알림은 그대로 나간다

    async def test_journal_exception_escaping_would_not_trigger_sell_failure_path(self):
        with patch.object(main, "log_rule_exit_journal", AsyncMock(return_value=False)):
            bot = _make_bot(_make_position(qty=10))
            bot.trader.sell = AsyncMock(return_value={"success": True, "filled_qty": 10})
            await bot._run_cycle()
        self.assertNotIn("sell_fail_suppress:005930", self.fake_redis.store)

    async def test_no_journal_when_insert_trade_fails_or_pending_or_sell_fails(self):
        for res in ({"success": False, "error": "잔고가 부족합니다"}, {"pending": True, "success": False}):
            self.jpool.rows.clear()
            bot = _make_bot(_make_position(qty=10))
            bot.trader.sell = AsyncMock(return_value=res)
            await bot._run_cycle()
            self.assertEqual(self.jpool.rows, [])
        # insert_trade 실패 -> journal 미기록
        self.jpool.rows.clear()
        bot = _make_bot(_make_position(qty=10))
        bot.trader.sell = AsyncMock(return_value={"success": True, "filled_qty": 10})
        main.db.insert_trade.side_effect = RuntimeError("db")
        await bot._run_cycle()
        self.assertEqual(self.jpool.rows, [])

    async def test_no_journal_for_other_exit_paths(self):
        """절반확정·트레일링 등 다른 경로는 이번에 기록하지 않는다."""
        pos = _make_position(qty=10)
        pos.update(avg_price=10000, cur_price=11500)   # +15% -> 절반확정 경로
        bot = _make_bot(pos)
        bot.trader.sell = AsyncMock(return_value={"success": True, "filled_qty": 5})
        await bot._run_cycle()
        self.assertEqual(self.jpool.rows, [])


class TestEodCutJournal(unittest.IsolatedAsyncioTestCase):
    """기존 EOD 테스트 하네스(_bot/_run)를 상속 없이 재사용한다(부모 테스트 중복 실행 방지)."""
    NOW = TestEodLossCut.NOW
    BOUGHT_TODAY = TestEodLossCut.BOUGHT_TODAY
    _bot = TestEodLossCut._bot
    _run = TestEodLossCut._run
    _pos_loss = staticmethod(lambda cur=9700: _pos(cur=cur))

    async def test_eod_cut_writes_one_row_with_label(self):
        bot = self._bot([self._pos_loss()], self.BOUGHT_TODAY,
                        {"success": True, "order_no": "1", "filled_qty": 10, "avg_fill_price": 9700.0})
        jp = JournalPool()
        # journal 기록은 log_rule_exit_journal이 받은 pool로 간다 -> 호출을 가로채 값만 검증
        calls = []

        async def fake_log(pool, **kw):
            calls.append(kw)
            return await rej.log_rule_exit_journal(jp, **kw)
        with patch.object(st_main(), "log_rule_exit_journal", fake_log):
            await self._run(bot)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]["kind"], rej.RULE_EXIT_KIND_EOD_CUT)
        a = jp.rows[0][1]
        self.assertEqual((a[I_DEC], a[I_STRAT], a[I_QTY], a[I_PRICE]), ("RULE_EXIT_SELL", "마감전손실정리", 10.0, 9700.0))
        self.assertEqual(self.insert.await_args.kwargs["quantity"], 10)

    async def test_eod_cut_journal_failure_keeps_flow(self):
        bot = self._bot([self._pos_loss()], self.BOUGHT_TODAY,
                        {"success": True, "order_no": "1", "filled_qty": 10, "avg_fill_price": 9700.0})
        await self._run(bot)          # 기존 하네스의 db.pool은 execute 없음 -> 기록 실패가 삼켜진다
        self.insert.assert_awaited_once()
        self.sent.assert_awaited()
        self.assertNotIn("005930", bot.positions)

    async def test_eod_cut_no_journal_when_not_sold(self):
        bot = self._bot([self._pos_loss(cur=9701)], self.BOUGHT_TODAY)
        calls = AsyncMock()
        with patch.object(st_main(), "log_rule_exit_journal", calls):
            await self._run(bot)
        calls.assert_not_awaited()


def st_main():
    return main


class TestConsumersExcludeRuleExit(unittest.TestCase):
    """trade_journal을 jarvis_decision 필터 없이 읽는 소비처 전부가 RULE_EXIT_SELL을 제외한다."""
    EXCL = "jarvis_decision IS DISTINCT FROM 'RULE_EXIT_SELL'"

    def _queries(self, rel):
        src = (REPO_ROOT / rel).read_text(encoding="utf-8")
        out = []
        for m in re.finditer(r"FROM trade_journal", src):
            end = src.find('"""', m.end())
            out.append(src[m.start():end])
        return out

    def test_dashboard_main_all_selects_excluded(self):
        qs = self._queries("dashboard/main.py")
        # _score_journal(2)·복기·주간학습(3: 통계·SKIP반복·...)·일일요약·주간복습·training·review/run·journal·self_history
        self.assertEqual(len(qs), 11)
        skip_only = 0
        for q in qs:
            if self.EXCL in q:
                continue
            # 이미 jarvis_decision='SKIP'만 고르는 쿼리는 RULE_EXIT_SELL이 자연히 제외된다
            self.assertIn("jarvis_decision='SKIP' AND eval_pnl_rate >= $1", q, q[:120])
            skip_only += 1
        self.assertEqual(skip_only, 1)

    def test_context_collector_self_history_excluded(self):
        qs = self._queries("stark/context_collector.py")
        self.assertEqual(len(qs), 1)
        self.assertIn(self.EXCL, qs[0])

    def test_unaffected_consumers_documented(self):
        """health_report(buy·게이트명 ILIKE)·decision_outcome_report(특정 라벨·buy)는 영향 없음 — 쿼리 형태가 바뀌면 재검토."""
        hr = (REPO_ROOT / "dashboard/health_report.py").read_text(encoding="utf-8")
        self.assertIn("action IN ('buy', 'BUY')", hr)
        sc = (REPO_ROOT / "scripts/decision_outcome_report.py").read_text(encoding="utf-8")
        self.assertIn("jarvis_decision = 'EXECUTE_UNCERTAIN_FILLED_LATE' AND action = 'buy'", sc)

    def test_constant_matches_filter_literal(self):
        self.assertEqual(self.EXCL, f"jarvis_decision IS DISTINCT FROM '{rej.RULE_EXIT_JOURNAL_DECISION}'")

    def test_only_two_call_sites_in_stock_trader(self):
        src = (REPO_ROOT / "stock_trader/main.py").read_text(encoding="utf-8")
        self.assertEqual(src.count("await log_rule_exit_journal("), 2)

    def test_dockerfile_stock_copies_common(self):
        df = (REPO_ROOT / "Dockerfile.stock").read_text(encoding="utf-8")
        self.assertIn("common", df)


if __name__ == "__main__":
    unittest.main()
