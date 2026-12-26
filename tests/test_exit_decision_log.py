"""[AT] feat/exit-decision-log — 5~10% 익절 구간 자비스 판단 기록(관찰 전용) 테스트.

(a) common.exit_decision_log.build_record / log_exit_judgment: 정상 기록, 판단 실패 기록, 기록 예외 격리
(b) StockTrader._run_cycle: 기록이 실패(예외·타임아웃)해도 매도 흐름(HALF/ALL 주문)·HOLD가 그대로
(c) 기존 집계 미오염: 라벨/소스가 기존 집계 대상 값과 겹치지 않음
"""
import asyncio
import json
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from tests.test_stock_trader_buy_scan_stale_cash import main as st_main, _FakeRedisClient  # noqa: E402 (스텁)
from common import exit_decision_log as edl  # noqa: E402


class _Conn:
    def __init__(self, fail=None, hang=False):
        self.fail, self.hang, self.calls = fail, hang, []

    async def fetchval(self, query, *args):
        self.calls.append((query, args))
        if self.hang:
            await asyncio.sleep(60)
        if self.fail:
            raise self.fail
        return 77


class _Acq:
    def __init__(self, c): self.c = c
    async def __aenter__(self): return self.c
    async def __aexit__(self, *e): return False


class _Pool:
    def __init__(self, conn): self.conn = conn
    def acquire(self): return _Acq(self.conn)


KW = dict(symbol="005930", name="삼성전자", strategy="MA크로스", qty=10, avg_price=70000,
          cur_price=75000, pnl_rate=7.1)


class TestBuildRecord(unittest.TestCase):
    def rec(self, **o):
        base = dict(decision="HALF", reason="추세 약화", status="ok", call_error=None, qty=10,
                    avg_price=70000, cur_price=75000, pnl_rate=7.1)
        base.update(o)
        return edl.build_record(**base)

    def test_ok_labels(self):
        for d in ("HOLD", "HALF", "ALL"):
            r = self.rec(decision=d)
            self.assertEqual(r["decision"], f"EXIT_JUDGE_{d}")
            self.assertFalse(r["features"]["exit_judge"]["failed"])
            self.assertEqual(r["features"]["exit_judge"]["judge"], d)

    def test_failures_are_labelled_fail_with_reason(self):
        for kw, st in (({"status": "parse_fail", "decision": "HOLD"}, "parse_fail"),
                       ({"status": "error", "reason": "판단 오류: x"}, "error"),
                       ({"status": "no_data", "reason": "데이터 부족"}, "no_data"),
                       ({"call_error": "timeout", "status": None, "decision": "HOLD", "reason": ""}, "timeout"),
                       ({"call_error": "request_error", "status": None, "reason": ""}, "request_error")):
            r = self.rec(**kw)
            self.assertEqual(r["decision"], "EXIT_JUDGE_FAIL", kw)
            ej = r["features"]["exit_judge"]
            self.assertTrue(ej["failed"]); self.assertEqual(ej["status"], st)
            self.assertEqual(ej["effective_action"], "HOLD"); self.assertIsNone(ej["judge"])
            self.assertTrue(r["reason"])

    def test_legacy_response_without_status(self):
        self.assertEqual(self.rec(status=None, reason="판단 오류: boom")["decision"], "EXIT_JUDGE_FAIL")
        r = self.rec(status=None)
        self.assertEqual(r["decision"], "EXIT_JUDGE_HALF")
        self.assertTrue(r["features"]["exit_judge"]["status_inferred"])

    def test_invalid_decision_is_failure(self):
        self.assertEqual(self.rec(decision="MAYBE")["decision"], "EXIT_JUDGE_FAIL")

    def test_reason_truncated_and_fits_columns(self):
        r = self.rec(reason="가" * 1000)
        self.assertLessEqual(len(r["reason"]), edl.REASON_MAX)
        for lab in list(edl.DECISION_LABELS.values()) + [edl.EXIT_JUDGE_FAIL]:
            self.assertLessEqual(len(lab), 20)  # stark_decisions.decision VARCHAR(20)
        self.assertLessEqual(len(edl.EXIT_JUDGE_SOURCE), 20)


class TestLogExitJudgment(unittest.IsolatedAsyncioTestCase):
    async def test_normal_insert(self):
        c = _Conn()
        rid = await edl.log_exit_judgment(_Pool(c), decision="HALF", reason="추세 약화", status="ok", **KW)
        self.assertEqual(rid, 77)
        q, args = c.calls[0]
        self.assertTrue(q.lstrip().upper().startswith("INSERT INTO STARK_DECISIONS"))
        self.assertEqual(args[0], "005930"); self.assertEqual(args[2], "EXIT_JUDGE_HALF")
        self.assertEqual(args[3], "추세 약화"); self.assertEqual(args[5], "exit_judge")
        f = json.loads(args[8])["exit_judge"]
        self.assertEqual((f["pnl_rate"], f["avg_price"], f["cur_price"], f["qty"]), (7.1, 70000, 75000, 10))

    async def test_failure_is_recorded(self):
        c = _Conn()
        await edl.log_exit_judgment(_Pool(c), decision="HOLD", reason="", status=None,
                                    call_error="timeout", **KW)
        args = c.calls[0][1]
        self.assertEqual(args[2], "EXIT_JUDGE_FAIL")
        self.assertIn("timeout", args[3])

    async def test_db_exception_swallowed(self):
        self.assertIsNone(await edl.log_exit_judgment(
            _Pool(_Conn(fail=RuntimeError("db down"))), decision="HOLD", reason="x", status="ok", **KW))

    async def test_db_hang_times_out_and_returns_none(self):
        with patch.object(edl, "INSERT_TIMEOUT_SEC", 0.05):
            self.assertIsNone(await edl.log_exit_judgment(
                _Pool(_Conn(hang=True)), decision="HOLD", reason="x", status="ok", **KW))

    async def test_no_pool_returns_none(self):
        self.assertIsNone(await edl.log_exit_judgment(None, decision="HOLD", reason="x", status="ok", **KW))


class TestNoPollutionOfExistingAggregates(unittest.TestCase):
    def test_labels_do_not_collide_with_existing_filters(self):
        from tests.test_stoploss_text_from_config import _load_dashboard_main
        dm = _load_dashboard_main()
        labels = set(edl.DECISION_LABELS.values()) | {edl.EXIT_JUDGE_FAIL}
        existing = set(dm._ACTIONED_DECISIONS) | {"SKIP", "BUY", "SELL", "HOLD", "HALF", "ALL",
                                                 "EXECUTE_LATE_FILL_INCREMENT", "SIZE_REDUCED"}
        self.assertFalse(labels & existing)
        self.assertNotIn(edl.EXIT_JUDGE_SOURCE, ("ai", "rule", "execution_guard"))  # report/link 조회 source 밖

    def test_trade_journal_not_written(self):
        import pathlib
        src = pathlib.Path(edl.__file__).read_text(encoding="utf-8")
        code = "\n".join(l for l in src.splitlines() if not l.lstrip().startswith(("#",)))
        self.assertNotIn("INSERT INTO trade_journal", code)
        self.assertNotIn("UPDATE ", code.replace("INSERT", ""))

    def test_reason_has_no_gate_keywords_from_code(self):
        from tests.test_stoploss_text_from_config import _load_dashboard_main  # noqa: F401 (스텁)
        from dashboard.health_report import GATE_REASONS
        r = edl.build_record(decision="ALL", reason="추세 전환", status="ok", call_error=None,
                             qty=1, avg_price=1, cur_price=1, pnl_rate=6)
        blob = json.dumps(r, ensure_ascii=False)
        for g in GATE_REASONS:
            self.assertNotIn(g, blob)


class _Resp:
    def __init__(self, data): self._d = data
    async def json(self): return self._d


class _Session:
    def __init__(self, outcome): self.outcome = outcome
    async def __aenter__(self): return self
    async def __aexit__(self, *e): return False
    async def post(self, url, json=None, timeout=None):
        if isinstance(self.outcome, Exception):
            raise self.outcome
        return _Resp(self.outcome)


def _bot(sell_ok=True):
    bot = st_main.StockTrader()
    bot.strategies = {"MA크로스": {"is_active": True, "params": {"max_positions": 5}}}
    strat = MagicMock()
    strat.check_stop_loss.return_value = False
    strat.generate_signal.return_value = "HOLD"
    bot.build_strategy = MagicMock(return_value=strat)
    pos = {"symbol": "005930", "name": "삼성전자", "qty": 10, "sellable_qty": 10,
           "avg_price": 70000, "cur_price": 75000}  # +7.14% -> 5~10% 구간
    t = MagicMock()
    t.get_positions = AsyncMock(return_value=[pos])
    t.get_balance = AsyncMock(return_value={"cash": 1_000_000, "total": 5_000_000})
    t.get_current_price = AsyncMock(return_value=75000)
    t.get_market_warning = AsyncMock(return_value={"mrkt_warn_cls_code": "00"})
    t.sell = AsyncMock(return_value={"success": True, "filled_qty": 5, "avg_fill_price": 75000})
    bot.trader = t
    bot._sell_label_strategy = AsyncMock(return_value="MA크로스")
    bot._invalidate_position_cache = AsyncMock()
    return bot


class TestRunCycleRecording(unittest.IsolatedAsyncioTestCase):
    async def _run(self, outcome, log_mock):
        bot = _bot()
        self.bot = bot
        patches = [
            patch.object(st_main.db, "pool", object(), create=True),
            patch.object(st_main.db, "get_watchlist_symbols", AsyncMock(return_value=[])),
            patch.object(st_main.db, "insert_trade", AsyncMock()),
            patch.object(st_main.cache, "client", _FakeRedisClient()),
            patch("aiohttp.ClientSession", side_effect=lambda *a, **k: _Session(outcome)),
            patch.object(st_main, "log_exit_judgment", log_mock),
            patch("common.telegram.send_stock", AsyncMock(), create=True),
            patch("common.telegram.send_report", AsyncMock(), create=True),
        ]
        for p in patches:
            p.start(); self.addCleanup(p.stop)
        await bot._run_cycle()

    async def test_success_half_recorded_and_sold(self):
        log = AsyncMock(return_value=1)
        await self._run({"decision": "HALF", "reason": "약화", "status": "ok"}, log)
        kw = log.await_args.kwargs
        self.assertEqual((kw["symbol"], kw["decision"], kw["status"], kw["call_error"]), ("005930", "HALF", "ok", None))
        self.assertEqual((kw["qty"], kw["avg_price"], kw["cur_price"]), (10, 70000, 75000))
        self.assertAlmostEqual(kw["pnl_rate"], 7.142857, places=3)
        self.bot.trader.sell.assert_awaited_once()
        self.assertEqual(self.bot.trader.sell.await_args.args[2], 5)  # 기존 동작: HALF = qty//2

    async def test_hold_recorded_no_sell(self):
        log = AsyncMock(return_value=1)
        await self._run({"decision": "HOLD", "reason": "유지", "status": "ok"}, log)
        log.assert_awaited_once()
        self.bot.trader.sell.assert_not_awaited()

    async def test_timeout_recorded_as_failure_and_no_sell(self):
        log = AsyncMock(return_value=1)
        await self._run(asyncio.TimeoutError(), log)
        kw = log.await_args.kwargs
        self.assertEqual(kw["call_error"], "timeout"); self.assertEqual(kw["decision"], "HOLD")
        self.bot.trader.sell.assert_not_awaited()

    async def test_request_error_recorded(self):
        log = AsyncMock(return_value=1)
        await self._run(ConnectionError("down"), log)
        self.assertEqual(log.await_args.kwargs["call_error"], "request_error")
        self.bot.trader.sell.assert_not_awaited()

    async def test_log_exception_does_not_affect_trading(self):
        log = AsyncMock(side_effect=RuntimeError("log boom"))
        await self._run({"decision": "ALL", "reason": "소진", "status": "ok"}, log)
        self.bot.trader.sell.assert_awaited_once()
        self.assertEqual(self.bot.trader.sell.await_args.args[2], 10)  # 기존 동작: ALL = 전량

    async def test_cooldown_unchanged_one_record_per_call(self):
        log = AsyncMock(return_value=1)
        await self._run({"decision": "HOLD", "reason": "유지", "status": "ok"}, log)
        self.assertEqual(log.await_count, 1)


if __name__ == "__main__":
    unittest.main()
