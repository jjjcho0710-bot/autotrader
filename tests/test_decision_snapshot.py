"""
tests/test_decision_snapshot.py - [AT] feat/decision-feature-snapshot (3층-a: 저장만)

검증: 저장 항목 존재(가격·가격대·전략·수량·시장지수·KST 시각), 값 없음 처리(null + missing 사유),
AI 결정 행 id 반환(decision_id) 후 보호규칙/사이징/체결 결과 병합(surge_diag 포함),
저장 실패가 매매 결과에 영향 없음, 가격대 경계, 기존 shadow 키 보존.
"""
import json
import os
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

from common import protective_rules as pr
from stark import decision_engine, decision_snapshot as ds, execution_guard as eg
from tests.test_decision_engine import FakePool as DecisionPool, make_signal as de_signal
from tests.test_execution_guard import FakePool, FakeRedis, make_decision, make_signal
from tests.test_single_stock_cap import _positions_fn

KST = timezone(timedelta(hours=9))
NOW = datetime(2026, 12, 24, 11, 3, 0, tzinfo=KST)
SHADOW = {"kst_time": "11:03", "kst_hour_band": "11:00-11:59", "kospi_rate": -0.45,
          "kosdaq_rate": 0.8, "realized_pnl_today": 0}


class TestPriceBand(unittest.TestCase):
    def test_boundaries(self):
        self.assertEqual(ds.price_band(4999), "lt_5000")
        self.assertEqual(ds.price_band(5000), "5000_20000")
        self.assertEqual(ds.price_band(19999), "5000_20000")
        self.assertEqual(ds.price_band(20000), "gte_20000")

    def test_missing_values(self):
        for v in (None, 0, -1, "x"):
            self.assertIsNone(ds.price_band(v))


class TestBuildSnapshot(unittest.TestCase):
    def _signal(self, **kw):
        s = {"symbol": "005930", "action": "buy", "price": 3015, "qty": 115, "strategy": "MA크로스",
             "base_amount": 346000.0}
        s.update(kw)
        return s

    def test_items_present_and_shadow_keys_kept(self):
        snap = ds.build_snapshot(self._signal(), SHADOW, now=NOW)
        self.assertEqual(snap["price"], 3015.0)
        self.assertEqual(snap["price_band"], "lt_5000")
        self.assertEqual(snap["strategy"], "MA크로스")
        self.assertEqual(snap["qty_requested"], 115)
        self.assertEqual(snap["decided_at_kst"], "2026-12-24T11:03:00+09:00")
        self.assertEqual((snap["kospi_rate"], snap["kosdaq_rate"]), (-0.45, 0.8))
        self.assertEqual(snap["kst_hour_band"], "11:00-11:59")   # 기존 shadow 키 유지
        self.assertEqual(snap["missing"], {})

    def test_missing_shadow_gives_null_and_reason(self):
        snap = ds.build_snapshot(self._signal(), None, now=NOW)
        self.assertIsNone(snap["kospi_rate"])
        self.assertEqual(snap["missing"]["kospi_rate"], "shadow_unavailable")
        self.assertEqual(snap["missing"]["kosdaq_rate"], "shadow_unavailable")

    def test_partial_shadow_reasons(self):
        snap = ds.build_snapshot(self._signal(), dict(SHADOW, kospi_rate=None, realized_pnl_today=None), now=NOW)
        self.assertEqual(snap["missing"], {"kospi_rate": "index_unavailable", "realized_pnl_today": "pnl_unavailable"})

    def test_missing_price_and_strategy(self):
        snap = ds.build_snapshot(self._signal(price=None, strategy=""), SHADOW, now=NOW)
        self.assertIsNone(snap["price"])
        self.assertIsNone(snap["price_band"])
        self.assertEqual(snap["missing"]["price"], "price_missing")
        self.assertEqual(snap["missing"]["strategy"], "strategy_missing")

    def test_sell_has_no_shadow_missing(self):
        snap = ds.build_snapshot(self._signal(action="sell"), None, now=NOW)
        self.assertNotIn("kospi_rate", snap["missing"])

    def test_never_raises(self):
        self.assertEqual(ds.build_snapshot(None, SHADOW), dict(SHADOW))  # signal이 None이어도 shadow 그대로


class TestOutcomePatch(unittest.TestCase):
    def _sig(self, diag=True):
        feats = ds.build_snapshot({"action": "buy", "price": 3015, "qty": 115, "strategy": "MA크로스"}, SHADOW, now=NOW)
        if diag:
            feats["surge_diag"] = {"pct5": 19.6, "pct1": 1.9, "source": "kis", "reason": "ok", "cache": True}
        return {"action": "buy", "qty": 57, "qty_requested": 115, "strategy_mult": 0.5,
                "qty_before_strategy_mult": 115, "base_amount": 346000.0, "shadow_features": feats}

    def test_blocked_by_surge(self):
        res = {"success": True, "executed": False, "skipped": True, "blocked": "surge_block", "reason": "surge_block: ..."}
        p = ds.build_outcome_patch(self._sig(), {"verdict": "EXECUTE_SMALL", "is_small": True, "confidence": 0.65}, res)
        self.assertEqual((p["pct5"], p["pct1"]), (19.6, 1.9))
        self.assertEqual(p["surge"], {"source": "kis", "reason": "ok", "cache": True})
        self.assertEqual(p["protection"], {"evaluated": True, "passed": False, "blocked": "surge_block",
                                           "reason": "surge_block: ..."})
        self.assertEqual(p["sizing"]["strategy_mult"], 0.5)
        self.assertEqual(p["sizing"]["final_qty"], 57)
        self.assertEqual(p["sizing"]["qty_requested"], 115)
        self.assertFalse(p["outcome"]["executed"])
        self.assertEqual(p["confidence"], 0.65)

    def test_executed_passed(self):
        p = ds.build_outcome_patch(self._sig(), {"verdict": "EXECUTE"}, {"success": True, "executed": True})
        self.assertTrue(p["outcome"]["executed"])
        self.assertTrue(p["protection"]["passed"])

    def test_ai_skip_has_null_pct_with_reason(self):
        p = ds.build_outcome_patch(self._sig(diag=False), {"verdict": "SKIP"}, None)
        self.assertIsNone(p["pct5"])
        self.assertIsNone(p["surge"])
        self.assertEqual(p["missing"]["pct5"], "ai_skip_guard_not_run")
        self.assertEqual(p["protection"]["evaluated"], False)

    def test_guard_not_reached_reason(self):
        p = ds.build_outcome_patch(self._sig(diag=False), {}, {"executed": False, "blocked": "max_positions_limit"})
        self.assertEqual(p["missing"]["pct5"], "guard_not_reached:max_positions_limit")

    def test_data_unavailable_marks_pct_missing(self):
        sig = self._sig()
        sig["shadow_features"]["surge_diag"] = {"pct5": None, "pct1": None, "source": "none", "reason": "timeout", "cache": False}
        p = ds.build_outcome_patch(sig, {}, {"blocked": "surge_data_unavailable", "executed": False})
        self.assertIsNone(p["pct5"])
        self.assertEqual(p["missing"]["pct5"], "surge_timeout")


class _RecConn:
    def __init__(self, fail=False):
        self.calls, self.fail = [], fail

    async def execute(self, q, *a):
        if self.fail:
            raise RuntimeError("db down")
        self.calls.append((q, a))


class _RecPool:
    def __init__(self, fail=False):
        self.conn = _RecConn(fail)

    def acquire(self):
        pool = self

        class C:
            async def __aenter__(s):
                return pool.conn

            async def __aexit__(s, *a):
                return False
        return C()


class TestMergeAndFinalize(unittest.IsolatedAsyncioTestCase):
    async def test_merge_uses_jsonb_concat_on_id(self):
        pool = _RecPool()
        ok = await ds.merge_decision_features(pool, 77, {"pct5": 3.0})
        self.assertTrue(ok)
        q, args = pool.conn.calls[0]
        self.assertIn("features_json", q)
        self.assertIn("||", q)
        self.assertEqual(args[0], 77)
        self.assertEqual(json.loads(args[1]), {"pct5": 3.0})

    async def test_merge_failure_returns_false_not_raise(self):
        self.assertFalse(await ds.merge_decision_features(_RecPool(fail=True), 1, {"a": 1}))

    async def test_merge_skips_without_id_pool_or_patch(self):
        self.assertFalse(await ds.merge_decision_features(None, 1, {"a": 1}))
        self.assertFalse(await ds.merge_decision_features(_RecPool(), None, {"a": 1}))
        self.assertFalse(await ds.merge_decision_features(_RecPool(), 1, {}))

    async def test_finalize_never_raises(self):
        self.assertFalse(await ds.finalize(_RecPool(), {"decision_id": None}, {}, None))
        self.assertFalse(await ds.finalize(_RecPool(fail=True), {"decision_id": 5}, {"action": "buy"}, None))
        self.assertFalse(await ds.finalize(_RecPool(), {"decision_id": 5}, None, None))  # 잘못된 signal도 예외 없음


class TestDecideReturnsId(unittest.IsolatedAsyncioTestCase):
    async def test_decision_id_and_features_stored(self):
        pool = DecisionPool()

        async def ask(prompt, session_id):
            return "EXECUTE_SMALL: ok"
        snap = ds.build_snapshot(de_signal(), SHADOW, now=NOW)
        d = await decision_engine.decide(de_signal(), "p", ask_llm_fn=ask, pool=pool, features=snap)
        self.assertEqual(d["decision_id"], 1)
        stored = json.loads(pool._conn.inserted[0][-1])
        self.assertEqual(stored["price_band"], "gte_20000")   # 70000원
        self.assertEqual(stored["kosdaq_rate"], 0.8)

    async def test_decision_id_none_when_logging_fails(self):
        async def ask(prompt, session_id):
            return "SKIP: no"
        d = await decision_engine.decide(de_signal(), "p", ask_llm_fn=ask, pool=None)
        self.assertIsNone(d["decision_id"])
        self.assertEqual(d["verdict"], "SKIP")  # 판단 자체는 그대로


class TestEndToEndNoBehaviorChange(unittest.IsolatedAsyncioTestCase):
    """execute() 결과는 스냅샷 저장 성공/실패와 무관하다. 실제 값 예시는 EXAMPLE에 담아 출력한다."""
    EXAMPLE = {}

    async def _run(self, price, kis_ret, fail_store=False):
        orders = []

        async def kis_order(sym, p, qty, is_buy):
            orders.append(qty)
            return {"success": True}

        async def noop(*a, **k):
            return None

        async def name(s):
            return "종목"
        signal = make_signal(price=price, qty=115, strategy="MA크로스")
        signal["base_amount"] = 346000.0
        signal["qty_requested"] = 115
        signal["strategy_mult"] = 0.5
        signal["qty_before_strategy_mult"] = 115
        signal["qty"] = 57
        signal["shadow_features"] = ds.build_snapshot(signal, SHADOW, now=NOW)
        decision = dict(make_decision(), verdict="EXECUTE_SMALL", confidence=0.65, decision_id=42)
        eg.reset_buy_lock()
        with patch.dict(os.environ, {"SURGE_FAIL_CLOSED": "true"}), \
             patch.object(pr, "realized_pnl_today", AsyncMock(return_value=0.0)), \
             patch.object(eg, "_fetch_kis_bars_for_surge", AsyncMock(return_value=kis_ret)):
            result = await eg.execute(signal, decision, pool=FakePool(), redis=FakeRedis(), kis_order_fn=kis_order,
                                      send_telegram_fn=noop, log_journal_fn=noop, save_trade_memory_fn=None,
                                      code_to_name_fn=name, get_positions_fn=_positions_fn(10_000_000))
        rec = _RecPool(fail=fail_store)
        stored = await ds.finalize(rec, decision, signal, result)
        return result, orders, stored, rec, signal

    async def test_blocked_surge_values_saved(self):
        prior = datetime.now(KST).date() - timedelta(days=1)
        while not pr.is_trading_day(prior):
            prior -= timedelta(days=1)
        result, orders, stored, rec, signal = await self._run(112, ([100] * 7, prior, "ok"))
        self.assertEqual(result["blocked"], "surge_block")
        self.assertEqual(orders, [])
        self.assertTrue(stored)
        patch_ = json.loads(rec.conn.calls[0][1][1])
        self.assertEqual(patch_["pct5"], 12.0)
        self.assertEqual(patch_["surge"]["source"], "kis")
        self.assertEqual(patch_["protection"]["blocked"], "surge_block")
        TestEndToEndNoBehaviorChange.EXAMPLE = {
            "snapshot_at_ai_row": signal["shadow_features"] | {"surge_diag": signal["shadow_features"].get("surge_diag")},
            "patch_merged_after_guard": patch_}

    async def test_storage_failure_does_not_change_trade_result(self):
        ok_res, ok_orders, *_ = await self._run(103, ([100] * 7, datetime.now(KST).date() - timedelta(days=1), "ok"))
        bad_res, bad_orders, stored, *_ = await self._run(
            103, ([100] * 7, datetime.now(KST).date() - timedelta(days=1), "ok"), fail_store=True)
        self.assertFalse(stored)
        self.assertEqual(ok_res.get("executed"), bad_res.get("executed"))
        self.assertEqual(ok_orders, bad_orders)

    async def test_fail_closed_data_unavailable_saved_with_nulls(self):
        result, orders, stored, rec, _ = await self._run(103, ([], None, "timeout"))
        self.assertEqual(result["blocked"], "surge_data_unavailable")
        p = json.loads(rec.conn.calls[0][1][1])
        self.assertIsNone(p["pct5"])
        self.assertEqual(p["missing"]["pct5"], "surge_timeout")
        self.assertEqual(p["outcome"]["blocked"], "surge_data_unavailable")


class TestDashboardWiring(unittest.TestCase):
    def test_wiring_present(self):
        src = open(os.path.join(os.path.dirname(__file__), "..", "dashboard", "main.py"), encoding="utf-8").read()
        for needle in ("decision_snapshot.build_snapshot(", "decision_snapshot.finalize(db_pool, decision, signal, _exec_result)",
                       "decision_snapshot.finalize(db_pool, decision, signal, None)"):
            self.assertIn(needle, src)


if __name__ == "__main__":
    unittest.main()
