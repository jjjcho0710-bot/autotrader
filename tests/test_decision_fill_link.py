"""
[AT] feat/decision-fill-link 테스트 — 체결 결과를 결정 행(stark_decisions.features_json.fill)에 연결.

A) 지연 체결 확정(응답불명 추적기/부분체결 추가체결) 시 병합, 결정 매칭 실패·불확실 시 미병합(로그만), 예외가 나도
   매매 기록·추적 종료에는 영향 없음, 정상 즉시 체결·4초 재확인 경로 병합, decision_id가 주문 추적 데이터에 저장됨.
가짜 풀만 사용(DB 없음).
"""
import json
import sys
import time
import types
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, patch

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

try:
    import aiohttp  # noqa: F401
except ImportError:  # common.telegram 지연 import용 더미(다른 테스트와 같은 방식)
    _stub = types.ModuleType("aiohttp")
    _stub.ClientSession = object
    _stub.TCPConnector = lambda *a, **kw: None
    _stub.ClientTimeout = lambda *a, **kw: None
    sys.modules["aiohttp"] = _stub

from common import decision_fill_link as dfl  # noqa: E402
from common import late_fill_tracker as lft  # noqa: E402
from common import uncertain_order_tracker as uot  # noqa: E402
from tests.test_uncertain_order_recheck import FakeRedis, _ctx  # noqa: E402
from tests import test_execution_guard as teg  # noqa: E402
from stark import execution_guard  # noqa: E402

KST = timezone(timedelta(hours=9))


def _decision(i, symbol="005880", ago_sec=300, decision="EXECUTE_SMALL", source="ai", features=None):
    return {"id": i, "symbol": symbol, "decision": decision, "source": source,
            "decided_at": datetime.now(KST) - timedelta(seconds=ago_sec),
            "features_json": features if features is not None else {"snapshot_v": 1}}


class _Acq:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *a):
        return False


class DecisionConn:
    """trade_history INSERT + stark_decisions SELECT/UPDATE만 흉내 내는 가짜 연결."""

    def __init__(self, decisions, fail_stark=False):
        self.decisions = {d["id"]: d for d in decisions}
        self.fail_stark = fail_stark
        self.trade_inserts = []

    async def execute(self, q, *a):
        if "stark_decisions" in q:
            if self.fail_stark:
                raise RuntimeError("stark_decisions down")
            did, js = a
            d = self.decisions[did]
            d["features_json"] = {**(d.get("features_json") or {}), **json.loads(js)}
            return "UPDATE 1"
        self.trade_inserts.append(a)
        return "INSERT 1"

    async def fetchval(self, q, *a):
        return None

    async def fetchrow(self, q, *a):
        if self.fail_stark:
            raise RuntimeError("stark_decisions down")
        d = self.decisions.get(a[0])
        return {"decided_at": d["decided_at"]} if d else None

    async def fetch(self, q, *a):
        if self.fail_stark:
            raise RuntimeError("stark_decisions down")
        symbol, hi, lo = a
        hi_dt = datetime.fromtimestamp(hi, KST)
        lo_dt = datetime.fromtimestamp(lo, KST)
        rows = [d for d in self.decisions.values()
                if d["symbol"] == symbol and d["decision"] in ("EXECUTE", "EXECUTE_SMALL")
                and d["source"] in ("ai", "rule") and lo_dt <= d["decided_at"] <= hi_dt]
        return sorted(rows, key=lambda d: d["decided_at"], reverse=True)[:3]


class DecisionPool:
    def __init__(self, decisions=(), fail_stark=False):
        self.conn = DecisionConn(list(decisions), fail_stark)

    def acquire(self):
        return _Acq(self.conn)

    def fill(self, i):
        return (self.conn.decisions[i].get("features_json") or {}).get("fill")


async def _positions_with(qty):
    async def get_positions():
        return {"success": True, "data": [{"symbol": "005880", "qty": qty}]}
    return get_positions


class TestUncertainTrackerLink(unittest.IsolatedAsyncioTestCase):
    async def _run(self, pool, ctx_extra=None, **ctx_kw):
        redis = FakeRedis({"uncertain_order_pending:O1": json.dumps(
            _ctx(checkpoint_idx=0, elapsed=31, extra=dict({"order_no": "O1"}, **(ctx_extra or {})), **ctx_kw))})
        sent, journal = [], AsyncMock()
        send = AsyncMock()
        await uot.poll_uncertain_orders_once(redis, pool, await _positions_with(497), None, send, journal)
        return redis, send, journal

    async def test_decision_id_in_ctx_merges_late_fill(self):
        # 결정(id=7)은 3시간 52분 전 — 086790 12/8 09:37 결정 → 13:29 확정 사례와 같은 규모
        pool = DecisionPool([_decision(7, ago_sec=3 * 3600 + 52 * 60)])
        redis, send, journal = await self._run(pool, ctx_extra={"decision_id": 7})
        fill = pool.fill(7)
        self.assertEqual((fill["executed"], fill["late"], fill["source"]), (True, True, "uncertain"))
        self.assertEqual(fill["filled_qty"], 497)
        self.assertAlmostEqual(fill["delay_sec"], 3 * 3600 + 52 * 60, delta=5)
        self.assertIn("filled_at_kst", fill)
        self.assertIn("snapshot_v", pool.conn.decisions[7]["features_json"])   # 기존 키 보존(병합)
        self.assertEqual(len(pool.conn.trade_inserts), 1)                      # 매매 기록은 그대로
        self.assertNotIn("uncertain_order_pending:O1", redis.store)            # 추적 정상 종료

    async def test_fallback_picks_nearest_preceding_decision(self):
        pool = DecisionPool([_decision(1, ago_sec=500), _decision(2, ago_sec=60 + 31)])
        await self._run(pool)
        self.assertIsNone(pool.fill(1))
        self.assertEqual(pool.fill(2)["source"], "uncertain")     # id 전달 없이 가장 가까운 선행 결정 1건

    async def test_fallback_no_candidate_logs_only(self):
        pool = DecisionPool([_decision(1, ago_sec=3600), _decision(2, symbol="000660", ago_sec=40)])
        with self.assertLogs("common.decision_fill_link", "INFO") as cm:
            redis, _, _ = await self._run(pool)
        self.assertIsNone(pool.fill(1))
        self.assertIsNone(pool.fill(2))
        self.assertTrue(any("연결 안 함" in m for m in cm.output))
        self.assertEqual(len(pool.conn.trade_inserts), 1)
        self.assertNotIn("uncertain_order_pending:O1", redis.store)

    async def test_fallback_ambiguous_decisions_not_merged(self):
        pool = DecisionPool([_decision(1, ago_sec=200), _decision(2, ago_sec=150)])   # 50초 간격 — 불확실
        with self.assertLogs("common.decision_fill_link", "WARNING") as cm:
            await self._run(pool)
        self.assertIsNone(pool.fill(1))
        self.assertIsNone(pool.fill(2))
        self.assertTrue(any("불확실" in m for m in cm.output))

    async def test_fallback_skips_non_ai_strategy(self):
        pool = DecisionPool([_decision(1, ago_sec=60)])
        await self._run(pool, ctx_extra={"strategy": "수동지시"})
        self.assertIsNone(pool.fill(1))

    async def test_find_preceding_skip_if_filled_option(self):
        # skip_if_filled=True면 이미 fill이 연결된 후보는 쓰지 않는다(기본값은 덮어씀 허용 — 추가체결 누계 갱신용)
        pool = DecisionPool([_decision(1, ago_sec=60, features={"fill": {"executed": True, "source": "immediate"}})])
        out = await dfl.find_preceding_decision(pool, "005880", time.time(), skip_if_filled=True)
        self.assertIsNone(out)

    async def test_db_error_in_link_does_not_affect_trade_record_or_tracking(self):
        pool = DecisionPool([_decision(7, ago_sec=60)], fail_stark=True)
        with self.assertLogs("common.decision_fill_link", "WARNING"):
            redis, send, journal = await self._run(pool, ctx_extra={"decision_id": 7})
        self.assertEqual(len(pool.conn.trade_inserts), 1)
        journal.assert_awaited_once()
        send.assert_awaited()
        self.assertNotIn("uncertain_order_pending:O1", redis.store)

    async def test_unexpected_exception_in_link_fill_is_swallowed(self):
        pool = DecisionPool([_decision(7, ago_sec=60)])
        with patch("common.decision_fill_link.link_fill", new=AsyncMock(side_effect=RuntimeError("boom"))):
            redis, send, journal = await self._run(pool, ctx_extra={"decision_id": 7})
        self.assertEqual(len(pool.conn.trade_inserts), 1)
        self.assertNotIn("uncertain_order_pending:O1", redis.store)

    async def test_sell_is_never_linked(self):
        pool = DecisionPool([_decision(7, ago_sec=60)])
        out = await dfl.link_fill(pool, symbol="005880", side="sell", strategy="MA", decision_id=7,
                                  filled_qty=5, avg_price=100, late=False, source="immediate")
        self.assertIsNone(out)
        self.assertIsNone(pool.fill(7))

    async def test_register_stores_decision_id(self):
        redis = FakeRedis()
        await uot.register_uncertain_order(
            redis, symbol="005880", name="현대차", is_buy=True, bot="stock_trader", pre_qty=0.0, qty=10,
            price=100, strategy="MA크로스", order_no="O9", decision_id=55)
        self.assertEqual(json.loads(redis.store["uncertain_order_pending:O9"])["decision_id"], 55)
        await lft.register_partial_fill(
            redis, order_no="P1", symbol="005880", side="BUY", bot="stock_trader", requested_qty=100,
            recorded_qty=30, strategy="MA크로스", price=100, decision_id=55)
        self.assertEqual(json.loads(redis.store["late_fill_pending:P1"])["decision_id"], 55)


class TestLateFillTrackerLink(unittest.IsolatedAsyncioTestCase):
    async def test_increment_merges_cumulative_fill(self):
        pool = DecisionPool([_decision(9, ago_sec=200)])
        redis = FakeRedis()
        await lft.register_partial_fill(
            redis, order_no="P1", symbol="005880", side="BUY", bot="stock_trader", requested_qty=100,
            recorded_qty=34, strategy="MA크로스", price=2000, decision_id=9)

        async def filled(order_no, symbol, is_buy):
            return 80, 2010.0

        await lft.poll_late_fills_once(redis, pool, filled, AsyncMock())
        fill = pool.fill(9)
        self.assertEqual((fill["filled_qty"], fill["avg_price"], fill["late"], fill["source"]), (80, 2010.0, True, "late_fill"))
        self.assertEqual(len(pool.conn.trade_inserts), 1)      # 증가분(46주)만 기록 — 기존 동작 유지

    async def test_no_increment_does_not_touch_decision(self):
        pool = DecisionPool([_decision(9, ago_sec=200)])
        redis = FakeRedis()
        await lft.register_partial_fill(
            redis, order_no="P1", symbol="005880", side="BUY", bot="stock_trader", requested_qty=100,
            recorded_qty=34, strategy="MA크로스", price=2000, decision_id=9)

        async def filled(order_no, symbol, is_buy):
            return 34, 2000.0

        await lft.poll_late_fills_once(redis, pool, filled, AsyncMock())
        self.assertIsNone(pool.fill(9))

    async def test_sell_register_not_linked(self):
        pool = DecisionPool([_decision(9, ago_sec=200)])
        redis = FakeRedis()
        await lft.register_partial_fill(
            redis, order_no="S1", symbol="005880", side="SELL", bot="stock_trader", requested_qty=100,
            recorded_qty=34, strategy="MA크로스_손절", price=2000, decision_id=9)

        async def filled(order_no, symbol, is_buy):
            return 80, 2010.0

        await lft.poll_late_fills_once(redis, pool, filled, AsyncMock())
        self.assertIsNone(pool.fill(9))


class _LinkConn(teg.FakeTradeHistoryConnection):
    """execution_guard 테스트용 연결 + stark_decisions UPDATE/SELECT 기록."""

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.stark_updates = []
        self.decided_at = datetime.now(KST) - timedelta(seconds=45)

    async def execute(self, query, *args):
        if "stark_decisions" in query:
            self.stark_updates.append(args)
            return "UPDATE 1"
        return await super().execute(query, *args)

    async def fetchrow(self, query, *args):
        if "FROM stark_decisions" in query:
            return {"decided_at": self.decided_at}
        return await super().fetchrow(query, *args)


class _LinkPool(teg.FakePool):
    def __init__(self):
        super().__init__()
        self._conn = _LinkConn()


class TestImmediatePathLink(unittest.IsolatedAsyncioTestCase):
    async def _execute(self, pool, decision, kis_order, positions=None, redis=None):
        async def send(text):
            return None

        async def journal(*a, **k):
            return None

        async def mem(**k):
            return None

        async def name(symbol):
            return "삼성전자"

        with patch("stark.execution_guard.asyncio.sleep", new=AsyncMock()):
            return await execution_guard.execute(
                teg.make_signal(), decision, pool=pool, redis=redis or teg.FakeRedis(),
                kis_order_fn=kis_order, send_telegram_fn=send, log_journal_fn=journal,
                save_trade_memory_fn=mem, code_to_name_fn=name, get_positions_fn=positions)

    async def test_immediate_fill_merges_fill_not_late(self):
        pool = _LinkPool()

        async def kis_order(symbol, price, qty, is_buy):
            return {"success": True}

        result = await self._execute(pool, teg.make_decision(decision_id=42), kis_order)
        self.assertEqual(result, {"success": True, "executed": True, "jarvis_reply": "EXECUTE: 강한 확신"})  # 응답 불변
        upd = pool._conn.stark_updates
        self.assertEqual(len(upd), 1)
        self.assertEqual(upd[0][0], 42)
        fill = json.loads(upd[0][1])["fill"]
        self.assertEqual((fill["executed"], fill["late"], fill["source"]), (True, False, "immediate"))
        self.assertGreaterEqual(fill["delay_sec"], 44)

    async def test_no_decision_id_no_update(self):
        pool = _LinkPool()

        async def kis_order(symbol, price, qty, is_buy):
            return {"success": True}

        await self._execute(pool, teg.make_decision(), kis_order)
        self.assertEqual(pool._conn.stark_updates, [])

    async def test_real_link_fill_swallows_db_error(self):
        pool = _LinkPool()

        async def bad_execute(query, *args):
            if "stark_decisions" in query:
                raise RuntimeError("db down")
            return "INSERT 1"
        pool._conn.execute = bad_execute

        async def kis_order(symbol, price, qty, is_buy):
            return {"success": True}

        result = await self._execute(pool, teg.make_decision(decision_id=42), kis_order)
        self.assertTrue(result["executed"])

    async def test_recon_filled_within_seconds_is_recon_source_and_not_late(self):
        pool = _LinkPool()
        ordered = {"v": False}

        async def positions():
            return {"success": True, "data": [{"symbol": "005930", "qty": 10}] if ordered["v"] else []}

        async def kis_order(symbol, price, qty, is_buy):
            ordered["v"] = True
            return {"success": True, "uncertain": True, "fill_unconfirmed": True, "error": "timeout"}

        await self._execute(pool, teg.make_decision(decision_id=42), kis_order, positions=positions)
        fill = json.loads(pool._conn.stark_updates[0][1])["fill"]
        self.assertEqual((fill["late"], fill["source"], fill["executed"]), (False, "recon", True))

    async def test_uncertain_unfilled_registers_decision_id_for_tracker(self):
        pool = _LinkPool()
        redis = FakeRedis()
        # execute()가 쓰는 FakeRedis 호환 메서드 보강
        for name, val in (("incr", 1), ("expire", True), ("exists", 0)):
            setattr(redis, name, AsyncMock(return_value=val))

        async def positions():
            return {"success": True, "data": []}

        async def kis_order(symbol, price, qty, is_buy):
            return {"success": True, "uncertain": True, "fill_unconfirmed": True, "order_no": "O77", "error": "timeout"}

        await self._execute(pool, teg.make_decision(decision_id=42), kis_order, positions=positions, redis=redis)
        keys = [k for k in redis.store if k.startswith(uot.UNCERTAIN_ORDER_KEY_PREFIX)]
        self.assertEqual(len(keys), 1)
        self.assertEqual(json.loads(redis.store[keys[0]])["decision_id"], 42)


class TestDecisionSnapshotMergeReuse(unittest.IsolatedAsyncioTestCase):
    async def test_snapshot_merge_delegates_to_shared_implementation(self):
        from stark import decision_snapshot as ds
        pool = DecisionPool([_decision(3)])
        self.assertTrue(await ds.merge_decision_features(pool, 3, {"x": 1}))
        self.assertEqual(pool.conn.decisions[3]["features_json"]["x"], 1)
        self.assertIn("snapshot_v", pool.conn.decisions[3]["features_json"])


class TestBuildFill(unittest.TestCase):
    def test_fields_and_delay(self):
        dec = datetime(2026, 12, 8, 9, 37, 5, tzinfo=KST)
        at = datetime(2026, 12, 8, 13, 29, 40, tzinfo=KST)
        f = dfl.build_fill(late=True, filled_qty=497.0, avg_price=2135.0, source="uncertain", decided_at=dec, filled_at=at)
        self.assertEqual(f, {"executed": True, "late": True, "filled_qty": 497, "avg_price": 2135.0,
                             "filled_at_kst": "2026-12-08T13:29:40+09:00", "delay_sec": 13955, "source": "uncertain"})

    def test_unknown_decision_time_gives_null_delay(self):
        self.assertIsNone(dfl.build_fill(late=False, filled_qty=1, avg_price=None, source="immediate")["delay_sec"])


if __name__ == "__main__":
    unittest.main()
