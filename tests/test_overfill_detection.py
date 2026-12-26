"""[AT] fix/overfill-detection — 과다 체결(체결수량 > 주문수량) 감지·경고 테스트. 기록값은 바꾸지 않는다.

(a) detect_overfill 순수 함수, resolve_filled_quantity 불변
(b) report_overfill: 로그·텔레그램 1건, 종목당 하루 1회, 알림/Redis 실패 격리
(c) 3개 호출부: execution_guard.execute(매수·매도), order_handler 제안승인, order_handler 채팅 직접매매
(d) features_json.fill 에 overfill 키(link_fill extra)
"""
import json
import sys
import types
import unittest
from unittest.mock import AsyncMock, patch

try:
    import aiohttp  # noqa: F401
except ImportError:
    _stub = types.ModuleType("aiohttp")
    _stub.ClientSession = object
    _stub.TCPConnector = lambda *a, **kw: None
    _stub.ClientTimeout = lambda *a, **kw: None
    sys.modules["aiohttp"] = _stub

from common import fill_recording as fr  # noqa: E402
from common import overfill_alert as oa  # noqa: E402
from common import decision_fill_link as dfl  # noqa: E402
from stark import execution_guard  # noqa: E402
from router.handlers import order_handler  # noqa: E402
from market.universe import Universe  # noqa: E402
from tests.test_execution_guard import FakePool, FakeRedis, make_signal, make_decision  # noqa: E402
from tests.test_order_handler_record_failure import make_quote_fn  # noqa: E402

WARN_TEXT = "과다 체결 의심 — KIS 체결내역과 보유수량을 확인하세요"


class TestDetect(unittest.TestCase):
    def test_overfill_detected(self):
        self.assertEqual(fr.detect_overfill(2, 1), 1.0)
        self.assertEqual(fr.detect_overfill(22, 11), 11.0)
        self.assertEqual(fr.detect_overfill("22", "11"), 11.0)

    def test_normal_and_partial_not_detected(self):
        for f, r in ((1, 1), (11, 11), (34, 100), (0, 5), (5, 5.0)):
            self.assertEqual(fr.detect_overfill(f, r), 0.0, (f, r))

    def test_bad_values_not_detected(self):
        for f, r in ((None, 1), (1, None), ("x", 1), (1, "y"), (None, None)):
            self.assertEqual(fr.detect_overfill(f, r), 0.0)

    def test_recorded_value_unchanged(self):
        self.assertEqual(fr.resolve_filled_quantity({"filled_qty": 22}, 11), 22)   # min() 으로 깎지 않는다
        self.assertEqual(fr.resolve_filled_quantity({"filled_qty": 2}, 1), 2)
        self.assertIsNone(fr.resolve_filled_quantity({"fill_unconfirmed": True, "filled_qty": 9}, 1))
        self.assertEqual(fr.resolve_filled_quantity({}, 7), 7)

    def test_fill_extra(self):
        self.assertEqual(oa.overfill_fill_extra(22, 11), {"overfill": True, "requested_qty": 11, "overfill_qty": 11})
        self.assertIsNone(oa.overfill_fill_extra(11, 11))
        self.assertIsNone(oa.overfill_fill_extra(5, 11))


class TestReport(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        oa._MEMORY_SENT.clear()

    async def _rep(self, redis, send, filled=2, requested=1, symbol="035420"):
        return await oa.report_overfill(symbol=symbol, name="NAVER", side="buy", requested_qty=requested,
                                        filled_qty=filled, order_no="0001234", redis=redis, send_telegram_fn=send)

    async def test_warns_log_and_alert_once(self):
        sent = []

        async def send(t, **kw):
            sent.append(t)
        with self.assertLogs("common.overfill_alert", level="WARNING") as cm:
            ex = await self._rep(FakeRedis(), send)
        self.assertEqual(ex, 1.0)
        msg = "\n".join(cm.output)
        for n in ("035420", "0001234", "요청 1주", "체결 2주"):
            self.assertIn(n, msg)
        self.assertEqual(len(sent), 1)
        self.assertIn(WARN_TEXT, sent[0])
        self.assertIn("초과 1주", sent[0])
        self.assertIn("0001234", sent[0])

    async def test_once_per_symbol_per_day(self):
        sent = []

        async def send(t, **kw):
            sent.append(t)
        r = FakeRedis()
        await self._rep(r, send)
        await self._rep(r, send)
        self.assertEqual(len(sent), 1)
        await self._rep(r, send, symbol="006360", filled=22, requested=11)     # 다른 종목은 별도 1회
        self.assertEqual(len(sent), 2)
        r.store = {k: v for k, v in r.store.items() if not k.startswith("overfill_alert:035420")}  # 날짜 키 만료
        await self._rep(r, send)
        self.assertEqual(len(sent), 3)

    async def test_no_alert_when_not_overfilled(self):
        sent = []

        async def send(t, **kw):
            sent.append(t)
        self.assertEqual(await self._rep(FakeRedis(), send, filled=1, requested=1), 0.0)
        self.assertEqual(await self._rep(FakeRedis(), send, filled=0, requested=5), 0.0)
        self.assertEqual(sent, [])

    async def test_telegram_failure_isolated(self):
        async def boom(t, **kw):
            raise RuntimeError("tg down")
        with self.assertLogs("common.overfill_alert", level="WARNING"):
            self.assertEqual(await self._rep(FakeRedis(), boom), 1.0)

    async def test_redis_failure_falls_back_to_memory_once(self):
        class Broken:
            async def get(self, k):
                raise RuntimeError("redis")
        sent = []

        async def send(t, **kw):
            sent.append(t)
        with self.assertLogs("common.overfill_alert", level="WARNING"):
            await self._rep(Broken(), send)
            await self._rep(Broken(), send)
        self.assertEqual(len(sent), 1)

    async def test_no_redis_and_no_sender(self):
        sent = []

        async def send(t, **kw):
            sent.append(t)
        await self._rep(None, send)
        await self._rep(None, send)
        self.assertEqual(len(sent), 1)
        self.assertEqual(await self._rep(FakeRedis(), None), 1.0)   # sender 없어도 예외 없음

    async def test_garbage_inputs_never_raise(self):
        self.assertEqual(await oa.report_overfill(symbol="X", name=None, side="buy", requested_qty=object(),
                                                  filled_qty=5, order_no=None, redis=None, send_telegram_fn=None), 0.0)


class TestFillLink(unittest.IsolatedAsyncioTestCase):
    def test_build_fill_default_unchanged_and_extra(self):
        base = dfl.build_fill(late=False, filled_qty=2, avg_price=100, source="immediate")
        self.assertNotIn("overfill", base)
        ext = dfl.build_fill(late=False, filled_qty=2, avg_price=100, source="immediate",
                             extra={"overfill": True, "requested_qty": 1, "overfill_qty": 1})
        self.assertEqual((ext["overfill"], ext["requested_qty"], ext["overfill_qty"], ext["filled_qty"]), (True, 1, 1, 2))
        self.assertEqual({k: v for k, v in ext.items() if k not in ("overfill", "requested_qty", "overfill_qty")}.keys(),
                         base.keys())

    async def test_link_fill_merges_overfill_into_fill_key(self):
        calls = []

        class Conn:
            async def fetchrow(self, q, *a):
                return {"decided_at": None}

            async def execute(self, q, *a):
                calls.append(a)

        class Pool:
            def acquire(s):
                class A:
                    async def __aenter__(x):
                        return Conn()

                    async def __aexit__(x, *e):
                        return False
                return A()
        did = await dfl.link_fill(Pool(), symbol="035420", side="buy", strategy="MA크로스", decision_id=7,
                                  filled_qty=2, avg_price=100, late=False, source="immediate",
                                  extra_fill={"overfill": True, "requested_qty": 1, "overfill_qty": 1})
        self.assertEqual(did, 7)
        patch_ = json.loads(calls[0][1])
        self.assertEqual(list(patch_), ["fill"])                       # 새 키 없이 기존 fill 키 안에
        self.assertEqual((patch_["fill"]["filled_qty"], patch_["fill"]["overfill"]), (2, True))


# ── (c) 호출부 ─────────────────────────────────────────
class TestExecutionGuardCallsite(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        oa._MEMORY_SENT.clear()

    async def _run(self, filled, requested, action="buy", send_fail=False, strategy="MA크로스"):
        pool, redis, sent = FakePool(), FakeRedis(), []

        async def kis_order(symbol, price, qty, is_buy):
            return {"success": True, "order_no": "N9", "filled_qty": filled}

        async def send(text, **kw):
            if send_fail:
                raise RuntimeError("tg down")
            sent.append(text)

        async def journal(*a, **k):
            pass

        async def c2n(symbol):
            return "NAVER"
        link = AsyncMock(return_value=5)
        with patch.object(execution_guard, "link_fill", link):
            res = await execution_guard.execute(
                make_signal(symbol="035420", qty=requested, action=action), make_decision(), pool=pool, redis=redis,
                kis_order_fn=kis_order, send_telegram_fn=send, log_journal_fn=journal, save_trade_memory_fn=None,
                code_to_name_fn=c2n)
        return res, pool, sent, link

    async def test_buy_overfill_detected_recorded_value_unchanged(self):
        with self.assertLogs("common.overfill_alert", level="WARNING"):
            res, pool, sent, _ = await self._run(2, 1)
        self.assertTrue(res["success"])
        self.assertEqual(pool._conn.inserted[0][5], 2.0)               # 장부에는 KIS 보고값 그대로
        self.assertEqual(sum(WARN_TEXT in t for t in sent), 1)

    async def test_buy_22_vs_11(self):
        with self.assertLogs("common.overfill_alert", level="WARNING"):
            _, pool, sent, _ = await self._run(22, 11)
        self.assertEqual(pool._conn.inserted[0][5], 22.0)
        self.assertEqual(sum(WARN_TEXT in t for t in sent), 1)

    async def test_normal_and_partial_no_alert(self):
        for f, r in ((1, 1), (34, 100)):
            res, pool, sent, link = await self._run(f, r)
            self.assertFalse(any(WARN_TEXT in t for t in sent))

    async def test_alert_failure_does_not_affect_recording(self):
        with self.assertLogs("common.overfill_alert", level="WARNING"):
            res, pool, sent, _ = await self._run(2, 1, send_fail=True)
        self.assertTrue(res["success"])
        self.assertEqual(len(pool._conn.inserted), 1)

    async def test_overfill_flag_passed_to_link_fill_only_when_overfilled(self):
        async def run(filled, qty):
            pool, redis = FakePool(), FakeRedis()

            async def kis_order(*a):
                return {"success": True, "order_no": "N9", "filled_qty": filled}

            async def send(t, **k):
                pass

            async def journal(*a, **k):
                pass

            async def c2n(s):
                return "NAVER"
            link = AsyncMock(return_value=5)
            with patch.object(execution_guard, "link_fill", link):
                await execution_guard.execute(
                    make_signal(symbol="035420", qty=qty), make_decision(decision_id=11), pool=pool, redis=redis,
                    kis_order_fn=kis_order, send_telegram_fn=send, log_journal_fn=journal,
                    save_trade_memory_fn=None, code_to_name_fn=c2n)
            return link
        link = await run(2, 1)
        link.assert_awaited_once()
        self.assertEqual(link.await_args.kwargs["extra_fill"], {"overfill": True, "requested_qty": 1, "overfill_qty": 1})
        self.assertEqual(link.await_args.kwargs["filled_qty"], 2)       # 기록값 불변
        oa._MEMORY_SENT.clear()
        link = await run(1, 1)
        link.assert_awaited_once()
        self.assertIsNone(link.await_args.kwargs["extra_fill"])

    async def test_sell_overfill_detected_only(self):
        with self.assertLogs("common.overfill_alert", level="WARNING") as cm:
            res, pool, sent, _ = await self._run(3, 2, action="sell")
        self.assertIn("매도", "\n".join(cm.output))
        self.assertTrue(res["success"])
        self.assertEqual(pool._conn.inserted[0][5], 3.0)               # 매도 기록값도 불변


class TestOrderHandlerCallsites(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        oa._MEMORY_SENT.clear()

    async def test_proposal_approval_path(self):
        redis = FakeRedis({"proposal:latest": "035420",
                           "proposal:035420": json.dumps({"symbol": "035420", "name": "NAVER", "price": 200000, "qty": 1})})
        pool, sent = FakePool(), []

        async def kis_order(symbol, price, qty, is_buy):
            return {"success": True, "order_no": "P1", "filled_qty": 2}

        async def journal(*a, **k):
            pass

        async def send(text, **kw):
            sent.append(text)

        async def positions():
            return {"success": True, "data": [], "account": {"total_eval": 100_000_000}}
        with self.assertLogs("common.overfill_alert", level="WARNING"):
            reply = await order_handler.handle_proposal_response(
                "사자", redis=redis, kis_order_fn=kis_order, log_journal_fn=journal,
                send_telegram_fn=send, get_positions_fn=positions, pool=pool)
        self.assertIn("매수", reply)
        self.assertEqual(pool._conn.inserted[0][2], 2.0)               # (symbol, price, qty, ...) 기록값 불변
        self.assertEqual(sum(WARN_TEXT in t for t in sent), 1)

    async def test_proposal_alert_failure_isolated(self):
        redis = FakeRedis({"proposal:latest": "035420",
                           "proposal:035420": json.dumps({"symbol": "035420", "name": "NAVER", "price": 200000, "qty": 1})})
        pool, sent = FakePool(), []

        async def kis_order(*a):
            return {"success": True, "order_no": "P1", "filled_qty": 2}

        async def journal(*a, **k):
            pass

        async def send(text, **kw):
            if "과다 체결" in text:
                raise RuntimeError("tg down")
            sent.append(text)

        async def positions():
            return {"success": True, "data": [], "account": {"total_eval": 100_000_000}}
        with self.assertLogs("common.overfill_alert", level="WARNING"):
            reply = await order_handler.handle_proposal_response(
                "사자", redis=redis, kis_order_fn=kis_order, log_journal_fn=journal,
                send_telegram_fn=send, get_positions_fn=positions, pool=pool)
        self.assertIn("매수", reply)
        self.assertEqual(len(pool._conn.inserted), 1)

    async def _chat(self, filled, qty_text="1주"):
        universe = Universe(None)
        universe.replace_cache({"NAVER": "035420"})
        pool, redis, sent = FakePool(), FakeRedis(), []

        async def token():
            return "T"

        async def positions():
            return {"success": True, "data": [], "account": {"total_eval": 100_000_000}}

        async def warn(symbol):
            return {"mrkt_warn_cls_code": "00", "vi_cls_code": "N"}

        async def kis_order(symbol, price, qty, is_buy):
            return {"success": True, "order_no": "T1", "filled_qty": filled}

        async def send(text, **kw):
            sent.append(text)

        async def journal(*a, **k):
            pass
        reply = await order_handler.handle_trade_command(
            f"NAVER {qty_text} 매수", pool=pool, redis=redis, universe=universe, get_kis_token_fn=token,
            config=object(), kis_order_fn=kis_order, get_stock_positions_fn=positions, get_market_warning_fn=warn,
            send_telegram_fn=send, log_journal_fn=journal,
            get_quote_fn=make_quote_fn({"output": {"stck_prpr": "200000", "hts_kor_isnm": "NAVER"}}))
        return reply, pool, sent

    async def test_chat_direct_trade_path(self):
        with self.assertLogs("common.overfill_alert", level="WARNING"):
            reply, pool, sent = await self._chat(2)
        self.assertIn("실제 체결", reply)
        self.assertEqual(pool._conn.inserted[0][3], 2.0)
        self.assertEqual(sum(WARN_TEXT in t for t in sent), 1)

    async def test_chat_normal_fill_no_alert(self):
        reply, pool, sent = await self._chat(1)
        self.assertFalse(any(WARN_TEXT in t for t in sent))
        self.assertEqual(pool._conn.inserted[0][3], 1.0)


class TestStaticGuards(unittest.TestCase):
    def test_no_min_clamp_in_resolve(self):
        import inspect
        self.assertNotIn("min(", inspect.getsource(fr.resolve_filled_quantity))

    def test_alert_module_has_no_order_logic(self):
        import inspect
        src = inspect.getsource(oa)
        code = src.split('"""', 2)[2]          # 모듈 독스트링 제외
        for bad in ("kis_order", "trade_history", "INSERT", "UPDATE"):
            self.assertNotIn(bad, code)


if __name__ == "__main__":
    unittest.main()
