"""[AT] fix/advice-sell-label-and-config-lock 회귀 테스트.

1) AI 자동 실행(_jarvis_proactive_advice·_run_advice_queue)이 jarvis_chat에 _order_source_tag=advice_auto를 싣는다.
2) handle_trade_command: advice_auto 매도는 전략 라벨 '자동AI매도'('손절' 미포함), 응답지연 접미사 유지.
   매수·chat·advice_approved 라벨은 그대로.
3) 이 자동 경로에서는 손절/익절 변경 명령을 실행하지 않고 거부(로그+텔레그램), 사람이 채팅으로 입력하면 적용된다.
"""
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

for mod_name in [
    "fastapi", "fastapi.staticfiles", "fastapi.responses", "fastapi.middleware.cors",
    "asyncpg", "redis", "redis.asyncio", "aiohttp", "google", "google.generativeai",
]:
    if mod_name not in sys.modules:
        sys.modules[mod_name] = MagicMock()

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

import dashboard.main as dm  # noqa: E402
from market.universe import Universe  # noqa: E402
from router import intent_router  # noqa: E402
from router.handlers import order_handler, setting_handler  # noqa: E402
from tests.test_order_handler import FakeConfig, FakePool, FakeRedis, make_quote_fn  # noqa: E402
from tests.test_jarvis_auto_exec_no_buy import FakeAdviceRedis, _FrozenDatetime  # noqa: E402


class TestAdviceCallsCarryAutoTag(unittest.IsolatedAsyncioTestCase):
    async def test_proactive_advice_and_queue_pass_advice_auto(self):
        bodies = []

        async def fake_chat(body):
            bodies.append(body)
            return {"reply": "ok"}

        llm_output = json.dumps([
            {"title": "익절", "reason": "r", "command": "삼성전자 전량 매도"}], ensure_ascii=False)
        patches = [
            patch.object(dm, "get_stock_positions", new=AsyncMock(return_value={
                "data": [{"symbol": "005930", "name": "삼성전자", "qty": 10,
                          "avg_price": 70000, "cur_price": 75000, "pnl_rate": 7.1}]})),
            patch.object(dm, "_analyze_chart", new=AsyncMock(return_value="x")),
            patch.object(dm, "_get_jarvis_knowledge", new=AsyncMock(return_value="")),
            patch.object(dm, "_get_jarvis_lessons", new=AsyncMock(return_value="")),
            patch.object(dm, "_get_active_directives", new=AsyncMock(return_value="")),
            patch.object(dm, "_get_market_index_ctx", new=AsyncMock(return_value="")),
            patch.object(dm, "redis_client", FakeAdviceRedis()),
            patch.object(dm, "_ask_openwebui", new=AsyncMock(return_value=llm_output)),
            patch.object(dm, "jarvis_chat", new=fake_chat),
            patch.object(dm, "_send_telegram", new=AsyncMock()),
            patch.object(dm, "_save_chat_history", new=AsyncMock()),
            patch.object(dm, "datetime", _FrozenDatetime),
        ]
        for p in patches:
            p.start()
        self.addCleanup(lambda: [p.stop() for p in reversed(patches)])
        await dm._jarvis_proactive_advice("auto")
        self.assertEqual([b.get("_order_source_tag") for b in bodies], ["advice_auto"])

        bodies.clear()
        q = FakeAdviceRedis(queue=[json.dumps({"command": "삼성전자 전량 매도", "title": "t"}, ensure_ascii=False)])
        with patch.object(dm, "redis_client", q):
            await dm._run_advice_queue()
        self.assertEqual([b.get("_order_source_tag") for b in bodies], ["advice_auto"])


class TestSellLabel(unittest.IsolatedAsyncioTestCase):
    async def _run(self, msg, tag, order=None, held=True):
        universe = Universe(None)
        universe.replace_cache({"삼성전자": "005930"})
        logged, pool = [], FakePool()

        async def tok():
            return "T"

        async def pos():
            data = [{"symbol": "005930", "name": "삼성전자", "qty": 10,
                     "avg_price": 70000, "cur_price": 75000}] if held else []
            return {"success": True, "data": data}

        async def warn(symbol):
            return {"mrkt_warn_cls_code": "00", "vi_cls_code": "N"}

        async def kis(symbol, price, qty, is_buy):
            return order or {"success": True}

        async def jr(*a, **k):
            logged.append(a)

        async def tg(text, **kw):
            pass

        with patch("stark.execution_guard.asyncio.sleep", new=AsyncMock()):
            reply = await order_handler.handle_trade_command(
                msg, pool=pool, redis=FakeRedis(), universe=universe, get_kis_token_fn=tok,
                config=FakeConfig(), kis_order_fn=kis, get_stock_positions_fn=pos,
                send_telegram_fn=tg, log_journal_fn=jr, get_market_warning_fn=warn,
                get_quote_fn=make_quote_fn({"output": {"stck_prpr": "75000", "hts_kor_isnm": "삼성전자"}}),
                order_source_tag=tag)
        return reply, logged, pool._conn.inserted

    async def test_advice_auto_sell_uses_auto_ai_label_without_sonjeol(self):
        _, logged, ins = await self._run("삼성전자 3주 매도", "advice_auto")
        self.assertEqual(logged[0][4], "자동AI매도")
        self.assertEqual(logged[0][6], "ADVICE_AUTO")
        self.assertNotIn("손절", logged[0][4])
        self.assertEqual(ins[0][-2], "자동AI매도")
        self.assertNotIn("손절", ins[0][-2])

    async def test_other_tags_unchanged(self):
        _, logged, _ = await self._run("삼성전자 3주 매도", "chat")
        self.assertEqual((logged[0][4], logged[0][6]), ("수동지시", "MANUAL"))
        _, logged, _ = await self._run("삼성전자 3주 매도", "advice_approved")
        self.assertEqual((logged[0][4], logged[0][6]), ("제안승인", "ADVICE_APPROVED"))

    async def test_advice_auto_buy_is_not_relabeled(self):
        _, logged, _ = await self._run("삼성전자 1주 매수", "advice_auto", held=False)
        self.assertEqual(logged[0][4], "수동지시")

    async def test_delayed_suffix_kept_for_auto_sell(self):
        state = {"ordered": False}
        universe = Universe(None)
        universe.replace_cache({"삼성전자": "005930"})
        pool = FakePool()

        async def tok():
            return "T"

        async def pos():
            q = 7 if state["ordered"] else 10  # 주문 후 보유 감소 → 체결 확인
            return {"success": True, "data": [{"symbol": "005930", "name": "삼성전자", "qty": q,
                                               "avg_price": 70000, "cur_price": 75000}]}

        async def warn(symbol):
            return {"mrkt_warn_cls_code": "00", "vi_cls_code": "N"}

        async def kis(symbol, price, qty, is_buy):
            state["ordered"] = True
            return {"success": False, "uncertain": True, "order_no": "Z1", "error": "Timeout"}

        async def noop(*a, **k):
            pass

        with patch("stark.execution_guard.asyncio.sleep", new=AsyncMock()):
            await order_handler.handle_trade_command(
                "삼성전자 3주 매도", pool=pool, redis=FakeRedis(), universe=universe, get_kis_token_fn=tok,
                config=FakeConfig(), kis_order_fn=kis, get_stock_positions_fn=pos,
                send_telegram_fn=noop, log_journal_fn=noop, get_market_warning_fn=warn,
                get_quote_fn=make_quote_fn({"output": {"stck_prpr": "75000", "hts_kor_isnm": "삼성전자"}}),
                order_source_tag="advice_auto")
        self.assertTrue(pool._conn.inserted)
        self.assertEqual(pool._conn.inserted[0][-2], "자동AI매도(응답지연)")


class _Pool:
    def __init__(self):
        self.executed = []

    def acquire(self):
        outer = self

        class _C:
            async def __aenter__(s):
                return s

            async def __aexit__(s, *a):
                return False

            async def fetch(s, *a):
                return [{"id": 1, "name": "x", "is_active": True, "params": "{}"}]

            async def execute(s, *a):
                outer.executed.append(a)
        return _C()


class _R:
    async def publish(self, *a):
        pass

    async def setex(self, *a):
        pass

    async def lpush(self, *a):
        pass

    async def get(self, *a):
        return None


def _ctx(tag):
    sent = []

    async def tg(text, **kw):
        sent.append(text)

    return intent_router.RouterContext(
        pool=_Pool(), redis=_R(), universe=Universe(None), config=None, stock_name_map={},
        session_id="advice", send_telegram=tg, get_kis_token=None, kis_order=None,
        analyze_chart=None, get_stock_positions=None, log_journal=None, web_research=None,
        jarvis_chat=None, channel="web", order_source_tag=tag), sent


class TestConfigLock(unittest.IsolatedAsyncioTestCase):
    async def test_auto_path_refuses_stop_loss_change_with_log_and_telegram(self):
        ctx, sent = _ctx("advice_auto")
        with self.assertLogs("router.intent_router", level="WARNING") as lg:
            reply = await intent_router.route_early("손절 -4%로 변경해줘", ctx)
        self.assertIn("제안으로만", reply)
        self.assertEqual(ctx.pool.executed, [])
        self.assertEqual(len(sent), 1)
        self.assertIn("stop_loss", "\n".join(lg.output))

    async def test_auto_path_refuses_take_profit_change(self):
        ctx, sent = _ctx("advice_auto")
        reply = await intent_router.route_early("익절 5%로 변경해줘", ctx)
        self.assertIn("제안으로만", reply)
        self.assertEqual(ctx.pool.executed, [])

    async def test_human_chat_path_still_applies(self):
        ctx, _ = _ctx("chat")
        reply = await intent_router.route_early("손절 -4%로 변경해줘", ctx)
        self.assertIsNotNone(reply)
        self.assertNotIn("제안으로만", reply)
        self.assertTrue(ctx.pool.executed)

    async def test_auto_path_non_setting_message_unaffected(self):
        ctx, _ = _ctx("advice_auto")
        reply = await intent_router.route_early("오늘 날씨 어때?", ctx)
        self.assertIsNone(reply)

    def test_detect_setting_change(self):
        self.assertEqual(setting_handler.detect_setting_change("손절 -4%로 변경해줘"), ["stop_loss"])
        self.assertEqual(setting_handler.detect_setting_change("익절 5%로 변경해줘"), ["take_profit"])
        self.assertEqual(setting_handler.detect_setting_change("삼성전자 전량 매도"), [])


if __name__ == "__main__":
    unittest.main()
