"""[AT] feat/strategy-size-multiplier 테스트.

STRATEGY_SIZE_MULT(JSON, 기본 {"RSI반등":0.5})을 AI 자동매수 사이징의 확신도 배율 뒤·종목당 비중 상한 앞에서
곱한다. 없는 전략은 1.0, 배율 0 이하/JSON 오류는 1.0으로 되돌리고 경고(매매를 막지 않음).
채팅 수동매수(order_handler)는 이 함수를 거치지 않아 적용되지 않는다.
"""
import os
import sys
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock, patch

for mod_name in [
    "fastapi", "fastapi.staticfiles", "fastapi.responses", "fastapi.middleware.cors",
    "asyncpg", "redis", "redis.asyncio", "aiohttp", "google", "google.generativeai",
]:
    if mod_name not in sys.modules:
        sys.modules[mod_name] = MagicMock()

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

import dashboard.main as dm  # noqa: E402
from common import position_sizing as ps  # noqa: E402
from dashboard import health_report as hr  # noqa: E402


def _env(value=None):
    env = {k: v for k, v in os.environ.items() if k != "STRATEGY_SIZE_MULT"}
    if value is not None:
        env["STRATEGY_SIZE_MULT"] = value
    return patch.dict(os.environ, env, clear=True)


def _sig(strategy, base=1_000_000, price=10_000, cash=None):
    s = {"symbol": "005930", "price": price, "qty": 99, "strategy": strategy, "base_amount": base}
    if cash is not None:
        s["cash"] = cash
    return s


class TestMultParsing(unittest.TestCase):
    def test_default_is_rsi_half(self):
        with _env():
            self.assertEqual(ps.get_strategy_size_mults(), {"RSI반등": 0.5})
            self.assertEqual(ps.strategy_size_multiplier("RSI반등"), 0.5)
            self.assertEqual(ps.strategy_size_multiplier("볼린저밴드"), 1.0)
            self.assertEqual(ps.strategy_size_multiplier(None), 1.0)

    def test_env_override(self):
        with _env('{"MACD":0.7,"RSI반등":1}'):
            self.assertEqual(ps.strategy_size_multiplier("MACD"), 0.7)
            self.assertEqual(ps.strategy_size_multiplier("RSI반등"), 1.0)

    def test_invalid_json_falls_back_to_one_with_warning(self):
        with _env("{not json"):
            with self.assertLogs("common.position_sizing", level="WARNING") as lg:
                self.assertEqual(ps.strategy_size_multiplier("RSI반등"), 1.0)
            self.assertIn("파싱 오류", "\n".join(lg.output))

    def test_non_positive_or_non_numeric_ignored_with_warning(self):
        with _env('{"RSI반등":0,"MACD":-1,"MA크로스":"abc","볼린저밴드":0.8}'):
            with self.assertLogs("common.position_sizing", level="WARNING") as lg:
                m = ps.get_strategy_size_mults()
            self.assertEqual(m, {"볼린저밴드": 0.8})
            self.assertEqual(len(lg.output), 3)
            self.assertEqual(ps.strategy_size_multiplier("RSI반등"), 1.0)


class TestSizingApplication(unittest.TestCase):
    def test_rsi_halves_quantity_and_records_fact(self):
        with _env():
            sig = _sig("RSI반등")
            qty = dm._apply_stock_confidence_sizing(sig, False)
        self.assertEqual(qty, 50)  # 1,000,000 * 1.0 * 0.5 / 10,000
        self.assertEqual(sig["strategy_mult"], 0.5)
        self.assertEqual(sig["qty_before_strategy_mult"], 100)

    def test_applied_after_confidence_multiplier(self):
        with _env():
            qty = dm._apply_stock_confidence_sizing(_sig("RSI반등"), True)  # 0.5(확신도) * 0.5
        self.assertEqual(qty, 25)

    def test_other_strategy_unchanged(self):
        with _env():
            sig = _sig("볼린저밴드")
            self.assertEqual(dm._apply_stock_confidence_sizing(sig, False), 100)
        self.assertNotIn("strategy_mult", sig)

    def test_cash_cap_still_applies_after_multiplier(self):
        with _env():
            qty = dm._apply_stock_confidence_sizing(_sig("RSI반등", cash=200_000), False)
        self.assertEqual(qty, 20)

    def test_below_one_share_after_multiplier_returns_zero(self):
        with _env():
            sig = _sig("RSI반등", base=15_000, price=10_000)  # 7,500 < 10,000
            self.assertEqual(dm._apply_stock_confidence_sizing(sig, False), 0)
            self.assertIn("1주 가격 미만", sig["sizing_skip_reason"])

    def test_invalid_config_never_blocks_trade(self):
        with _env("garbage"):
            self.assertEqual(dm._apply_stock_confidence_sizing(_sig("RSI반등"), False), 100)

    def test_legacy_signal_without_base_amount_untouched(self):
        with _env():
            sig = {"symbol": "005930", "price": 10_000, "qty": 10, "strategy": "RSI반등"}
            self.assertEqual(dm._apply_stock_confidence_sizing(sig, False), 10)


class TestChatPathNotAffected(unittest.TestCase):
    def test_order_handler_does_not_reference_strategy_mult(self):
        src = (REPO_ROOT / "router" / "handlers" / "order_handler.py").read_text(encoding="utf-8")
        self.assertNotIn("strategy_size_multiplier", src)
        self.assertNotIn("STRATEGY_SIZE_MULT", src)


class _Conn:
    def __init__(self, n):
        self.n = n
        self.queries = []

    async def fetch(self, q, *a):
        return []

    async def fetchval(self, q, *a):
        self.queries.append((q, a))
        return self.n


class _Pool:
    def __init__(self, n):
        self.conn = _Conn(n)

    def acquire(self):
        c = self.conn

        class _A:
            async def __aenter__(s):
                return c

            async def __aexit__(s, *a):
                return False
        return _A()


class TestHealthReport(unittest.IsolatedAsyncioTestCase):
    async def test_gate_section_counts_rsi_reduced_buys(self):
        pool = _Pool(3)
        with _env():
            res = await hr._section_gate_blocks(pool, date(2026, 12, 3))
        self.assertEqual(res["strategy_reduced"], {"RSI반등": 3})
        self.assertNotIn("RSI반등", res["by_gate"])
        q, args = pool.conn.queries[-1]
        self.assertIn("strategy_mult=%", q)
        self.assertEqual(args[1], "RSI반등")


if __name__ == "__main__":
    unittest.main()
