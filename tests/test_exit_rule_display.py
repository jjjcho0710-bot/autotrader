"""[AT] fix/dashboard-stoploss-label — 보유 카드 손절·익절 문구(표시 전용) 테스트.

dashboard/main.py 의 _build_exit_rule_display(순수 함수)와 _get_exit_rule_display_raw(읽기 전용 조회),
정적 HTML에 하드코딩 문구(-7%, +5%)가 남지 않았는지를 검증한다. 매매 로직은 건드리지 않는다.
"""
import json
import pathlib
import unittest
from unittest.mock import patch

from tests.test_stoploss_text_from_config import _AcquireCtx, _load_dashboard_main  # noqa: E402 (스텁 설치)
import main as stock_main  # noqa: E402 (stock_trader/main.py)

REPO = pathlib.Path(__file__).resolve().parent.parent
TRAIL = "보유 수익 +10% 이상 시 고점 대비 -3%p 트레일링"


class TestBuildExitRuleDisplay(unittest.TestCase):
    def setUp(self):
        self.dm = _load_dashboard_main()

    def build(self, strategies):
        return self.dm._build_exit_rule_display(strategies)

    def test_all_three_strategies_same_stop(self):
        r = self.build([
            ("MA크로스", {"stop_loss": -2, "take_profit": 4}),
            ("RSI반등", {"stop_loss": -2}),
            ("볼린저밴드", {"stop_loss": -2}),
        ])
        self.assertEqual(
            r["text"],
            f"손절 -2% (전략 설정) · 익절 MA크로스 +4%, RSI반등·볼린저밴드 신호 매도 · {TRAIL}")
        self.assertTrue(r["stop_loss_ok"])

    def test_different_stops_show_range(self):
        r = self.build([("MA크로스", {"stop_loss": -2, "take_profit": 5}),
                        ("RSI반등", {"stop_loss": -3})])
        self.assertIn("손절 -2%~-3% (전략 설정)", r["text"])

    def test_no_active_strategy_is_unavailable(self):
        r = self.build([])
        self.assertIn("손절 설정 확인 불가", r["text"])
        self.assertIn("익절 설정 확인 불가", r["text"])
        self.assertFalse(r["stop_loss_ok"])
        self.assertNotIn("7%", r["text"])

    def test_missing_or_bad_stop_loss_is_unavailable_not_fallback(self):
        for params in ({}, {"stop_loss": "abc"}, {"stop_loss": -50}, {"stop_loss": -0.5}):
            r = self.build([("MA크로스", dict(params, take_profit=4))])
            self.assertIn("손절 설정 확인 불가", r["text"], params)
            self.assertNotIn("-7%", r["text"], params)
            self.assertFalse(r["stop_loss_ok"])

    def test_one_bad_strategy_makes_stop_unavailable(self):
        r = self.build([("MA크로스", {"stop_loss": -2, "take_profit": 4}), ("RSI반등", {})])
        self.assertIn("손절 설정 확인 불가", r["text"])

    def test_ma_cross_take_profit_default_and_bad_value(self):
        self.assertIn("MA크로스 +5%", self.build([("MA크로스", {"stop_loss": -2})])["text"])
        r = self.build([("MA크로스", {"stop_loss": -2, "take_profit": "x"})])
        self.assertIn("익절 설정 확인 불가", r["text"])

    def test_signal_only_strategy_has_no_fixed_take_profit(self):
        r = self.build([("RSI반등", {"stop_loss": -2})])
        self.assertIn("익절 RSI반등 신호 매도", r["text"])
        self.assertNotIn("+5%", r["text"])

    def test_trailing_constants_match_trader(self):
        self.assertEqual(self.dm._EXIT_DISPLAY_TRAIL_DROP_PCT, stock_main.StockTrader.TRAILING_STOP_PCT)
        self.assertEqual(stock_main.StockTrader.classify_exit_band(self.dm._EXIT_DISPLAY_TRAIL_START_PCT),
                         stock_main.StockTrader.EXIT_BAND_HALF_LOCK_TRAIL)
        self.assertNotEqual(stock_main.StockTrader.classify_exit_band(self.dm._EXIT_DISPLAY_TRAIL_START_PCT - 0.1),
                            stock_main.StockTrader.EXIT_BAND_HALF_LOCK_TRAIL)


class _Conn:
    def __init__(self, rows=None, fail=False):
        self.rows, self.fail, self.queries = rows or [], fail, []

    async def fetch(self, query, *args):
        self.queries.append(query)
        if self.fail:
            raise RuntimeError("DB 실패(테스트)")
        return self.rows


class _Pool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        return _AcquireCtx(self.conn)


class TestExitRuleDisplayRaw(unittest.IsolatedAsyncioTestCase):
    async def test_reads_db_rows_read_only(self):
        dm = _load_dashboard_main()
        conn = _Conn([{"name": "MA크로스", "params": json.dumps({"stop_loss": -2, "take_profit": 4})},
                      {"name": "RSI반등", "params": {"stop_loss": -2}}])
        with patch.object(dm, "db_pool", _Pool(conn), create=True):
            r = await dm._get_exit_rule_display_raw()
        self.assertIn("손절 -2% (전략 설정)", r["text"])
        self.assertIn("MA크로스 +4%", r["text"])
        self.assertEqual(len(conn.queries), 1)
        self.assertTrue(conn.queries[0].lstrip().upper().startswith("SELECT"))

    async def test_db_failure_is_unavailable(self):
        dm = _load_dashboard_main()
        with patch.object(dm, "db_pool", _Pool(_Conn(fail=True)), create=True):
            r = await dm._get_exit_rule_display_raw()
        self.assertTrue(r["success"])
        self.assertIn("손절 설정 확인 불가", r["text"])
        self.assertFalse(r["stop_loss_ok"])


class TestStaticHtmlHardcodeRemoved(unittest.TestCase):
    def test_no_hardcoded_exit_text_in_static_pages(self):
        import re
        pat = re.compile(r"손절\s*-7\s*%|익절\s*\+5\s*%")
        for f in (REPO / "dashboard" / "static").rglob("*.html"):
            self.assertIsNone(pat.search(f.read_text(encoding="utf-8")), str(f))

    def test_home_uses_textcontent_for_exit_rule(self):
        s = (REPO / "dashboard/static/pc/pages/home.html").read_text(encoding="utf-8")
        self.assertIn("el.textContent=", s)
        self.assertNotRegex(s, r"exitRuleTxt[^\n]*innerHTML")
        self.assertNotRegex(s, r"innerHTML[^\n]*j\.text")


if __name__ == "__main__":
    unittest.main()
