"""
tests/test_scan_surge_prefilter.py - [AT] fix/scan-surge-prefilter-and-collect-gate (A)

스캔 단계에서 surge_block 대상(5거래일 +10% / 당일 +7%)을 후보에서 미리 뺀다.
기준은 protective_rules.surge_pcts/evaluate_surge를 그대로 재사용한다(임계값 복사 금지).

검증 항목:
1. _scan_surge_check: 임계 이상이면 dict, 미만/데이터 부족/오류/비활성이면 None(fail-open)
2. KIS 경로(_kis_scan_candidates): 5일·당일 급등 제외, 정상 통과, 제외 후 상위 20개 backfill,
   SCAN_SURGE_PREFILTER=false면 기존 동작
3. pykrx 경로(_jarvis_stock_scanner): 급등 종목은 watchlist에 안 들어가고 텔레그램에 제외 표시
4. 장중 스캔(_intraday_scan): 사전 제외 표시가 텔레그램에 붙는다
"""
import os
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

for mod_name in [
    "fastapi", "fastapi.staticfiles", "fastapi.responses", "fastapi.middleware.cors",
    "asyncpg", "redis", "redis.asyncio", "aiohttp", "google", "google.generativeai",
]:
    if mod_name not in sys.modules:
        sys.modules[mod_name] = MagicMock()

import dashboard.main as dm  # noqa: E402
from tests.test_morning_scan_fallback import _FakeDF, _winning_df, FakePool  # noqa: E402


class TestScanSurgeCheck(unittest.TestCase):
    def setUp(self):
        p = patch.dict(os.environ, {}, clear=False)
        p.start()
        self.addCleanup(p.stop)
        os.environ.pop("SCAN_SURGE_PREFILTER", None)

    def test_5d_surge_detected(self):
        closes = [10000] * 20 + [10200, 10500, 10800, 11100, 11400]  # 5일 +14%, 당일 +2.7%
        r = dm._scan_surge_check(closes)
        self.assertIsNotNone(r)
        self.assertEqual(r["blocked"], "surge_block")
        self.assertAlmostEqual(r["pct5"], 14.0, places=1)

    def test_1d_surge_detected(self):
        r = dm._scan_surge_check([10000] * 24 + [10800])  # 당일 +8%
        self.assertIsNotNone(r)
        self.assertAlmostEqual(r["pct1"], 8.0, places=1)

    def test_below_threshold_not_blocked(self):
        self.assertIsNone(dm._scan_surge_check([10000] * 24 + [10600]))  # 당일 +6%, 5일 +6%

    def test_exact_threshold_blocks_like_surge_block(self):
        self.assertIsNotNone(dm._scan_surge_check([10000] * 24 + [11000]))  # 5일 +10.0% (>=)

    def test_fail_open_on_missing_or_short_data(self):
        self.assertIsNone(dm._scan_surge_check(None))
        self.assertIsNone(dm._scan_surge_check([]))
        self.assertIsNone(dm._scan_surge_check([10000]))

    def test_fail_open_on_bad_values(self):
        self.assertIsNone(dm._scan_surge_check(["a", "b", "c"]))
        self.assertIsNone(dm._scan_surge_check([0, 0, 0, 0, 0, 0]))  # price<=0 -> None, None

    def test_fail_open_when_protective_rules_raises(self):
        with patch.object(dm.protective_rules, "surge_pcts", side_effect=RuntimeError("boom")):
            self.assertIsNone(dm._scan_surge_check([10000] * 24 + [12000]))

    def test_short_history_uses_available_pcts_only(self):
        # 직전 종가가 5개 미만이면 5일 수익률은 계산 불가(None) — 당일 값만으로 판정
        self.assertIsNone(dm._scan_surge_check([10000, 10000, 10300]))
        self.assertIsNotNone(dm._scan_surge_check([10000, 10000, 10900]))

    def test_disabled_by_env(self):
        for v in ("false", "0", "no", "OFF"):
            with patch.dict(os.environ, {"SCAN_SURGE_PREFILTER": v}):
                self.assertFalse(dm._scan_surge_prefilter_enabled())
                self.assertIsNone(dm._scan_surge_check([10000] * 24 + [12000]))
        for v in ("true", "1", ""):
            with patch.dict(os.environ, {"SCAN_SURGE_PREFILTER": v}):
                self.assertTrue(dm._scan_surge_prefilter_enabled())
        self.assertTrue(dm._scan_surge_prefilter_enabled())  # 미설정 = 기본 true

    def test_format_dedupes_and_limits(self):
        items = [{"symbol": f"{i:06d}", "name": f"N{i}", "pct5": 12.0, "pct1": None} for i in range(7)]
        items.append(dict(items[0]))
        text = dm._fmt_scan_surge_prefiltered(items)
        self.assertIn("급등 사전제외 7종목", text)
        self.assertIn("외 2종목", text)
        self.assertIn("5일 +12.0% 당일 -", text)
        self.assertEqual(dm._fmt_scan_surge_prefiltered([]), "")


class FakeHttpResponse:
    def __init__(self, payload):
        self._payload = payload

    async def json(self, *a, **kw):
        return self._payload


class FakeHttpSession:
    def __init__(self, handler):
        self._handler = handler

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def get(self, url, **kwargs):
        return FakeHttpResponse(await self._handler(url, kwargs))


def _daily_rows(closes, vols):
    return [{"stck_clpr": str(c), "acml_vol": str(v)} for c, v in list(zip(closes, vols))[::-1]]


NORMAL_CLOSES = [10000] * 24 + [10500]          # 당일 +5%, 5일 +5% -> 통과
NORMAL_VOLS = [10000] * 24 + [30000]
SURGE_5D_CLOSES = [10000] * 20 + [10200, 10500, 10800, 11100, 11400]  # 5일 +14%, 당일 +2.7%
SURGE_1D_CLOSES = [10000] * 24 + [11200]        # 당일 +12% (스캔 상한 15% 이하라 스캔은 통과시킴)
SURGE_VOLS = [10000] * 24 + [30000]


class TestKisScanPrefilter(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self._patches = []

        def start(p):
            p.start()
            self._patches.append(p)

        start(patch.object(dm, "get_kis_token", new=AsyncMock(return_value="tok")))
        start(patch.object(dm, "_get_price_ceiling", new=AsyncMock(return_value=0)))
        start(patch.object(dm.config, "KIS_IS_PAPER", False))
        start(patch("asyncio.sleep", new=AsyncMock()))
        start(patch.dict(os.environ, {}, clear=False))
        os.environ.pop("SCAN_SURGE_PREFILTER", None)
        dm._last_scan_surge_prefiltered.clear()

    def tearDown(self):
        for p in reversed(self._patches):
            p.stop()
        dm._last_scan_surge_prefiltered.clear()

    def _install(self, symbols, series):
        """symbols: 코스피 거래량순위 목록, series: {symbol: (closes, vols)}"""
        async def handler(url, kw):
            tr_id = kw["headers"]["tr_id"]
            if tr_id == "FHPST01710000":
                if kw["params"]["FID_INPUT_ISCD"] == "0001":
                    return {"output": [{"mksc_shrn_iscd": s, "hts_kor_isnm": f"종목{s}"} for s in symbols]}
                return {"output": []}
            c, v = series[kw["params"]["FID_INPUT_ISCD"]]
            return {"output2": _daily_rows(c, v)}

        fake = SimpleNamespace(
            ClientSession=lambda **kw: FakeHttpSession(handler),
            TCPConnector=lambda **kw: None,
            ClientTimeout=lambda **kw: None,
        )
        p = patch.object(dm, "_aiohttp", fake)
        p.start()
        self._patches.append(p)

    async def test_5d_and_1d_surge_excluded_normal_passes(self):
        self._install(["100010", "200000", "300000"], {
            "100010": (NORMAL_CLOSES, NORMAL_VOLS),
            "200000": (SURGE_5D_CLOSES, SURGE_VOLS),
            "300000": (SURGE_1D_CLOSES, SURGE_VOLS),
        })
        results = await dm._kis_scan_candidates()
        syms = {r["symbol"] for r in results}
        self.assertEqual(syms, {"100010"})
        pre = {it["symbol"]: it for it in dm._last_scan_surge_prefiltered}
        self.assertEqual(set(pre), {"200000", "300000"})
        self.assertAlmostEqual(pre["200000"]["pct5"], 14.0, places=1)
        self.assertAlmostEqual(pre["300000"]["pct1"], 12.0, places=1)
        # 기존 당일 상한(15%) 제외 집계와는 별개 — 12%는 그쪽에 잡히지 않는다
        self.assertEqual(dm._last_kis_scan_surge_excluded, 0)

    async def test_backfill_fills_top20_after_exclusion(self):
        normals = [f"{100000 + i * 10:06d}" for i in range(21)]
        surge = "200000"
        series = {s: (NORMAL_CLOSES, NORMAL_VOLS) for s in normals}
        series[surge] = (SURGE_1D_CLOSES, SURGE_VOLS)  # 정상 종목과 같은 점수(동점) — 필터가 없으면 상위 20에 든다
        # 급등 종목을 맨 앞에 둔다: 동점 정렬이 안정적이라 사전 제외가 없으면 상위 20에 들어간다
        self._install([surge] + normals, series)

        results = await dm._kis_scan_candidates()
        self.assertEqual(len(results), 20)  # 제외 후에도 20개가 다시 채워진다
        self.assertNotIn(surge, {r["symbol"] for r in results})
        self.assertEqual([it["symbol"] for it in dm._last_scan_surge_prefiltered], [surge])

    async def test_disabled_env_keeps_old_behavior(self):
        normals = [f"{100000 + i * 10:06d}" for i in range(21)]
        surge = "200000"
        series = {s: (NORMAL_CLOSES, NORMAL_VOLS) for s in normals}
        series[surge] = (SURGE_1D_CLOSES, SURGE_VOLS)  # 정상 종목과 같은 점수(동점) — 필터가 없으면 상위 20에 든다
        self._install([surge] + normals, series)
        with patch.dict(os.environ, {"SCAN_SURGE_PREFILTER": "false"}):
            results = await dm._kis_scan_candidates()
        self.assertEqual(len(results), 20)
        self.assertIn(surge, {r["symbol"] for r in results})  # 기존 동작: 그대로 통과
        self.assertEqual(dm._last_scan_surge_prefiltered, [])

    async def test_below_threshold_not_excluded(self):
        mild = [10000] * 24 + [10600]  # 5일·당일 +6%
        self._install(["100010"], {"100010": (mild, NORMAL_VOLS)})
        results = await dm._kis_scan_candidates()
        self.assertEqual({r["symbol"] for r in results}, {"100010"})
        self.assertEqual(dm._last_scan_surge_prefiltered, [])


def _surge_df():
    """_winning_df와 같은 점수 구조지만 마지막 봉이 직전 대비 +15%(당일 급등) — 점수는 통과."""
    closes = [9000 + 100 * i for i in range(24)] + [13000]
    vols = [10] * 24 + [100]
    changes = [0] * 24 + [5.0]
    return _FakeDF(closes, vols, changes)


class TestMorningScanPrefilter(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self._patches = []

        def start(p):
            p.start()
            self._patches.append(p)

        self.sent = []

        async def fake_send(text, **kw):
            self.sent.append(text)

        start(patch.object(dm, "_send_telegram", side_effect=fake_send))
        start(patch.object(dm, "get_stock_positions",
                           new=AsyncMock(return_value={"success": True, "data": []})))
        start(patch("time.sleep", new=MagicMock()))
        start(patch.dict(os.environ, {}, clear=False))
        os.environ.pop("SCAN_SURGE_PREFILTER", None)
        self._pykrx = MagicMock()
        start(patch.dict(sys.modules, {"pykrx": MagicMock(stock=self._pykrx), "pykrx.stock": self._pykrx}))

    def tearDown(self):
        for p in reversed(self._patches):
            p.stop()

    def _set_pykrx(self, ohlcv):
        lists = {"KOSPI": ["000020", "000030"], "KOSDAQ": ["000040"]}
        self._pykrx.get_market_ticker_list = MagicMock(side_effect=lambda d, market=None: lists[market])
        self._pykrx.get_market_ohlcv = MagicMock(side_effect=lambda a, b, t: ohlcv.get(t))
        self._pykrx.get_market_ticker_name = MagicMock(side_effect=lambda t: f"종목{t}")

    def _data(self):
        return {"005930": None, "000020": _winning_df(), "000030": _surge_df(), "000040": _winning_df()}

    @staticmethod
    def _inserted(pool):
        return {a[0] for q, a in pool.conn.executed if "INSERT INTO watchlist" in q}

    async def test_surge_candidate_not_added_and_reported(self):
        self._set_pykrx(self._data())
        pool = FakePool()
        with patch.object(dm, "db_pool", pool):
            await dm._jarvis_stock_scanner()
        self.assertEqual(self._inserted(pool), {"000020", "000040"})
        self.assertEqual(len(self.sent), 1)
        self.assertIn("총 2종목 선정", self.sent[0])
        self.assertIn("급등 사전제외 1종목", self.sent[0])
        self.assertIn("000030", self.sent[0])

    async def test_disabled_env_adds_surge_candidate(self):
        self._set_pykrx(self._data())
        pool = FakePool()
        with patch.dict(os.environ, {"SCAN_SURGE_PREFILTER": "false"}), patch.object(dm, "db_pool", pool):
            await dm._jarvis_stock_scanner()
        self.assertEqual(self._inserted(pool), {"000020", "000030", "000040"})
        self.assertNotIn("급등 사전제외", self.sent[0])

    async def test_previous_scan_exclusions_are_cleared(self):
        dm._last_scan_surge_prefiltered.append({"symbol": "999990", "name": "old", "pct5": 50.0, "pct1": 9.0})
        self._set_pykrx({"005930": None, "000020": _winning_df(), "000030": _winning_df(),
                         "000040": _winning_df()})
        with patch.object(dm, "db_pool", FakePool()):
            await dm._jarvis_stock_scanner()
        self.assertNotIn("급등 사전제외", self.sent[0])
        self.assertNotIn("999990", self.sent[0])


class TestIntradayScanPrefilterMessage(unittest.IsolatedAsyncioTestCase):
    async def test_intraday_message_shows_prefiltered(self):
        from tests.test_intraday_scan_alert_cleanup import FakePool as IntraPool, _candidate
        sent = []

        async def fake_send(text, **kw):
            sent.append(text)

        async def fake_candidates():
            dm._last_scan_surge_prefiltered.append(
                {"symbol": "200000", "name": "급등가상", "pct5": 14.0, "pct1": 2.7})
            return [_candidate("100010", "정상가상")]

        with patch.object(dm, "_send_telegram", side_effect=fake_send), \
             patch.object(dm, "_kis_scan_candidates", new=fake_candidates), \
             patch.object(dm, "get_stock_positions", new=AsyncMock(return_value={"success": True, "data": []})), \
             patch.object(dm, "db_pool", IntraPool(existing_symbols=[])), \
             patch.object(dm, "_last_kis_scan_surge_excluded", 0):
            await dm._intraday_scan()
        self.assertEqual(len(sent), 1)
        self.assertIn("신규 감시 1종목", sent[0])
        self.assertIn("급등 사전제외 1종목", sent[0])
        self.assertIn("급등가상(200000)", sent[0])


if __name__ == "__main__":
    unittest.main()
