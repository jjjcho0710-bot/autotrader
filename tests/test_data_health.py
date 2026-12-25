"""[AT] feat/data-health-signals — 데이터 신뢰 신호등(common/data_health.py, GET /api/data-health) 테스트.

지표 계산 경계값(표본 0, 누락 있음/없음, 쿼리 실패 시 unknown), 읽기 전용 쿼리 보장,
라우트 본체가 어떤 예외에서도 success=True(200)로 끝나는지, 화면 카드의 텍스트 병기를 검증한다.
"""
import asyncio
import re
import sys
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

REPO_ROOT = Path(__file__).resolve().parent.parent
for p in (REPO_ROOT, REPO_ROOT / "stock_trader"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

for mod_name in [
    "fastapi", "fastapi.staticfiles", "fastapi.responses", "fastapi.middleware.cors",
    "asyncpg", "redis", "redis.asyncio", "aiohttp", "google", "google.generativeai",
]:
    if mod_name not in sys.modules:
        sys.modules[mod_name] = MagicMock()

from common import data_health as dh  # noqa: E402

KST = timezone(timedelta(hours=9))


def kst(y, m, d, hh=12, mm=0):
    return datetime(y, m, d, hh, mm, tzinfo=KST)


class _Tx:
    def __init__(self, conn, readonly):
        conn.tx_readonly = readonly

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class FakeConn:
    def __init__(self, handlers, fail=None):
        self.handlers = handlers      # {키워드: 반환값 또는 callable}
        self.fail = fail or {}        # {키워드: 예외}
        self.queries = []
        self.executed = []
        self.tx_readonly = None

    def transaction(self, readonly=False, **kw):
        return _Tx(self, readonly)

    async def execute(self, q, *a):
        self.executed.append(q)

    def _answer(self, q):
        self.queries.append(q)
        for key, exc in self.fail.items():
            if key in q:
                raise exc
        for key, val in self.handlers.items():
            if key in q:
                return val() if callable(val) else val
        return []

    async def fetch(self, q, *a):
        return self._answer(q)

    async def fetchrow(self, q, *a):
        r = self._answer(q)
        return r


class _Acq:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *exc):
        return False


class FakePool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        return _Acq(self.conn)


# 2026-12-28(월) 12:00 KST — 직전 거래일은 12/24(목, 12/25 휴장, 12/26·27 주말)
NOW = kst(2026, 12, 28, 12)


class TestExpectedDays(unittest.TestCase):
    def test_index_days_exclude_holidays_and_weekends_and_today_before_cutoff(self):
        days = dh.expected_index_days(NOW)
        self.assertEqual(len(days), 30)
        self.assertNotIn(date(2026, 12, 25), days)
        self.assertNotIn(date(2026, 12, 26), days)
        self.assertNotIn(date(2026, 12, 28), days)   # 당일 12:00 — 아직 수집 전
        self.assertEqual(days[-1], date(2026, 12, 24))

    def test_index_days_include_today_after_collect_window(self):
        days = dh.expected_index_days(kst(2026, 12, 28, 17, 30))
        self.assertEqual(days[-1], date(2026, 12, 28))

    def test_daily_expected_date(self):
        self.assertEqual(dh.expected_daily_date(NOW), date(2026, 12, 24))
        # 월요일 01:30 KST — 금요일(12/25 휴장이면 12/24) 봉이 기준, 월요일 봉은 아직 아님
        self.assertEqual(dh.expected_daily_date(kst(2026, 12, 28, 1, 30)), date(2026, 12, 24))
        # 화요일 03:00 KST — 월요일 봉이 들어와 있어야 한다
        self.assertEqual(dh.expected_daily_date(kst(2026, 12, 29, 3, 0)), date(2026, 12, 28))
        # 화요일 01:30 KST — 수집 직후 여유 시간 전이라 월요일 봉을 요구하지 않는다
        self.assertEqual(dh.expected_daily_date(kst(2026, 12, 29, 1, 30)), date(2026, 12, 24))


class TestIndexDaily(unittest.TestCase):
    def setUp(self):
        self.days = dh.expected_index_days(NOW)

    def _present(self, skip=()):
        return {d: {"0001", "1001"} for d in self.days if d not in skip}

    def test_no_missing_is_ok(self):
        m = dh.evaluate_index_daily(self.days, self._present())
        self.assertEqual((m["status"], m["value"]), ("ok", 0))

    def test_one_missing_day_warns(self):
        m = dh.evaluate_index_daily(self.days, self._present(skip=[self.days[5]]))
        self.assertEqual((m["status"], m["value"]), ("warn", 1))

    def test_partial_index_counts_as_missing(self):
        pres = self._present()
        pres[self.days[3]] = {"0001"}
        m = dh.evaluate_index_daily(self.days, pres)
        self.assertEqual((m["status"], m["value"]), ("warn", 1))

    def test_all_missing(self):
        m = dh.evaluate_index_daily(self.days, {})
        self.assertEqual((m["status"], m["value"]), ("warn", 30))

    def test_empty_expected_unknown(self):
        self.assertEqual(dh.evaluate_index_daily([], {})["status"], "unknown")


class TestSurgeData(unittest.TestCase):
    def test_zero_sample_unknown(self):
        self.assertEqual(dh.evaluate_surge_data(0, 0)["status"], "unknown")
        self.assertEqual(dh.evaluate_surge_data(None, None)["status"], "unknown")

    def test_zero_bad_ok(self):
        m = dh.evaluate_surge_data(50, 0)
        self.assertEqual((m["status"], m["value"]), ("ok", 0.0))

    def test_ten_percent_boundary_warn_not_emphasized(self):
        m = dh.evaluate_surge_data(100, 10)
        self.assertEqual(m["status"], "warn")
        self.assertFalse(m["emphasis"])
        self.assertIn("10건", m["detail"])

    def test_above_ten_percent_warn_emphasized(self):
        m = dh.evaluate_surge_data(100, 11)
        self.assertEqual(m["status"], "warn")
        self.assertTrue(m["emphasis"])
        self.assertEqual(m["value"], 11.0)

    def test_one_of_many_is_warn(self):
        self.assertEqual(dh.evaluate_surge_data(1000, 1)["status"], "warn")


class TestFillLink(unittest.TestCase):
    def test_zero_sample_unknown(self):
        self.assertEqual(dh.evaluate_fill_link(0, 0)["status"], "unknown")

    def test_eighty_percent_boundary(self):
        self.assertEqual(dh.evaluate_fill_link(4, 5)["status"], "ok")
        m = dh.evaluate_fill_link(79, 100)
        self.assertEqual(m["status"], "warn")

    def test_count_links_matches_symbol_and_time(self):
        t0 = kst(2026, 12, 29, 10, 0)
        decs = [{"symbol": "005930", "decided_at": t0 - timedelta(seconds=20),
                 "filled_at": (t0 + timedelta(seconds=5)).isoformat()}]
        trades = [
            {"symbol": "005930", "ts": t0},                                  # 연결
            {"symbol": "000660", "ts": t0},                                  # 종목 다름
            {"symbol": "005930", "ts": t0 + timedelta(hours=2)},             # 시간 범위 밖
        ]
        self.assertEqual(dh.count_fill_links(trades, decs), (1, 3))

    def test_count_links_without_filled_at_uses_fallback_window(self):
        t0 = kst(2026, 12, 29, 10, 0)
        decs = [{"symbol": "005930", "decided_at": t0, "filled_at": None}]
        trades = [{"symbol": "005930", "ts": t0 + timedelta(minutes=30)}]
        self.assertEqual(dh.count_fill_links(trades, decs), (1, 1))

    def test_since_is_not_before_deploy(self):
        self.assertEqual(dh._fill_link_since(kst(2026, 12, 26, 12)), dh.FILL_LINK_DEPLOYED_AT)
        later = kst(2027, 1, 20, 12)
        self.assertEqual(dh._fill_link_since(later), later - timedelta(days=7))

    def test_since_env_override(self):
        with patch.dict("os.environ", {"DATA_HEALTH_FILL_LINK_SINCE": "2026-12-27T00:00:00+09:00"}):
            self.assertEqual(dh._fill_link_since(kst(2026, 12, 28, 12)), kst(2026, 12, 27, 0, 0))
        with patch.dict("os.environ", {"DATA_HEALTH_FILL_LINK_SINCE": "not-a-date"}):
            self.assertEqual(dh._fill_link_since(kst(2026, 12, 26, 12)), dh.FILL_LINK_DEPLOYED_AT)


class TestDailyFresh(unittest.TestCase):
    def test_same_day_ok(self):
        self.assertEqual(dh.evaluate_daily_fresh(date(2026, 12, 24), date(2026, 12, 24))["status"], "ok")

    def test_one_trading_day_behind_warn(self):
        m = dh.evaluate_daily_fresh(date(2026, 12, 23), date(2026, 12, 24))
        self.assertEqual(m["status"], "warn")
        self.assertIn("1거래일", m["detail"])

    def test_weekend_gap_is_not_lag(self):
        # 마지막 봉 금요일, 기대일도 금요일(주말 건너뜀)
        self.assertEqual(dh.evaluate_daily_fresh(date(2026, 12, 18), date(2026, 12, 18))["status"], "ok")

    def test_no_data_unknown(self):
        self.assertEqual(dh.evaluate_daily_fresh(None, date(2026, 12, 24))["status"], "unknown")


class TestBuildReport(unittest.IsolatedAsyncioTestCase):
    def _handlers(self):
        days = dh.expected_index_days(NOW)
        idx_rows = [{"date": d, "index_code": c} for d in days for c in ("0001", "1001")]
        t0 = kst(2026, 12, 28, 10, 0)
        return {
            "FROM market_index_daily": idx_rows,
            "FROM stark_decisions WHERE decided_at >= $1 AND jsonb_typeof(features_json->'surge')":
                {"total": 20, "bad": 0},
            "FROM trade_history": [{"symbol": "005930", "ts": t0, "strategy": "MA크로스"}],
            "features_json->'fill'->>'filled_at_kst'": [
                {"symbol": "005930", "decided_at": t0 - timedelta(seconds=10),
                 "filled_at": (t0 + timedelta(seconds=3)).isoformat()}],
            "FROM stock_daily_ohlcv": {"last_ts": date(2026, 12, 24)},
        }

    async def test_all_ok(self):
        conn = FakeConn(self._handlers())
        rep = await dh.build_report(FakePool(conn), NOW)
        self.assertTrue(rep["success"])
        for k in ("index_daily", "surge_data", "fill_link", "daily_ohlcv_fresh"):
            self.assertEqual(rep[k]["status"], "ok", (k, rep[k]))
        self.assertEqual(rep["overall"], "ok")

    async def test_queries_are_read_only_select_with_timeout(self):
        conn = FakeConn(self._handlers())
        await dh.build_report(FakePool(conn), NOW)
        self.assertTrue(conn.queries)
        for q in conn.queries:
            self.assertTrue(q.lstrip().upper().startswith("SELECT"), q)
            self.assertIsNone(re.search(r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|TRUNCATE|GRANT)\b", q, re.I), q)
        self.assertTrue(conn.tx_readonly)
        self.assertTrue(all("statement_timeout" in q for q in conn.executed))
        for const in (dh.SQL_INDEX, dh.SQL_SURGE, dh.SQL_FILL_TRADES, dh.SQL_FILL_DECISIONS, dh.SQL_DAILY):
            self.assertTrue(const.startswith("SELECT"))

    async def test_one_query_failure_only_that_metric_unknown(self):
        conn = FakeConn(self._handlers(), fail={"FROM stock_daily_ohlcv": RuntimeError("password=secret host=db")})
        rep = await dh.build_report(FakePool(conn), NOW)
        self.assertEqual(rep["daily_ohlcv_fresh"]["status"], "unknown")
        self.assertEqual(rep["index_daily"]["status"], "ok")
        self.assertNotIn("secret", str(rep))
        self.assertEqual(rep["overall"], "unknown")

    async def test_all_fail_all_unknown_no_exception(self):
        conn = FakeConn({}, fail={"SELECT": ConnectionError("postgres://u:pw@h/db")})
        rep = await dh.build_report(FakePool(conn), NOW)
        self.assertTrue(rep["success"])
        for k in ("index_daily", "surge_data", "fill_link", "daily_ohlcv_fresh"):
            self.assertEqual(rep[k]["status"], "unknown")
        self.assertNotIn("postgres://", str(rep))

    async def test_timeout_is_unknown(self):
        async def slow(_):
            await asyncio.sleep(1)
        with patch.object(dh, "HARD_TIMEOUT_SEC", 0.01):
            conn = FakeConn(self._handlers())

            async def fetch(q, *a):
                await asyncio.sleep(0.5)
            conn.fetch = fetch
            rep = await dh.build_report(FakePool(conn), NOW)
        self.assertEqual(rep["index_daily"]["status"], "unknown")
        self.assertIn("시간 초과", rep["index_daily"]["detail"])

    async def test_pool_none_all_unknown(self):
        rep = await dh.build_report(None, NOW)
        self.assertEqual(rep["overall"], "unknown")

    async def test_zero_samples_unknown(self):
        h = self._handlers()
        h["FROM stark_decisions WHERE decided_at >= $1 AND jsonb_typeof(features_json->'surge')"] = {"total": 0, "bad": 0}
        h["FROM trade_history"] = []
        rep = await dh.build_report(FakePool(FakeConn(h)), NOW)
        self.assertEqual(rep["surge_data"]["status"], "unknown")
        self.assertEqual(rep["fill_link"]["status"], "unknown")

    async def test_missing_index_day_warns(self):
        h = self._handlers()
        days = dh.expected_index_days(NOW)
        h["FROM market_index_daily"] = [{"date": d, "index_code": c} for d in days[1:] for c in ("0001", "1001")]
        rep = await dh.build_report(FakePool(FakeConn(h)), NOW)
        self.assertEqual((rep["index_daily"]["status"], rep["index_daily"]["value"]), ("warn", 1))
        self.assertEqual(rep["overall"], "warn")

    async def test_non_ai_buys_excluded_from_fill_denominator(self):
        h = self._handlers()
        t0 = kst(2026, 12, 28, 10, 0)
        h["FROM trade_history"] = [{"symbol": "005930", "ts": t0, "strategy": "MA크로스"},
                                   {"symbol": "000660", "ts": t0, "strategy": "수동지시"}]
        rep = await dh.build_report(FakePool(FakeConn(h)), NOW)
        self.assertEqual(rep["fill_link"]["status"], "ok")
        self.assertIn("1건 중 1건", rep["fill_link"]["detail"])


class TestRoute(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        import dashboard.main as dm
        self.dm = dm

    async def test_route_body_returns_success_when_build_raises(self):
        async def boom(pool, now=None):
            raise RuntimeError("postgres://user:pw@host/db")
        with patch.object(self.dm, "db_pool", object()), patch.object(self.dm, "redis_client", None), \
                patch.object(self.dm._data_health, "build_report", boom):
            res = await self.dm._data_health_raw()
        self.assertTrue(res["success"])
        self.assertEqual(res["overall"], "unknown")
        self.assertNotIn("postgres://", str(res))

    async def test_route_body_with_no_pool(self):
        with patch.object(self.dm, "db_pool", None), patch.object(self.dm, "redis_client", None):
            res = await self.dm._data_health_raw()
        self.assertTrue(res["success"])
        self.assertEqual(res["index_daily"]["status"], "unknown")

    async def test_redis_cache_hit_and_store(self):
        store = {}

        class R:
            async def get(self, k):
                return store.get(k)

            async def setex(self, k, ttl, v):
                store[k] = v
                self.ttl = ttl
        r = R()
        calls = []

        async def fake_build(pool, now=None):
            calls.append(1)
            return {"success": True, "overall": "ok", "index_daily": {"status": "ok"}}
        with patch.object(self.dm, "db_pool", object()), patch.object(self.dm, "redis_client", r), \
                patch.object(self.dm._data_health, "build_report", fake_build):
            a = await self.dm._data_health_raw()
            b = await self.dm._data_health_raw()
        self.assertEqual(a, b)
        self.assertEqual(len(calls), 1)
        self.assertEqual(r.ttl, 60)

    async def test_redis_failure_is_ignored(self):
        class R:
            async def get(self, k):
                raise ConnectionError("redis down")

            async def setex(self, *a):
                raise ConnectionError("redis down")

        async def fake_build(pool, now=None):
            return {"success": True, "overall": "ok"}
        with patch.object(self.dm, "db_pool", object()), patch.object(self.dm, "redis_client", R()), \
                patch.object(self.dm._data_health, "build_report", fake_build):
            res = await self.dm._data_health_raw()
        self.assertTrue(res["success"])

    async def test_unknown_report_not_cached(self):
        store = {}

        class R:
            async def get(self, k):
                return store.get(k)

            async def setex(self, k, ttl, v):
                store[k] = v
        with patch.object(self.dm, "db_pool", None), patch.object(self.dm, "redis_client", R()):
            await self.dm._data_health_raw()
        self.assertEqual(store, {})


class TestScreenCard(unittest.TestCase):
    def test_both_home_pages_show_text_and_use_api(self):
        for rel in ("dashboard/static/home.html", "dashboard/static/pc/pages/home.html"):
            s = (REPO_ROOT / rel).read_text(encoding="utf-8")
            self.assertIn("/api/data-health", s, rel)
            for word in ("정상", "주의", "집계대기"):
                self.assertIn(word, s, (rel, word))
            for key in ("index_daily", "surge_data", "fill_link", "daily_ohlcv_fresh"):
                self.assertIn(key, s, (rel, key))


if __name__ == "__main__":
    unittest.main()
