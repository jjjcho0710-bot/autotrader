"""
tests/test_market_index_daily.py - [AT] feat/market-index-daily

검증: upsert 멱등(같은 (date,index_code) 재실행해도 1행, 값은 갱신), KIS 소스 실패 시 지수별 독립 실패·예외 없음,
data_collector 일봉 게이트 안에서만 지수 수집(거래일 아님/16시 전 미수집), 지수 수집 예외가 일봉 수집을 막지 않음,
백필 멱등·구간 필터·dry-run·소스 실패 격리.
지수 날짜·거래일 판정은 서버 로컬 now.date() 기준(D일 종가는 D일로 기록). 운영 서버는 UTC다 — 일봉 행의
최초 insert가 D+1일 01:00~01:04 KST(= D일 16:00 UTC). KST 가정 테스트는 유지하고 UTC 서버 케이스를 추가했다.
"""
import unittest
from datetime import date, datetime, timezone as dt_timezone
from unittest.mock import AsyncMock, patch

from tests.test_data_collector_market_hours import (  # noqa: F401  (런타임 스텁 설치 + 모듈 로드)
    data_collector_main, DataCollector, KST,
)
from data_collector.collectors import index_collector as ic


class FakeConn:
    def __init__(self, store):
        self.store = store

    async def execute(self, sql, d, code, close, rate):
        assert "ON CONFLICT (date, index_code)" in sql
        self.store[(d, code)] = (close, rate)  # UPSERT 의미 재현


class FakePool:
    def __init__(self):
        self.store = {}

    def acquire(self):
        pool = self

        class _Ctx:
            async def __aenter__(self_):
                return FakeConn(pool.store)

            async def __aexit__(self_, *a):
                return False
        return _Ctx()


class FakeDaily:
    BASE_URL = "https://kis.example"
    access_token = "tok"
    session = object()

    def _headers(self, tr):
        return {}

    async def _get_token(self):
        pass


def _ok(close, rate):
    return {"ok": True, "close": close, "change_rate": rate}


class TestUpsertAndCollect(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.pool = FakePool()
        p = patch.object(ic.db, "pool", self.pool, create=True)
        p.start()
        self.addCleanup(p.stop)
        p2 = patch("asyncio.sleep", new=AsyncMock())
        p2.start()
        self.addCleanup(p2.stop)
        self.col = ic.IndexCollector(FakeDaily())

    async def test_upsert_is_idempotent_and_updates(self):
        d = date(2026, 12, 24)
        await ic.upsert_index_row(d, "0001", 2500.0, 0.5)
        await ic.upsert_index_row(d, "0001", 2500.0, 0.5)
        self.assertEqual(len(self.pool.store), 1)
        await ic.upsert_index_row(d, "0001", 2510.5, 0.9)
        self.assertEqual(self.pool.store[(d, "0001")], (2510.5, 0.9))
        self.assertEqual(len(self.pool.store), 1)

    async def test_collect_daily_writes_both_indexes_and_reruns_safely(self):
        d = date(2026, 12, 24)
        seq = {"0001": _ok(2500.1, -0.4), "1001": _ok(800.2, 1.1)}
        async def fetch(c):
            return seq[c]
        with patch.object(self.col, "_fetch_index_price", side_effect=fetch):
            r1 = await self.col.collect_daily(d)
            r2 = await self.col.collect_daily(d)
        self.assertTrue(r1["KOSPI"]["ok"] and r1["KOSDAQ"]["ok"] and r2["KOSPI"]["ok"])
        self.assertEqual(self.pool.store, {(d, "0001"): (2500.1, -0.4), (d, "1001"): (800.2, 1.1)})

    async def test_source_failure_is_isolated_per_index_and_never_raises(self):
        d = date(2026, 12, 24)
        res = {"0001": {"ok": False, "reason": "rt_cd=1"}, "1001": _ok(800.2, 1.1)}
        async def fetch(c):
            return res[c]
        with patch.object(self.col, "_fetch_index_price", side_effect=fetch):
            r = await self.col.collect_daily(d)
        self.assertFalse(r["KOSPI"]["ok"])
        self.assertTrue(r["KOSDAQ"]["ok"])
        self.assertEqual(list(self.pool.store), [(d, "1001")])

    async def test_fetch_exception_and_db_error_do_not_raise(self):
        d = date(2026, 12, 24)
        with patch.object(self.col, "_fetch_index_price", side_effect=RuntimeError("boom")):
            r = await self.col.collect_daily(d)
        self.assertFalse(r["KOSPI"]["ok"])
        async def fetch_ok(c):
            return _ok(1.0, 0.0)
        with patch.object(self.col, "_fetch_index_price", side_effect=fetch_ok), \
             patch.object(ic, "upsert_index_row", side_effect=RuntimeError("db down")):
            r = await self.col.collect_daily(d)
        self.assertFalse(r["KOSPI"]["ok"])
        self.assertFalse(r["KOSDAQ"]["ok"])

    async def test_fetch_index_price_parses_kis_response_and_failures(self):
        class Resp:
            def __init__(self, payload):
                self.payload = payload

            async def __aenter__(self):
                return self

            async def __aexit__(self, *a):
                return False

            async def json(self):
                return self.payload

        def make(payload):
            d = FakeDaily()
            d.session = type("S", (), {"get": lambda s, *a, **k: Resp(payload)})()
            return ic.IndexCollector(d)

        good = {"rt_cd": "0", "output": {"bstp_nmix_prpr": "2512.34", "bstp_nmix_prdy_ctrt": "-0.75"}}
        self.assertEqual(await make(good)._fetch_index_price("0001"), _ok(2512.34, -0.75))
        bad = await make({"rt_cd": "1", "msg_cd": "X", "msg1": "err"})._fetch_index_price("0001")
        self.assertFalse(bad["ok"])
        zero = await make({"rt_cd": "0", "output": {"bstp_nmix_prpr": "0"}})._fetch_index_price("0001")
        self.assertFalse(zero["ok"])
        d = FakeDaily()
        d.access_token = ""
        self.assertEqual((await ic.IndexCollector(d)._fetch_index_price("0001"))["reason"], "KIS 토큰 없음")


async def _async(v):
    return v


class TestBackfill(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.pool = FakePool()
        p = patch.object(ic.db, "pool", self.pool, create=True)
        p.start()
        self.addCleanup(p.stop)

    @staticmethod
    def _fetch(code, start, end):
        base = 2500.0 if code == "0001" else 800.0
        return [{"date": date(2026, 11, 1 + i), "close": base + i, "change_rate": 0.1 * i} for i in range(0, 5)]

    async def test_backfill_idempotent_and_range_filtered(self):
        s, e = date(2026, 11, 2), date(2026, 11, 4)
        r1 = await ic.backfill_market_index(s, e, fetch_fn=self._fetch)
        n1 = len(self.pool.store)
        r2 = await ic.backfill_market_index(s, e, fetch_fn=self._fetch)
        self.assertEqual(len(self.pool.store), n1)  # 재실행해도 행 수 불변
        self.assertEqual(n1, 6)  # 3일 x 2지수, 구간 밖(11/1, 11/5) 제외
        self.assertEqual(r1["KOSPI"]["written"], 3)
        self.assertEqual(r2["KOSDAQ"]["written"], 3)
        self.assertNotIn((date(2026, 11, 1), "0001"), self.pool.store)

    async def test_dry_run_writes_nothing(self):
        r = await ic.backfill_market_index(date(2026, 11, 1), date(2026, 11, 5), fetch_fn=self._fetch, dry_run=True)
        self.assertEqual(self.pool.store, {})
        self.assertEqual(r["KOSPI"]["fetched"], 5)
        self.assertEqual(r["KOSPI"]["written"], 0)

    async def test_source_failure_isolated(self):
        def fetch(code, s, e):
            if code == "0001":
                raise RuntimeError("KRX 차단")
            return self._fetch(code, s, e)
        r = await ic.backfill_market_index(date(2026, 11, 1), date(2026, 11, 5), fetch_fn=fetch)
        self.assertIn("error", r["KOSPI"])
        self.assertEqual(r["KOSDAQ"]["written"], 5)

    async def test_pykrx_rows_compute_change_rate_when_column_missing(self):
        class DF:
            columns = ["종가"]

            def __len__(self):
                return 3

            def iterrows(self):
                for d, c in [(datetime(2026, 10, 30), 100.0), (datetime(2026, 11, 2), 110.0), (datetime(2026, 11, 3), 99.0)]:
                    yield d, {"종가": c}
        stock = type("M", (), {"get_index_ohlcv": staticmethod(lambda a, b, t: DF())})
        with patch.dict("sys.modules", {"pykrx": type("P", (), {"stock": stock}), "pykrx.stock": stock}):
            rows = ic.fetch_index_history_pykrx("0001", date(2026, 11, 1), date(2026, 11, 3))
        self.assertEqual([r["date"] for r in rows], [date(2026, 11, 2), date(2026, 11, 3)])
        self.assertEqual(rows[0]["change_rate"], 10.0)  # 시작 전 직전 거래일(10/30) 종가로 첫날 계산
        self.assertEqual(rows[1]["change_rate"], -10.0)


class TestCollectorGateIntegration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.c = DataCollector()
        self.c.kis = AsyncMock()
        self.c.daily = AsyncMock()
        self.c.index = AsyncMock()

    async def _cycle(self, y, m, d, hh, mm):
        kst_now = datetime(y, m, d, hh, mm, 0, tzinfo=KST)

        def fake_now(tz=None):
            return kst_now.replace(tzinfo=None) if tz is None else kst_now.astimezone(tz)

        async def fake_sleep(_s):
            self.c.running = False

        with patch.object(data_collector_main, "datetime") as mdt, \
             patch("asyncio.sleep", new=fake_sleep), \
             patch.object(data_collector_main.cache, "set_bot_status", new=AsyncMock()):
            mdt.now.side_effect = fake_now
            self.c.running = True
            await self.c._loop()

    async def test_kst_server_trading_day_after_16_collects_index(self):
        await self._cycle(2026, 12, 18, 16, 30)
        self.c.daily.collect_all.assert_awaited_once()
        self.c.index.collect_daily.assert_awaited_once_with(date(2026, 12, 18))

    async def _cycle_utc(self, y, m, d, hh, mm):
        utc_now = datetime(y, m, d, hh, mm, 0)  # 서버 로컬(naive) = UTC 벽시계

        def fake_now(tz=None):
            return utc_now if tz is None else utc_now.replace(tzinfo=dt_timezone.utc).astimezone(tz)

        async def fake_sleep(_s):
            self.c.running = False

        with patch.object(data_collector_main, "datetime") as mdt, \
             patch("asyncio.sleep", new=fake_sleep), \
             patch.object(data_collector_main.cache, "set_bot_status", new=AsyncMock()):
            mdt.now.side_effect = fake_now
            self.c.running = True
            await self.c._loop()

    async def test_utc_friday_16_records_friday_close_as_friday(self):
        await self._cycle_utc(2026, 12, 18, 16, 0)  # 금 16:00 UTC = 토 01:00 KST
        self.c.index.collect_daily.assert_awaited_once_with(date(2026, 12, 18))

    async def test_utc_sunday_and_holiday_16_skip_index(self):
        for args in [(2026, 12, 20, 16, 0), (2026, 12, 19, 16, 0), (2026, 12, 25, 16, 0), (2026, 12, 18, 15, 59)]:
            self.c.index.reset_mock()
            self.c.running = False
            await self._cycle_utc(*args)
            self.c.index.collect_daily.assert_not_awaited()

    async def test_utc_eve_of_holiday_records_dec24(self):
        await self._cycle_utc(2026, 12, 24, 16, 0)  # 12/24(목) 종가 = 12/25 01:00 KST 실행
        self.c.index.collect_daily.assert_awaited_once_with(date(2026, 12, 24))

    async def test_utc_index_failure_does_not_stop_daily_collection(self):
        self.c.index.collect_daily.side_effect = RuntimeError("지수 소스 장애")
        await self._cycle_utc(2026, 12, 18, 16, 0)
        self.c.daily.collect_all.assert_awaited_once()
        self.assertIsNotNone(self.c.last_daily_collect)

    async def test_non_trading_days_and_before_16_skip_index(self):
        for args in [(2026, 12, 19, 16, 30), (2026, 12, 25, 16, 30), (2026, 12, 18, 15, 59)]:
            self.c.index.reset_mock()
            self.c.running = False
            await self._cycle(*args)
            self.c.index.collect_daily.assert_not_awaited()

    async def test_index_failure_does_not_stop_daily_collection(self):
        self.c.index.collect_daily.side_effect = RuntimeError("지수 소스 장애")
        await self._cycle(2026, 12, 18, 16, 30)
        self.c.daily.collect_all.assert_awaited_once()  # 일봉은 이미 수행
        self.assertIsNotNone(self.c.last_daily_collect)  # 루프가 예외 없이 완료·상태 갱신

    async def test_index_runs_after_daily_collect(self):
        order = []
        async def daily():
            order.append("daily")

        async def index(d):
            order.append("index")
        self.c.daily.collect_all.side_effect = daily
        self.c.index.collect_daily.side_effect = index
        await self._cycle(2026, 12, 18, 16, 30)
        self.assertEqual(order, ["daily", "index"])


if __name__ == "__main__":
    unittest.main()
