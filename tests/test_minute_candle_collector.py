"""
tests/test_minute_candle_collector.py  ([AT] fix/minute-candle-collector)

배경: 예전 수집기는 현재가 조회의 당일 누적 시·고·저가를 1분봉으로 저장했고(분봉 아님), ts도 KST 벽시계를 UTC 라벨로 넣었다.
고정하는 동작
1. parse_minute_candles: stck_bsop_date+stck_cntg_hour를 KST(+09:00) tz-aware로 해석, 0·역전·장외·진행 중 분 캔들 제외.
2. get_minute_ohlcv: 실패는 None(빈 응답 []과 구분), EGW00201 백오프·토큰 만료 재발급 1회, 호출 시각은 KST.
3. 조회 실패·빈 응답이면 DB 저장을 건너뛴다(현재가 스냅샷 폴백 없음). _collect_one은 DB에 쓰지 않는다.
4. 같은 캔들을 두 번 upsert해도 행이 늘지 않는다(멱등), 누락 구간은 페이징으로 재보충한다.
5. plan_minute_budget: 호출량 계산.
6. dashboard 분봉 소비처는 신형 행(ts<=created_at, OHLC>0)만 읽는다.
"""
import sys
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

from tests import test_collector_observability as tco  # noqa: F401  (스텁 설치 + KISCollector 로드)
from tests.test_collector_observability import FakeSession, _collector, _err, KST  # noqa: E402
import data_collector.collectors.kis_collector as kc  # noqa: E402

DAY = "20261006"  # 화요일(거래일)


def row(hhmm, o=100, h=105, l=95, c=102, v=10, date=DAY):
    return {"stck_bsop_date": date, "stck_cntg_hour": hhmm + "00", "stck_oprc": str(o), "stck_hgpr": str(h),
            "stck_lwpr": str(l), "stck_prpr": str(c), "cntg_vol": str(v)}


def rows_desc(start_min, count, date=DAY, base=100):
    """start_min(KST 분 단위, 예 9*60+30)에서 count개를 최신→과거 순으로. 분마다 값이 달라진다."""
    out = []
    for i in range(count):
        m = start_min - i
        hhmm = f"{m // 60:02d}{m % 60:02d}"
        p = base + (m % 40)
        out.append(row(hhmm, o=p, h=p + 3, l=p - 3, c=p + 1, v=10 + i, date=date))
    return out


def kst(h, m, s=0, d=6):
    return datetime(2026, 10, d, h, m, s, tzinfo=KST)


class TestParse(unittest.TestCase):
    def test_kst_to_tz_aware_plus_09(self):
        cs, st, _ = kc.parse_minute_candles([row("1000")], kst(10, 5))
        self.assertEqual(len(cs), 1)
        ts = cs[0]["ts"]
        self.assertEqual(ts.utcoffset(), timedelta(hours=9))
        self.assertEqual(ts.isoformat(), "2026-10-06T10:00:00+09:00")
        # DB(timestamptz)에는 UTC 01:00 로 들어간다 = 실제 절대시각
        self.assertEqual(ts.astimezone(timezone.utc).hour, 1)
        self.assertEqual((cs[0]["open"], cs[0]["high"], cs[0]["low"], cs[0]["close"], cs[0]["volume"]),
                         (100, 105, 95, 102, 10))
        self.assertEqual(sum(st.values()), 0)

    def test_zero_negative_and_inverted_candles_excluded_and_counted(self):
        rows = [row("1000", o=0), row("1001", l=0), row("1002", c=-5), row("1003", h=90, l=95),
                row("1004", h=101, o=100, c=103),            # high < close
                row("1005", l=101, o=100),                    # low > open
                row("1006")]
        cs, st, _ = kc.parse_minute_candles(rows, kst(10, 30))
        self.assertEqual([c["ts"].minute for c in cs], [6])
        self.assertEqual(st["invalid"], 6)

    def test_in_progress_minute_not_stored(self):
        rows = [row("1005"), row("1004")]
        cs, st, _ = kc.parse_minute_candles(rows, kst(10, 5, 30))   # 10:05 봉은 10:06:00에 확정
        self.assertEqual([c["ts"].minute for c in cs], [4])
        self.assertEqual(st["unconfirmed"], 1)
        cs, st, _ = kc.parse_minute_candles(rows, kst(10, 6, 0))    # 정확히 확정 시각
        self.assertEqual([c["ts"].minute for c in cs], [4, 5])

    def test_outside_session_excluded(self):
        rows = [row("0859"), row("0900"), row("1530"), row("1531"), row("1600")]
        cs, st, _ = kc.parse_minute_candles(rows, kst(16, 30))
        self.assertEqual([c["ts"].strftime("%H%M") for c in cs], ["0900", "1530"])
        self.assertEqual(st["outside"], 3)

    def test_malformed_rows_are_counted_not_raised(self):
        rows = [{"stck_bsop_date": "", "stck_cntg_hour": ""}, {"stck_bsop_date": "2026100", "stck_cntg_hour": "10"},
                row("1000", o="abc"), {**row("1001"), "cntg_vol": ""}, None, "x", row("1002")]
        cs, st, _ = kc.parse_minute_candles(rows, kst(11, 0))
        self.assertEqual([c["ts"].minute for c in cs], [2])
        self.assertEqual(st["parse_error"], 6)

    def test_duplicate_ts_keeps_one_and_sorted(self):
        cs, _, _ = kc.parse_minute_candles([row("1002"), row("1000"), row("1002", c=103)], kst(11, 0))
        self.assertEqual([c["ts"].minute for c in cs], [0, 2])

    def test_empty_or_none(self):
        self.assertEqual(kc.parse_minute_candles(None, kst(10, 0))[0], [])
        self.assertEqual(kc.parse_minute_candles([], kst(10, 0))[0], [])


class TestGetMinuteOhlcv(unittest.IsolatedAsyncioTestCase):
    async def test_success_returns_rows_and_uses_kst_hour_and_timeout(self):
        c = _collector([{"rt_cd": "0", "output2": [row("1000")]}])
        with patch.object(kc.KISCollector, "_now_kst", staticmethod(lambda: kst(10, 5, 30))):
            out = await c.get_minute_ohlcv("005930")
        self.assertEqual(len(out), 1)
        call = c.session.calls[0]
        self.assertEqual(call["params"]["FID_INPUT_HOUR_1"], "100530")     # 서버 로컬(UTC)이 아니라 KST
        self.assertEqual(call["headers"]["tr_id"], "FHKST03010200")
        self.assertIn("timeout", call)

    async def test_empty_output_is_empty_list_not_failure(self):
        c = _collector([{"rt_cd": "0", "output2": []}])
        self.assertEqual(await c.get_minute_ohlcv("005930"), [])

    async def test_error_response_and_exception_return_none(self):
        c = _collector([_err("EGW99999", "서버오류"), RuntimeError("boom")])
        with self.assertLogs(kc.logger, level="WARNING"):
            self.assertIsNone(await c.get_minute_ohlcv("005930"))
        with self.assertLogs(kc.logger, level="ERROR"):
            self.assertIsNone(await c.get_minute_ohlcv("005930"))

    async def test_missing_output2_is_failure(self):
        c = _collector([{"rt_cd": "0"}])
        with self.assertLogs(kc.logger, level="WARNING"):
            self.assertIsNone(await c.get_minute_ohlcv("005930"))

    async def test_rate_limit_backoff_then_success(self):
        c = _collector([_err("EGW00201", "초당 거래건수를 초과"), {"rt_cd": "0", "output2": [row("1000")]}])
        sleeps = []

        async def fake_sleep(s):
            sleeps.append(s)

        with patch.object(kc.asyncio, "sleep", fake_sleep), self.assertLogs(kc.logger, level="WARNING"):
            out = await c.get_minute_ohlcv("005930")
        self.assertEqual(len(out), 1)
        self.assertEqual(sleeps, [kc.RATE_LIMIT_BACKOFF_SEC])

    async def test_token_expired_reissues_once_and_retries(self):
        c = _collector([_err("EGW00123", "기간이 만료된 token"), {"rt_cd": "0", "output2": [row("1000")]}])
        c._refresh_token = AsyncMock(return_value=True)
        with self.assertLogs(kc.logger, level="WARNING"):
            out = await c.get_minute_ohlcv("005930")
        self.assertEqual(len(out), 1)
        c._refresh_token.assert_awaited_once()

    async def test_token_expired_twice_gives_up(self):
        c = _collector([_err("EGW00123"), _err("EGW00123")])
        c._refresh_token = AsyncMock(return_value=True)
        with self.assertLogs(kc.logger, level="WARNING"):
            self.assertIsNone(await c.get_minute_ohlcv("005930"))
        c._refresh_token.assert_awaited_once()


class FakeDB:
    """stock_ohlcv upsert 모사: (symbol, ts)가 키."""
    def __init__(self):
        self.table = {}
        self.batches = 0
        self.fail = False

    async def insert_stock_ohlcv_batch(self, rows):
        self.batches += 1
        if self.fail:
            raise RuntimeError("db down")
        for sym, ts, o, h, l, cl, v in rows:
            self.table[(sym, ts)] = (o, h, l, cl, v)


def _fresh_collector(pages):
    """pages: get_minute_ohlcv가 순서대로 돌려줄 값(list|None)."""
    c = _collector([])
    c._minute_state = {}
    c.get_minute_ohlcv = AsyncMock(side_effect=list(pages))
    return c


class TestFetchAndStore(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.db = FakeDB()
        for p in (patch.object(kc.db, "insert_stock_ohlcv_batch", self.db.insert_stock_ohlcv_batch, create=True),
                  patch.object(kc.db, "insert_stock_ohlcv", AsyncMock(), create=True),
                  patch.object(kc.asyncio, "sleep", AsyncMock())):
            p.start()
            self.addCleanup(p.stop)

    async def test_saves_confirmed_candles_with_tz_aware_ts(self):
        c = _fresh_collector([rows_desc(10 * 60 + 5, 12)])          # 10:05..09:54
        res = await c._fetch_and_store_minutes("005930", kst(10, 5, 30), 1e18)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["unconfirmed"], 1)                      # 10:05 진행 중
        self.assertEqual(res["saved"], 11)
        self.assertEqual(len(self.db.table), 11)
        self.assertTrue(all(ts.utcoffset() == timedelta(hours=9) for _, ts in self.db.table))
        self.assertNotIn(("005930", kst(10, 5)), self.db.table)
        # 분마다 시·고·저가가 변한다(당일 누적값 고정이 아니다)
        opens = {v[0] for v in self.db.table.values()}
        self.assertGreater(len(opens), 5)

    async def test_failure_skips_store_and_never_falls_back_to_price_snapshot(self):
        c = _fresh_collector([None])
        c.get_price = AsyncMock(return_value={"price": 70000, "open": 69000, "high": 71000, "low": 68000, "volume": 5})
        res = await c._fetch_and_store_minutes("005930", kst(10, 5), 1e18)
        self.assertEqual(res["status"], "fail")
        self.assertEqual(self.db.table, {})
        self.assertEqual(self.db.batches, 0)
        c.get_price.assert_not_awaited()
        kc.db.insert_stock_ohlcv.assert_not_awaited()

    async def test_empty_response_skips_store(self):
        c = _fresh_collector([[]])
        res = await c._fetch_and_store_minutes("005930", kst(10, 5), 1e18)
        self.assertEqual(res["status"], "empty")
        self.assertEqual(self.db.batches, 0)

    async def test_all_invalid_candles_store_nothing_and_are_counted(self):
        c = _fresh_collector([[row("1000", o=0), row("1001", l=0)]])
        res = await c._fetch_and_store_minutes("005930", kst(10, 5), 1e18)
        self.assertEqual(res["invalid"], 2)
        self.assertEqual(res["saved"], 0)
        self.assertEqual(self.db.batches, 0)

    async def test_db_failure_reports_fail_and_does_not_advance_state(self):
        self.db.fail = True
        c = _fresh_collector([rows_desc(10 * 60, 5)])
        with self.assertLogs(kc.logger, level="ERROR"):
            res = await c._fetch_and_store_minutes("005930", kst(10, 5), 1e18)
        self.assertEqual(res["status"], "fail")
        self.assertIsNone(c._minute_state["005930"]["newest"])

    async def test_duplicate_upsert_is_idempotent(self):
        c = _fresh_collector([rows_desc(10 * 60, 8), rows_desc(10 * 60, 8)])
        await c._fetch_and_store_minutes("005930", kst(10, 5), 1e18)
        first = dict(self.db.table)
        await c._fetch_and_store_minutes("005930", kst(10, 5), 1e18)
        self.assertEqual(self.db.table, first)
        self.assertEqual(len(first), 8)

    async def test_gap_is_backfilled_with_paging_until_overlap(self):
        c = _fresh_collector([])
        st = c._minute_state_for("005930", kst(10, 40).date())
        st["newest"] = kst(10, 0)                                     # 10:00까지 저장돼 있었다
        # 10:40 현재: 1페이지 = 10:39..10:10(30개), 2페이지 = 10:09..09:40(겹침 포함)
        c.get_minute_ohlcv = AsyncMock(side_effect=[rows_desc(10 * 60 + 39, 30), rows_desc(10 * 60 + 9, 30)])
        res = await c._fetch_and_store_minutes("005930", kst(10, 40, 10), 1e18)
        self.assertEqual(res["pages"], 2)
        self.assertFalse(res["gap"])
        self.assertEqual(res["saved"], 60)
        self.assertEqual(c._minute_state["005930"]["newest"], kst(10, 39))
        # 2번째 호출의 시각 커서 = 1페이지 마지막 분 - 1분
        self.assertEqual(c.get_minute_ohlcv.await_args_list[1].args[1], "100900")

    async def test_paging_limit_marks_gap_and_next_call_continues_back(self):
        c = _fresh_collector([])
        st = c._minute_state_for("005930", kst(14, 0).date())
        st["newest"] = kst(9, 30)
        pages = [rows_desc(14 * 60 + 0 - 1, 30), rows_desc(14 * 60 - 31, 30), rows_desc(14 * 60 - 61, 30)]
        c.get_minute_ohlcv = AsyncMock(side_effect=pages)
        res = await c._fetch_and_store_minutes("005930", kst(14, 0, 10), 1e18)
        self.assertEqual(res["pages"], kc.MINUTE_MAX_PAGES)
        self.assertTrue(res["gap"])
        # newest가 저장분의 과거 끝 직전으로 내려가 다음 사이클이 이어서 메운다
        self.assertEqual(c._minute_state["005930"]["newest"], min(ts for _, ts in self.db.table) - timedelta(minutes=1))

    async def test_no_extra_pages_after_deadline(self):
        c = _fresh_collector([])
        c.get_minute_ohlcv = AsyncMock(side_effect=[rows_desc(10 * 60 + 39, 30), rows_desc(10 * 60 + 9, 30)])
        res = await c._fetch_and_store_minutes("005930", kst(10, 40, 10), -1.0)   # 이미 마감 지남
        self.assertEqual(res["pages"], 1)
        self.assertTrue(res["gap"])


class TestCollectMinutesScheduling(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.db = FakeDB()
        for p in (patch.object(kc.db, "insert_stock_ohlcv_batch", self.db.insert_stock_ohlcv_batch, create=True),
                  patch.object(kc.asyncio, "sleep", AsyncMock())):
            p.start()
            self.addCleanup(p.stop)

    async def test_outside_fetch_window_makes_no_calls(self):
        c = _fresh_collector([])
        for t in (kst(8, 59), kst(9, 0, 30), kst(15, 36), kst(12, 0, d=3)):   # 장전, 09:00 미확정, 장후, 토요일 아님→일요일 아님: 10/3 토
            agg = await c._collect_minutes(["005930"], t, kc._time.monotonic())
            self.assertEqual(agg["attempted"], 0)
        c.get_minute_ohlcv.assert_not_awaited()

    async def test_failed_symbol_skipped_retry_sooner_and_others_continue(self):
        c = _fresh_collector([])

        async def fake(sym, cursor=None):
            return None if sym == "AAA" else rows_desc(10 * 60, 5)

        c.get_minute_ohlcv = AsyncMock(side_effect=fake)
        with patch.object(kc.config, "COLLECT_INTERVAL_SEC", 60):
            agg = await c._collect_minutes(["AAA", "BBB"], kst(10, 5, 30), kc._time.monotonic())
        self.assertEqual((agg["attempted"], agg["failed"], agg["saved_symbols"]), (2, 1, 1))
        self.assertTrue(all(s == "BBB" for s, _ in self.db.table))
        now = kc._time.monotonic()
        a = c._minute_state["AAA"]["next_due"] - now
        b = c._minute_state["BBB"]["next_due"] - now
        self.assertLess(a, kc.MINUTE_RETRY_SEC + 1)
        self.assertGreater(b, kc.MINUTE_REFETCH_SEC - 5)

    async def test_symbol_not_refetched_before_interval(self):
        c = _fresh_collector([])
        c.get_minute_ohlcv = AsyncMock(return_value=rows_desc(10 * 60, 5))
        with patch.object(kc.config, "COLLECT_INTERVAL_SEC", 60):
            await c._collect_minutes(["AAA"], kst(10, 5, 30), kc._time.monotonic())
            self.assertEqual(c.get_minute_ohlcv.await_count, 1)
            agg = await c._collect_minutes(["AAA"], kst(10, 6, 30), kc._time.monotonic())
        self.assertEqual(agg["attempted"], 0)
        self.assertEqual(c.get_minute_ohlcv.await_count, 1)

    async def test_per_cycle_cap_spreads_symbols_across_cycles(self):
        syms = [f"{i:06d}" for i in range(58)]
        c = _fresh_collector([])
        c.get_minute_ohlcv = AsyncMock(return_value=rows_desc(10 * 60, 5))
        with patch.object(kc.config, "COLLECT_INTERVAL_SEC", 60):
            plan = kc.plan_minute_budget(58, 60)
            agg = await c._collect_minutes(syms, kst(10, 5, 30), kc._time.monotonic())
        self.assertEqual(agg["attempted"], plan["cap"])
        self.assertEqual(agg["due"], 58)

    async def test_final_sweep_picks_symbols_without_final_candle(self):
        c = _fresh_collector([])
        c.get_minute_ohlcv = AsyncMock(return_value=rows_desc(15 * 60 + 30, 5))
        st = c._minute_state_for("AAA", kst(15, 31).date())
        st["next_due"] = kc._time.monotonic() + 500          # 평소라면 아직 재조회 시각 전
        with patch.object(kc.config, "COLLECT_INTERVAL_SEC", 60):
            agg = await c._collect_minutes(["AAA"], kst(15, 31, 20), kc._time.monotonic())
            self.assertEqual(agg["attempted"], 1)
            self.assertTrue(c._minute_state["AAA"]["final_done"])
            agg2 = await c._collect_minutes(["AAA"], kst(15, 32, 20), kc._time.monotonic())
        self.assertEqual(agg2["attempted"], 0)

    async def test_collect_all_cycle_uses_no_price_snapshot_for_db(self):
        """collect_all 전체 경로: 현재가는 Redis 캐시로만, DB에는 분봉만 들어간다."""
        c = _fresh_collector([])
        c.get_price = AsyncMock(return_value={"price": 70000, "open": 69000, "high": 71000, "low": 68000, "volume": 99})
        c.get_minute_ohlcv = AsyncMock(return_value=rows_desc(10 * 60, 6))
        legacy = AsyncMock()
        with patch.object(kc.db, "get_watchlist_symbols", AsyncMock(return_value=["AAA"]), create=True), \
             patch.object(kc.db, "insert_stock_ohlcv", legacy, create=True), \
             patch.object(kc.cache, "set_price", AsyncMock(), create=True) as sp, \
             patch.object(kc.KISCollector, "_now_kst", staticmethod(lambda: kst(10, 5, 30))), \
             patch.object(kc.config, "COLLECT_INTERVAL_SEC", 60):
            n = await c.collect_all()
        self.assertEqual(n, 1)
        sp.assert_awaited_once()
        legacy.assert_not_awaited()
        self.assertTrue(self.db.table)
        self.assertNotIn(("AAA", kst(10, 5, 30).replace(second=0)), self.db.table)

    async def test_minute_failure_still_refreshes_redis_price_and_logs_failure(self):
        c = _fresh_collector([])
        c.get_price = AsyncMock(return_value={"price": 70000, "open": 1, "high": 2, "low": 1, "volume": 9})
        c.get_minute_ohlcv = AsyncMock(return_value=None)
        with patch.object(kc.db, "get_watchlist_symbols", AsyncMock(return_value=["AAA", "BBB"]), create=True), \
             patch.object(kc.cache, "set_price", AsyncMock(), create=True) as sp, \
             patch.object(kc.KISCollector, "_now_kst", staticmethod(lambda: kst(10, 5, 30))), \
             patch.object(kc.config, "COLLECT_INTERVAL_SEC", 60), \
             self.assertLogs(kc.logger, level="INFO") as cm:
            n = await c.collect_all()
        self.assertEqual(n, 0)
        self.assertEqual(sp.await_count, 2)                    # Redis 캐시는 계속 갱신
        self.assertEqual(self.db.table, {})
        self.assertTrue(any(r.levelno == logging_ERROR() and "insert 0건" in r.getMessage() and "조회실패 2" in r.getMessage()
                            for r in cm.records))
        self.assertEqual(c.last_minute_stats["failed"], 2)


def logging_ERROR():
    import logging
    return logging.ERROR


class TestPlanBudget(unittest.TestCase):
    def test_58_symbols_60s_fits_with_cap(self):
        p = kc.plan_minute_budget(58, 60)
        self.assertEqual(p["target_calls_per_cycle"], 6)             # ceil(58*60/600)
        self.assertEqual(p["price_pass_sec"], 37.7)                  # 58*0.65
        self.assertEqual(p["headroom_calls"], 20)                    # floor((54-37.7)/0.8)
        self.assertEqual(p["cap"], 12)                               # min(20, 2*6)
        self.assertEqual(p["final_cap"], 20)
        self.assertTrue(p["fits"])
        self.assertLessEqual(p["cycle_est_sec"], 60)

    def test_steady_state_covers_every_symbol_each_refetch_interval(self):
        for n in (10, 44, 58, 70):
            p = kc.plan_minute_budget(n, 60)
            if p["fits"]:
                self.assertGreaterEqual(p["cap"] * (600 // 60), n)

    def test_too_many_symbols_reported_as_not_fitting(self):
        p = kc.plan_minute_budget(120, 60)
        self.assertFalse(p["fits"])
        self.assertEqual(p["headroom_calls"] <= 0, True)

    def test_zero_symbols_and_shorter_interval(self):
        self.assertEqual(kc.plan_minute_budget(0, 60)["cap"], 0)
        self.assertTrue(kc.plan_minute_budget(20, 30)["cap"] >= 0)


class TestDashboardConsumers(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        import dashboard.main as dm
        self.dm = dm

    def test_true_minute_sql_shape(self):
        sql = self.dm.OHLCV_TRUE_MINUTE_SQL
        for part in ("ts <= created_at", "open > 0", "high > 0", "low > 0", "close > 0"):
            self.assertIn(part, sql)

    async def test_chart_endpoint_filters_legacy_rows_and_returns_kst_ts(self):
        captured = {}
        ts = datetime(2026, 10, 6, 1, 0, tzinfo=timezone.utc)      # = 10:00 KST

        class Conn:
            async def fetch(self, q, *a):
                captured["q"] = q
                return [{"ts": ts, "open": 1, "high": 2, "low": 1, "close": 2, "volume": 3}]

        class Acq:
            async def __aenter__(s):
                return Conn()

            async def __aexit__(s, *a):
                return False

        class Pool:
            def acquire(s):
                return Acq()

        with patch.object(self.dm, "db_pool", Pool()):
            out = await self.dm.get_stock_ohlcv.__wrapped__("005930", 5) if hasattr(self.dm.get_stock_ohlcv, "__wrapped__") \
                else await self.dm.get_stock_ohlcv("005930", 5)
        self.assertIn("ts <= created_at", captured["q"])
        self.assertEqual(out["data"][0]["ts"], "2026-10-06T10:00:00+09:00")

    async def test_indicator_and_feature_queries_filter_legacy_rows(self):
        import inspect
        src = inspect.getsource(self.dm)
        self.assertEqual(src.count("AND {OHLCV_TRUE_MINUTE_SQL} ORDER BY ts DESC LIMIT $2"), 2)


if __name__ == "__main__":
    unittest.main()
