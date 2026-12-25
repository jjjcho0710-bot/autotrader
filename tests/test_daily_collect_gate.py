"""
tests/test_daily_collect_gate.py - [AT] fix/scan-surge-prefilter-and-collect-gate (B, C)

B) data_collector/main.py 일봉 수집 게이트: "수집 대상 봉의 날짜 D가 거래일이면, D일 16시(서버 로컬) 이후
   실행에서 수집". 거래일 판정은 서버 로컬 now.date() 기준이라 서버 TZ가 UTC든 KST든 맞다.
   운영 서버는 UTC다 — 일봉 행의 최초 insert(created_at)가 항상 D+1일 01:00~01:04 KST(= D일 16:00 UTC)다.
   그래서 금요일 16:00 UTC(토 01:00 KST) 실행은 금요일 봉을 받는 필수 실행이고, 일요일 16:00 UTC 실행은 건너뛴다.
   기존 KST 가정 테스트(TestDailyCollectGate)는 유지하고 UTC 서버 케이스(TestDailyCollectGateUtcServer)를 추가했다.
C) stock_trader/main.py: 일봉 21행 미만 skip은 동작 그대로(skip)이고 로그(종목당 하루 1회)와
   Redis 집합(health:short_history:*) 기록, 일일 점검 리포트 l) 줄이 추가된다.
"""
import unittest
from datetime import date, datetime, timezone as dt_timezone
from unittest.mock import AsyncMock, patch

from tests.test_data_collector_market_hours import (  # noqa: F401  (스텁 설치 + 모듈 로드)
    data_collector_main, DataCollector, KST,
)
from tests.test_stock_trader_buy_scan_stale_cash import (
    main as st_main, _make_bot, _FakePool, _FakeRedisClient,
)
from dashboard import health_report as hr


class TestDailyCollectGate(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.c = DataCollector()
        self.c.kis = AsyncMock()
        self.c.daily = AsyncMock()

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

    async def test_weekday_after_16_collects(self):
        await self._cycle(2026, 12, 18, 16, 30)  # 금요일
        self.c.daily.collect_all.assert_awaited_once()
        self.assertIsNotNone(self.c.last_daily_collect)

    async def test_saturday_skips(self):
        await self._cycle(2026, 12, 19, 16, 30)
        self.c.daily.collect_all.assert_not_awaited()
        self.assertIsNone(self.c.last_daily_collect)

    async def test_sunday_skips(self):
        await self._cycle(2026, 12, 20, 18, 0)
        self.c.daily.collect_all.assert_not_awaited()

    async def test_holiday_skips(self):
        await self._cycle(2026, 12, 25, 16, 30)  # 성탄절(금)
        self.c.daily.collect_all.assert_not_awaited()
        self.assertIsNone(self.c.last_daily_collect)

    async def test_weekday_before_16_skips(self):
        await self._cycle(2026, 12, 18, 15, 59)
        self.c.daily.collect_all.assert_not_awaited()

    async def test_already_collected_today_skips(self):
        self.c.last_daily_collect = datetime(2026, 12, 18, 16, 5)
        await self._cycle(2026, 12, 18, 17, 0)
        self.c.daily.collect_all.assert_not_awaited()

    async def test_minute_collection_unaffected_on_holiday_gate(self):
        # 분봉 게이트는 별개 — 장중 평일은 계속 수집한다(일봉 게이트 추가가 영향 주지 않음)
        await self._cycle(2026, 12, 18, 10, 0)
        self.c.kis.collect_all.assert_awaited_once()
        self.c.daily.collect_all.assert_not_awaited()


class TestDailyCollectGateUtcServer(unittest.IsolatedAsyncioTestCase):
    """서버 로컬 시계가 UTC(운영 실제)인 경우. datetime.now()는 UTC 벽시계 값을, datetime.now(KST)는
    같은 순간의 KST를 돌려준다. 근거: 일봉 행 최초 insert가 D+1일 01:00~01:04 KST(= D일 16:00 UTC)."""

    async def asyncSetUp(self):
        self.c = DataCollector()
        self.c.kis = AsyncMock()
        self.c.daily = AsyncMock()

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

    async def test_friday_16_utc_collects_fridays_bar(self):
        await self._cycle_utc(2026, 12, 18, 16, 0)  # 금 16:00 UTC = 토 01:00 KST
        self.c.daily.collect_all.assert_awaited_once()
        self.assertIsNotNone(self.c.last_daily_collect)

    async def test_sunday_16_utc_skips(self):
        await self._cycle_utc(2026, 12, 20, 16, 0)  # 일 16:00 UTC = 월 01:00 KST
        self.c.daily.collect_all.assert_not_awaited()
        self.assertIsNone(self.c.last_daily_collect)

    async def test_saturday_16_utc_skips(self):
        await self._cycle_utc(2026, 12, 19, 16, 0)  # 토 16:00 UTC = 일 01:00 KST
        self.c.daily.collect_all.assert_not_awaited()

    async def test_monday_16_utc_collects(self):
        await self._cycle_utc(2026, 12, 21, 16, 0)  # 월 16:00 UTC = 화 01:00 KST
        self.c.daily.collect_all.assert_awaited_once()

    async def test_christmas_16_utc_skips_but_eve_collects(self):
        await self._cycle_utc(2026, 12, 25, 16, 0)  # 12/25 휴장일 16:00 UTC
        self.c.daily.collect_all.assert_not_awaited()
        self.c.running = False
        await self._cycle_utc(2026, 12, 24, 16, 0)  # 12/24(목) 봉 = 12/25 01:00 KST 실행
        self.c.daily.collect_all.assert_awaited_once()

    async def test_before_16_utc_skips(self):
        await self._cycle_utc(2026, 12, 18, 15, 59)
        self.c.daily.collect_all.assert_not_awaited()

    async def test_utc_morning_weekday_does_not_collect_daily(self):
        # 월 00:30 UTC(= 월 09:30 KST 장중) — 분봉은 돌지만 일봉은 16시 전이라 건너뜀
        await self._cycle_utc(2026, 12, 21, 0, 30)
        self.c.daily.collect_all.assert_not_awaited()
        self.c.kis.collect_all.assert_awaited_once()

    async def test_once_per_server_day(self):
        self.c.last_daily_collect = datetime(2026, 12, 18, 16, 0)
        await self._cycle_utc(2026, 12, 18, 17, 0)
        self.c.daily.collect_all.assert_not_awaited()


class _SetRedis(_FakeRedisClient):
    def __init__(self):
        self.sets, self.ttls = {}, {}

    async def sadd(self, key, *vals):
        self.sets.setdefault(key, set()).update(vals)

    async def expire(self, key, ttl):
        self.ttls[key] = ttl

    async def smembers(self, key):
        return set(self.sets.get(key, set()))


class TestShortHistoryVisibility(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.redis = _SetRedis()
        self._patches = [
            patch.object(st_main.db, "pool", _FakePool(), create=True),
            patch.object(st_main.db, "get_watchlist_symbols",
                         AsyncMock(return_value=["005930", "000660"])),
            patch.object(st_main.cache, "client", self.redis),
            patch("aiohttp.ClientSession", side_effect=RuntimeError("network blocked in test")),
        ]
        for p in self._patches:
            p.start()
        self.addAsyncCleanup(self._stop)

    async def _stop(self):
        for p in self._patches:
            p.stop()

    def _bot(self, rows_by_symbol):
        bot = _make_bot({"cash": 1_000_000, "total": 5_000_000})
        patch.object(st_main.db, "get_recent_ohlcv",
                     AsyncMock(side_effect=lambda s, **kw: rows_by_symbol[s])).start()
        self.addCleanup(patch.stopall)
        return bot

    async def test_short_symbol_skipped_logged_and_recorded_other_unaffected(self):
        short = [{"close": 60000 + i} for i in range(10)]
        full = [{"close": 60000 + i} for i in range(25)]
        bot = self._bot({"005930": short, "000660": full})
        with self.assertLogs("stock-trader", level="INFO") as cm:
            await bot._run_cycle()
        out = "\n".join(cm.output)
        self.assertIn("[005930] 일봉 10행(<21)", out)
        self.assertNotIn("[000660] 일봉", out)
        self.assertIn("[000660] MA크로스 매수 신호 감지", out)   # 21행 이상 종목은 기존대로 신호까지 진행
        self.assertNotIn("[005930] MA크로스 매수 신호 감지", out)  # 동작 불변: 짧은 종목은 skip
        key = f"health:short_history:{datetime.now(st_main.KST).date().isoformat()}"
        self.assertEqual(self.redis.sets[key], {"005930"})
        self.assertEqual(self.redis.ttls[key], 86400 * 7)

    async def test_log_once_per_symbol_per_day_but_set_idempotent(self):
        bot = _make_bot({"cash": 1, "total": 1})
        with self.assertLogs("stock-trader", level="WARNING") as cm:
            await bot._note_short_history_skip("005930", 5)
            await bot._note_short_history_skip("005930", 5)
            await bot._note_short_history_skip("000660", 7)
        self.assertEqual(len([l for l in cm.output if "일봉" in l]), 2)

    async def test_redis_failure_never_raises(self):
        bot = _make_bot({"cash": 1, "total": 1})
        with patch.object(st_main.cache, "client", None):
            await bot._note_short_history_skip("005930", 5)  # 예외 없이 통과


class TestHealthReportShortHistory(unittest.IsolatedAsyncioTestCase):
    async def test_section_counts_symbols(self):
        r = _SetRedis()
        await r.sadd("health:short_history:2026-12-24", "005930", "000660")
        res = await hr._section_short_history(r, date(2026, 12, 24))
        self.assertEqual(res, {"count": 2, "symbols": ["000660", "005930"]})

    async def test_section_empty(self):
        res = await hr._section_short_history(_SetRedis(), date(2026, 12, 24))
        self.assertEqual(res["count"], 0)


if __name__ == "__main__":
    unittest.main()
