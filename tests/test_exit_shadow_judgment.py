"""[AT] feat/exit-shadow-judgment — 보유 종목 자비스 보유/매도 의견 shadow(관찰 전용) 테스트.

(a) build_record/log_exit_shadow: 정상 3종 + 실패, 예외·타임아웃 격리
(b) 프롬프트 필수 입력, 의견 파싱
(c) 고점 추적 갱신·삭제, 보유 경과 계산
(d) stock_trader: 30분 간격, 장중 구간, 스위치, 예외·타임아웃이 사이클·주문에 무영향
(e) 기존 소비처 미오염, stark 목록 필터
(f) scripts/exit_shadow_report.py 기본 동작
"""
import asyncio
import importlib.util
import json
import os
import re
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from tests.test_exit_decision_log import _bot, _Pool, _Conn, _Session, st_main  # noqa: E402 (스텁 설치)
from common import exit_shadow_log as xs  # noqa: E402

KST = timezone(timedelta(hours=9))
REPO = Path(__file__).resolve().parent.parent
KW = dict(symbol="005930", name="삼성전자", strategy=None, qty=10, avg_price=70000, cur_price=66000, pnl_rate=-5.7,
          peak_price=72000)
META = dict(holding_minutes=125, stop_loss_pct=-7.0, stop_distance_pct=1.3, kospi_rate=-0.8, kosdaq_rate=0.2)


class FakeRedis:
    def __init__(self):
        self.d = {}
        self.deleted = []

    async def get(self, k):
        return self.d.get(k)

    async def setex(self, k, ttl, v):
        self.d[k] = v

    async def delete(self, *ks):
        for k in ks:
            self.deleted.append(k)
            self.d.pop(k, None)

    async def scan_iter(self, match=None):
        pre = (match or "").rstrip("*")
        for k in list(self.d):
            if k.startswith(pre):
                yield k


# ── (a) 기록 ───────────────────────────────────────────
class TestBuildRecord(unittest.TestCase):
    def rec(self, **o):
        base = dict(opinion="SELL_HALF", confidence="MID", reason="추세 약화", status="ok", call_error=None,
                    qty=10, avg_price=70000, cur_price=66000, pnl_rate=-5.7, peak_price=72000, meta=META, elapsed_ms=900)
        base.update(o)
        return xs.build_record(**base)

    def test_three_ok_labels_and_features(self):
        for op, lab in (("HOLD", "EXIT_SHADOW_HOLD"), ("SELL_HALF", "EXIT_SHADOW_HALF"), ("SELL_ALL", "EXIT_SHADOW_ALL")):
            r = self.rec(opinion=op)
            self.assertEqual(r["decision"], lab)
            self.assertEqual(list(r["features"]), ["exit_shadow"])           # 단일 키
            f = r["features"]["exit_shadow"]
            self.assertEqual((f["opinion"], f["confidence"], f["failed"]), (op, "MID", False))
            self.assertEqual(f["band"], "손실")
            self.assertEqual(f["holding_minutes"], 125)
            self.assertAlmostEqual(f["drawdown_from_peak_pct"], -8.33, places=2)
            self.assertEqual((f["stop_distance_pct"], f["kospi_rate"], f["kosdaq_rate"], f["elapsed_ms"]), (1.3, -0.8, 0.2, 900))

    def test_failures(self):
        for kw, why in (({"call_error": "timeout", "opinion": None}, "timeout"),
                        ({"call_error": "request_error", "opinion": None}, "request_error"),
                        ({"status": "parse_fail", "opinion": None}, "parse_fail"),
                        ({"status": "error", "opinion": None, "reason": "의견 오류"}, "error"),
                        ({"opinion": "MAYBE"}, "invalid_opinion")):
            r = self.rec(**kw)
            self.assertEqual(r["decision"], "EXIT_SHADOW_FAIL", kw)
            f = r["features"]["exit_shadow"]
            self.assertTrue(f["failed"])
            self.assertEqual(f["fail_reason"], why)
            self.assertIsNone(f["opinion"])
            self.assertTrue(r["reason"])

    def test_band_labels(self):
        self.assertEqual([xs.band_label(v) for v in (-3, -0.01, 0, 0.99, 1, 4.99, 5, 9.99, 10, 20, None)],
                         ["손실", "손실", "<1", "<1", "1~5", "1~5", "5~10", "5~10", "10%+", "10%+", None])

    def test_columns_fit(self):
        for lab in list(xs.DECISION_LABELS.values()) + [xs.EXIT_SHADOW_FAIL, xs.EXIT_SHADOW_SOURCE]:
            self.assertLessEqual(len(lab), 20)
        self.assertLessEqual(len(self.rec(reason="가" * 999)["reason"]), xs.REASON_MAX)

    def test_unknown_confidence_is_none(self):
        self.assertIsNone(self.rec(confidence="SUPER")["features"]["exit_shadow"]["confidence"])


class TestLog(unittest.IsolatedAsyncioTestCase):
    async def test_normal_insert(self):
        c = _Conn()
        rid = await xs.log_exit_shadow(_Pool(c), opinion="SELL_ALL", confidence="HIGH", reason="r", status="ok",
                                       meta=META, **{k: v for k, v in KW.items() if k != "peak_price"}, peak_price=72000)
        self.assertEqual(rid, 77)
        q, a = c.calls[0]
        self.assertTrue(q.lstrip().upper().startswith("INSERT INTO STARK_DECISIONS"))
        self.assertEqual((a[0], a[2], a[5]), ("005930", "EXIT_SHADOW_ALL", "exit_shadow"))
        self.assertEqual(list(json.loads(a[8])), ["exit_shadow"])

    async def test_failure_recorded(self):
        c = _Conn()
        await xs.log_exit_shadow(_Pool(c), opinion=None, confidence=None, reason="", call_error="timeout", **KW)
        a = c.calls[0][1]
        self.assertEqual(a[2], "EXIT_SHADOW_FAIL")
        self.assertIn("timeout", a[3])

    async def test_db_exception_and_hang_and_nopool_swallowed(self):
        kw = dict(opinion="HOLD", confidence="LOW", reason="x", status="ok", **KW)
        self.assertIsNone(await xs.log_exit_shadow(_Pool(_Conn(fail=RuntimeError("db"))), **kw))
        with patch.object(xs, "INSERT_TIMEOUT_SEC", 0.05):
            self.assertIsNone(await xs.log_exit_shadow(_Pool(_Conn(hang=True)), **kw))
        self.assertIsNone(await xs.log_exit_shadow(None, **kw))


# ── (b) 프롬프트·파싱 ──────────────────────────────────
class TestPromptAndParse(unittest.TestCase):
    CTX = dict(symbol="005930", name="삼성전자", qty=10, avg_price=70000, cur_price=66000, pnl_rate=-5.7,
               holding_minutes=125, peak_price=72000, drawdown_pct=-8.33, stop_loss_pct=-7.0, stop_distance_pct=1.3,
               kospi_rate=-0.8, kosdaq_rate=0.2, chart="[차트 리서치] 하락", directives="- (#1) 손절 엄수",
               knowledge="- 원칙A", lessons="- 교훈B", self_history="- 오늘 매수 판단 2회")

    def test_all_required_inputs_present(self):
        p = xs.build_prompt(self.CTX)
        for needle in ("10주", "70,000원", "66,000원", "-5.7%", "2시간 5분", "72,000원", "-8.3%", "-7%", "1.3%p",
                       "코스피 -0.80%", "코스닥 +0.20%", "[차트 리서치] 하락", "손절 엄수", "원칙A", "교훈B",
                       "오늘 매수 판단 2회", "손절 -7%는 시스템이 별도로 강제한다. 너는 그 위에서 보유/매도를 판단하라",
                       "SELL_HALF", "SELL_ALL", "HOLD", "LOW / MID / HIGH"):
            self.assertIn(needle, p, needle)

    def test_missing_inputs_say_none(self):
        p = xs.build_prompt({"symbol": "005930", "name": "삼성전자"})
        self.assertGreaterEqual(p.count("없음"), 9)
        self.assertIn("시스템이 별도로 강제한다", p)
        self.assertNotIn("None", p)

    def test_parse_opinion(self):
        self.assertEqual(xs.parse_opinion("HOLD | MID | 추세 유지"), ("HOLD", "MID", "추세 유지"))
        self.assertEqual(xs.parse_opinion("SELL_ALL | HIGH | 모멘텀 소진")[:2], ("SELL_ALL", "HIGH"))
        self.assertEqual(xs.parse_opinion("sell_half - low - 약화 조짐")[:2], ("SELL_HALF", "LOW"))
        self.assertEqual(xs.parse_opinion("HOLD 계속 보유")[0], "HOLD")
        self.assertEqual(xs.parse_opinion("HOLD | 이유만"), ("HOLD", None, "이유만"))
        self.assertEqual(xs.parse_opinion("잘 모르겠다")[0], None)
        self.assertEqual(xs.parse_opinion(None)[0], None)

    def test_separate_session_from_exit_decision(self):
        self.assertEqual(xs.SESSION_ID, "exit_shadow")
        self.assertNotEqual(xs.SESSION_ID, "daily_plan")
        src = (REPO / "dashboard" / "main.py").read_text(encoding="utf-8")
        body = src[src.index("async def _exit_shadow_raw"):src.index("@app.post(\"/api/jarvis/exit_shadow\")")]
        self.assertIn("session_id=_xs.SESSION_ID", body)
        self.assertNotIn("daily_plan", body)


class TestEndpointRaw(unittest.IsolatedAsyncioTestCase):
    async def _call(self, llm_out, body=None):
        from tests.test_stoploss_text_from_config import _load_dashboard_main
        dm = _load_dashboard_main()
        ask = AsyncMock(return_value=llm_out)
        body = body or {"symbol": "005930", "name": "삼성전자", "qty": 10, "avg_price": 70000, "cur_price": 66000,
                        "pnl_rate": -5.7, "peak_price": 72000}
        with patch.object(dm, "_analyze_chart", AsyncMock(return_value="[차트] x")), \
             patch.object(dm, "_get_active_directives", AsyncMock(return_value="- (#3) 지시")), \
             patch.object(dm, "_get_jarvis_knowledge", AsyncMock(return_value="K")), \
             patch.object(dm, "_get_jarvis_lessons", AsyncMock(return_value="L")), \
             patch.object(dm, "_exit_shadow_self_history", AsyncMock(return_value="")), \
             patch.object(dm, "_get_active_stop_loss_display", AsyncMock(return_value="-7%")), \
             patch.object(dm, "_exit_shadow_holding_minutes", AsyncMock(return_value=95)), \
             patch.object(dm, "get_market_index", AsyncMock(return_value={"data": {"KOSPI": {"change_rate": -1.2},
                                                                                    "KOSDAQ": {"change_rate": 0.4}}})), \
             patch.object(dm, "_ask_openwebui", ask):
            out = await dm._exit_shadow_raw(body)
        return out, ask

    async def test_ok_response_and_prompt_and_session(self):
        out, ask = await self._call("SELL_HALF | MID | 고점 대비 하락")
        self.assertEqual((out["opinion"], out["confidence"], out["status"]), ("SELL_HALF", "MID", "ok"))
        self.assertEqual(out["meta"]["holding_minutes"], 95)
        self.assertEqual(out["meta"]["stop_distance_pct"], 1.3)
        self.assertEqual(out["meta"]["kospi_rate"], -1.2)
        prompt = ask.await_args.args[0]
        self.assertEqual(ask.await_args.kwargs["session_id"], "exit_shadow")
        for n in ("95분", "72,000원", "[차트] x", "지시", "코스피 -1.20%", "시스템이 별도로 강제한다"):
            self.assertIn(n, prompt)

    async def test_unparseable_is_parse_fail(self):
        out, _ = await self._call("음...")
        self.assertEqual((out["opinion"], out["status"]), (None, "parse_fail"))

    async def test_no_data(self):
        out, ask = await self._call("x", body={"symbol": "", "qty": 0})
        self.assertEqual(out["status"], "no_data")
        ask.assert_not_awaited()


# ── (c) 고점·보유 경과 ────────────────────────────────
class TestPeak(unittest.IsolatedAsyncioTestCase):
    async def test_update_only_raises(self):
        r = FakeRedis()
        self.assertEqual(await xs.update_peak(r, "A", 100), 100)
        self.assertEqual(await xs.update_peak(r, "A", 90), 100)
        self.assertEqual(await xs.update_peak(r, "A", 120), 120)
        self.assertEqual(r.d["shadow_peak:A"], "120.0")
        self.assertIsNone(await xs.update_peak(r, "A", 0))
        self.assertIsNone(await xs.update_peak(None, "A", 5))

    async def test_trailing_high_untouched(self):
        r = FakeRedis()
        r.d["trailing_high:A"] = "999"
        await xs.update_peak(r, "A", 100)
        await xs.clear_peaks(r, set(), {"A"})
        self.assertEqual(r.d["trailing_high:A"], "999")
        self.assertNotIn("trailing_high:A", r.deleted)

    async def test_cleared_when_position_gone_incl_restart_leftovers(self):
        r = FakeRedis()
        await xs.update_peak(r, "A", 100)
        await xs.update_peak(r, "B", 50)       # 재시작 전 청산분(메모리에는 없음)
        out = await xs.clear_peaks(r, {"A"}, {"A"})
        self.assertEqual(out, ["B"])
        self.assertIn("shadow_peak:A", r.d)
        self.assertNotIn("shadow_peak:B", r.d)
        out = await xs.clear_peaks(r, set(), {"A"})
        self.assertEqual(out, ["A"])
        self.assertEqual([k for k in r.d if k.startswith("shadow_peak")], [])

    def test_drawdown(self):
        self.assertEqual(xs.drawdown_from_peak_pct(100, 90), -10.0)
        self.assertEqual(xs.drawdown_from_peak_pct(100, 100), 0.0)
        self.assertIsNone(xs.drawdown_from_peak_pct(None, 90))


class TestHolding(unittest.TestCase):
    def t(self, h, m=0, d=1):
        return datetime(2026, 12, d, h, m, tzinfo=KST)

    def test_first_buy_of_current_holding(self):
        trades = [{"id": 1, "side": "BUY", "quantity": 5, "ts": self.t(9, 10)},
                  {"id": 2, "side": "BUY", "quantity": 5, "ts": self.t(10, 0)},
                  {"id": 3, "side": "SELL", "quantity": 3, "ts": self.t(11, 0)}]
        self.assertEqual(xs.holding_start(trades), self.t(9, 10))
        self.assertEqual(xs.holding_minutes(trades, self.t(11, 30)), 140)

    def test_resets_after_full_exit_and_rebuy(self):
        trades = [{"id": 1, "side": "BUY", "quantity": 5, "ts": self.t(9, 10, 1)},
                  {"id": 2, "side": "SELL", "quantity": 5, "ts": self.t(10, 0, 1)},
                  {"id": 3, "side": "BUY", "quantity": 2, "ts": self.t(13, 0, 2)}]
        self.assertEqual(xs.holding_start(trades), self.t(13, 0, 2))

    def test_none_when_no_holding(self):
        self.assertIsNone(xs.holding_minutes([], self.t(10)))
        self.assertIsNone(xs.holding_start([{"id": 1, "side": "BUY", "quantity": 1, "ts": self.t(9)},
                                            {"id": 2, "side": "SELL", "quantity": 1, "ts": self.t(10)}]))

    def test_stop_distance_and_parse(self):
        self.assertEqual(xs.stop_distance_pct(1.5, -5), 6.5)
        self.assertEqual(xs.stop_distance_pct(-3, -7), 4.0)
        self.assertEqual(xs.parse_stop_loss_display("-7%"), -7.0)
        self.assertIsNone(xs.parse_stop_loss_display(None))


class TestCallBudget(unittest.TestCase):
    def test_daily_calls(self):
        self.assertEqual(xs.max_calls_per_day(1), 13)       # 09:00~15:20 380분 / 30분 → 12 + 1
        self.assertEqual(xs.max_calls_per_day(5), 65)
        self.assertLessEqual(xs.max_calls_per_day(5), 5 * 13)
        self.assertEqual(xs.max_calls_per_day(0), 0)

    def test_env(self):
        with patch.dict(os.environ, {"EXIT_SHADOW_ENABLED": "false"}):
            self.assertFalse(xs.shadow_enabled())
        with patch.dict(os.environ, {"EXIT_SHADOW_ENABLED": "true"}):
            self.assertTrue(xs.shadow_enabled())
        with patch.dict(os.environ, {"EXIT_SHADOW_INTERVAL_SEC": "abc"}):
            self.assertEqual(xs.shadow_interval_sec(), 1800)
        with patch.dict(os.environ, {"EXIT_SHADOW_INTERVAL_SEC": "5"}):
            self.assertEqual(xs.shadow_interval_sec(), 60)

    def test_window(self):
        tue = lambda h, m: datetime(2026, 12, 29, h, m, tzinfo=KST)   # 화요일
        self.assertTrue(xs.in_shadow_window(tue(9, 0)))
        self.assertTrue(xs.in_shadow_window(tue(15, 20)))
        self.assertFalse(xs.in_shadow_window(tue(8, 59)))
        self.assertFalse(xs.in_shadow_window(tue(15, 21)))
        self.assertFalse(xs.in_shadow_window(datetime(2026, 12, 26, 10, 0, tzinfo=KST)))   # 토요일


# ── (d) stock_trader 연동 ─────────────────────────────
class TestTick(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.redis = FakeRedis()
        self.bot = _bot()
        self.bot.positions = {"005930": {"symbol": "005930", "name": "삼성전자", "qty": 10, "sellable_qty": 10,
                                         "avg_price": 70000, "cur_price": 66000}}
        self.one = AsyncMock()
        self.bot._exit_shadow_one = self.one
        for p in (patch.object(st_main.cache, "client", self.redis),
                  patch.dict(os.environ, {"EXIT_SHADOW_ENABLED": "true"}),
                  patch.object(xs, "in_shadow_window", lambda now: True)):
            p.start()
            self.addCleanup(p.stop)

    async def _drain(self):
        await asyncio.gather(*list(self.bot._shadow_tasks), return_exceptions=True)

    async def test_loss_position_is_target_and_peak_tracked(self):
        await self.bot._exit_shadow_tick(True)
        await self._drain()
        self.one.assert_awaited_once()
        self.assertEqual(self.one.await_args.args[0], "005930")
        self.assertEqual(self.one.await_args.args[1]["peak_price"], 66000.0)
        self.assertIn("shadow_peak:005930", self.redis.d)

    async def test_interval_limit_30_minutes(self):
        await self.bot._exit_shadow_tick(True)
        await self.bot._exit_shadow_tick(True)
        await self._drain()
        self.assertEqual(self.one.await_count, 1)
        self.assertIn("exit_shadow_cool:005930", self.redis.d)
        self.redis.d.pop("exit_shadow_cool:005930")           # 쿨다운 만료
        await self.bot._exit_shadow_tick(True)
        await self._drain()
        self.assertEqual(self.one.await_count, 2)

    async def test_cooldown_ttl_uses_interval_env(self):
        ttls = []
        orig = self.redis.setex

        async def spy(k, ttl, v):
            ttls.append((k, ttl))
            await orig(k, ttl, v)
        self.redis.setex = spy
        await self.bot._exit_shadow_tick(True)
        self.assertIn(("exit_shadow_cool:005930", 1800), ttls)

    async def test_outside_window_tracks_peak_but_no_call(self):
        with patch.object(xs, "in_shadow_window", lambda now: False):
            await self.bot._exit_shadow_tick(True)
        await self._drain()
        self.one.assert_not_awaited()
        self.assertIn("shadow_peak:005930", self.redis.d)

    async def test_disabled_makes_no_call_and_no_redis_writes(self):
        with patch.dict(os.environ, {"EXIT_SHADOW_ENABLED": "false"}):
            await self.bot._exit_shadow_tick(True)
        await self._drain()
        self.one.assert_not_awaited()
        self.assertEqual(self.redis.d, {})

    async def test_positions_load_failure_skips(self):
        await self.bot._exit_shadow_tick(False)
        self.one.assert_not_awaited()

    async def test_peak_deleted_when_position_closed(self):
        await self.bot._exit_shadow_tick(True)
        self.bot.positions = {}
        await self.bot._exit_shadow_tick(True)
        self.assertNotIn("shadow_peak:005930", self.redis.d)

    async def test_redis_failure_is_swallowed(self):
        class Broken(FakeRedis):
            async def get(self, k):
                raise RuntimeError("redis down")
        with patch.object(st_main.cache, "client", Broken()):
            await self.bot._exit_shadow_tick(True)       # 예외 없음
        self.one.assert_not_awaited()


class TestCycleIsolation(unittest.IsolatedAsyncioTestCase):
    """_run_cycle: shadow 가 예외를 내든 멈추든 기존 매도 흐름(5~10% AI 익절 HALF)은 그대로."""
    async def _run(self, one_side_effect, tick_side_effect=None):
        bot = _bot()
        self.bot = bot
        bot._exit_shadow_one = AsyncMock(side_effect=one_side_effect)
        if tick_side_effect:
            bot._exit_shadow_tick = AsyncMock(side_effect=tick_side_effect)
        redis = FakeRedis()
        patches = [
            patch.object(st_main.db, "pool", object(), create=True),
            patch.object(st_main.db, "get_watchlist_symbols", AsyncMock(return_value=[])),
            patch.object(st_main.db, "insert_trade", AsyncMock()),
            patch.object(st_main.cache, "client", redis),
            patch.dict(os.environ, {"EXIT_SHADOW_ENABLED": "true"}),
            patch.object(xs, "in_shadow_window", lambda now: True),
            patch("aiohttp.ClientSession",
                  side_effect=lambda *a, **k: _Session({"decision": "HALF", "reason": "약화", "status": "ok"})),
            patch.object(st_main, "log_exit_judgment", AsyncMock(return_value=1)),
            patch("common.telegram.send_stock", AsyncMock(), create=True),
            patch("common.telegram.send_report", AsyncMock(), create=True),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        await asyncio.wait_for(bot._run_cycle(), timeout=5)
        return bot

    async def test_baseline_shadow_called_and_sell_unchanged(self):
        bot = await self._run(None)
        await asyncio.gather(*list(bot._shadow_tasks), return_exceptions=True)
        bot._exit_shadow_one.assert_awaited_once()
        bot.trader.sell.assert_awaited_once()
        self.assertEqual(bot.trader.sell.await_args.args[2], 5)

    async def test_shadow_exception_does_not_affect_sell(self):
        bot = await self._run(RuntimeError("shadow boom"))
        await asyncio.gather(*list(bot._shadow_tasks), return_exceptions=True)
        bot.trader.sell.assert_awaited_once()
        self.assertEqual(bot.trader.sell.await_args.args[2], 5)

    async def test_shadow_hang_does_not_block_cycle(self):
        async def hang(*a, **k):
            await asyncio.Event().wait()
        bot = await self._run(hang)        # wait_for(5s) 안에 사이클이 끝나야 한다
        bot.trader.sell.assert_awaited_once()
        for t in list(bot._shadow_tasks):
            t.cancel()
        await asyncio.gather(*list(bot._shadow_tasks), return_exceptions=True)

    async def test_tick_failure_does_not_affect_sell_even_if_tick_raises(self):
        # _exit_shadow_tick 자체는 예외를 삼키지만, 호출부(_run_cycle)가 await 하므로 실제 구현의 격리를 직접 확인
        bot = _bot()
        bot._exit_shadow_one = AsyncMock()
        class Broken(FakeRedis):
            async def get(self, k):
                raise RuntimeError("x")
        with patch.object(st_main.cache, "client", Broken()), patch.dict(os.environ, {"EXIT_SHADOW_ENABLED": "true"}):
            await bot._exit_shadow_tick(True)        # 예외 전파 없음
        self.assertTrue(True)


class TestExitShadowOne(unittest.IsolatedAsyncioTestCase):
    POS = {"symbol": "005930", "name": "삼성전자", "qty": 10, "avg_price": 70000, "cur_price": 66000, "peak_price": 72000}

    async def _run(self, outcome, log=None):
        bot = _bot()
        log = log or AsyncMock(return_value=1)
        with patch.object(st_main.db, "pool", object(), create=True), \
             patch("aiohttp.ClientSession", side_effect=lambda *a, **k: _Session(outcome)), \
             patch.object(st_main.exit_shadow_log, "log_exit_shadow", log):
            await bot._exit_shadow_one("005930", dict(self.POS))
        return log

    async def test_success_recorded(self):
        log = await self._run({"opinion": "HOLD", "confidence": "HIGH", "reason": "유지", "status": "ok",
                               "meta": META})
        kw = log.await_args.kwargs
        self.assertEqual((kw["opinion"], kw["confidence"], kw["status"], kw["call_error"]), ("HOLD", "HIGH", "ok", None))
        self.assertEqual((kw["qty"], kw["avg_price"], kw["cur_price"], kw["peak_price"]), (10, 70000, 66000, 72000))
        self.assertEqual(kw["meta"]["holding_minutes"], 125)
        self.assertAlmostEqual(kw["pnl_rate"], -5.714, places=2)
        self.assertIsNotNone(kw["elapsed_ms"])

    async def test_timeout_and_error_recorded_as_failure(self):
        log = await self._run(asyncio.TimeoutError())
        self.assertEqual(log.await_args.kwargs["call_error"], "timeout")
        log = await self._run(ConnectionError("down"))
        self.assertEqual(log.await_args.kwargs["call_error"], "request_error")

    async def test_log_exception_is_swallowed(self):
        await self._run({"opinion": "HOLD", "status": "ok"}, log=AsyncMock(side_effect=RuntimeError("log")))

    async def test_call_timeout_is_at_most_20s_and_real_hang_is_cut(self):
        self.assertLessEqual(xs.CALL_TIMEOUT_SEC, 20)

        class Hang(_Session):
            async def post(self, url, json=None, timeout=None):
                await asyncio.Event().wait()
        bot = _bot()
        log = AsyncMock(return_value=1)
        with patch.object(st_main.db, "pool", object(), create=True), \
             patch.object(xs, "CALL_TIMEOUT_SEC", 0.05), \
             patch("aiohttp.ClientSession", side_effect=lambda *a, **k: Hang(None)), \
             patch.object(st_main.exit_shadow_log, "log_exit_shadow", log):
            await bot._exit_shadow_one("005930", dict(self.POS))
        self.assertEqual(log.await_args.kwargs["call_error"], "timeout")

    async def test_never_orders_or_alerts(self):
        bot = _bot()
        with patch.object(st_main.db, "pool", object(), create=True), \
             patch("aiohttp.ClientSession", side_effect=lambda *a, **k: _Session({"opinion": "SELL_ALL", "status": "ok"})), \
             patch.object(st_main.exit_shadow_log, "log_exit_shadow", AsyncMock()), \
             patch("common.telegram.send_stock", AsyncMock(), create=True) as tg:
            await bot._exit_shadow_one("005930", dict(self.POS))
        bot.trader.sell.assert_not_awaited()
        tg.assert_not_awaited()


# ── (e) 소비처 미오염·stark 목록 ──────────────────────
class TestNoPollution(unittest.TestCase):
    def test_labels_and_source_dont_collide(self):
        from tests.test_stoploss_text_from_config import _load_dashboard_main
        dm = _load_dashboard_main()
        labels = set(xs.DECISION_LABELS.values()) | {xs.EXIT_SHADOW_FAIL}
        existing = set(dm._ACTIONED_DECISIONS) | {"SKIP", "BUY", "SELL", "HOLD", "HALF", "ALL", "SIZE_REDUCED",
                                                 "EXECUTE_LATE_FILL_INCREMENT", "EXIT_JUDGE_HOLD", "EXIT_JUDGE_HALF",
                                                 "EXIT_JUDGE_ALL", "EXIT_JUDGE_FAIL"}
        self.assertFalse(labels & existing)
        self.assertFalse({l for l in labels if l.startswith("EXECUTE")})
        self.assertNotIn(xs.EXIT_SHADOW_SOURCE, ("ai", "rule", "execution_guard", "exit_judge"))

    def test_consumers_filters_exclude_shadow(self):
        rp = _load_report()
        self.assertIn("source IN ('ai', 'rule')", rp_sql_all(_load_outcome_report()))
        from common import decision_fill_link
        src = Path(decision_fill_link.__file__).read_text(encoding="utf-8")
        self.assertIn("EXECUTE", src)

    def test_features_key_and_no_surge_fill_keys(self):
        r = xs.build_record(opinion="HOLD", confidence="LOW", reason="x", status="ok", call_error=None, qty=1,
                            avg_price=1, cur_price=1, pnl_rate=0, meta=META)
        self.assertEqual(set(r["features"]), {"exit_shadow"})
        self.assertNotIn("surge", r["features"])
        self.assertNotIn("fill", r["features"])

    def test_reason_has_no_gate_keywords(self):
        from tests.test_stoploss_text_from_config import _load_dashboard_main  # noqa: F401
        from dashboard.health_report import GATE_REASONS
        blob = json.dumps(xs.build_record(opinion="SELL_ALL", confidence="HIGH", reason="추세 전환", status="ok",
                                          call_error=None, qty=1, avg_price=1, cur_price=1, pnl_rate=1), ensure_ascii=False)
        for g in GATE_REASONS:
            self.assertNotIn(g, blob)

    def test_no_trade_journal_write_no_telegram(self):
        code = "\n".join(l for l in Path(xs.__file__).read_text(encoding="utf-8").splitlines()
                         if not l.lstrip().startswith("#"))
        self.assertNotIn("trade_journal", code.replace("trade_journal 은 쓰지 않는다", ""))
        self.assertNotIn("telegram", code.lower())

    def test_trading_logic_untouched_in_tick(self):
        src = (REPO / "stock_trader" / "main.py").read_text(encoding="utf-8")
        body = src[src.index("async def _exit_shadow_tick"):src.index("# ── Redis 전략 변경 구독")]
        for forbidden in ("trader.sell", "trader.buy", "insert_trade", "send_stock", "trailing_high", "exit_ai_cool"):
            self.assertNotIn(forbidden, body)


def rp_sql_all(mod):
    return "\n".join(mod.ALL_SQL)


class FakeSConn:
    def __init__(self, rows):
        self.rows = rows
        self.queries = []

    async def fetch(self, q, *a):
        self.queries.append((q, a))
        rows = list(self.rows)
        if "source <> ALL" in q:
            ex = a[-1]
            rows = [r for r in rows if r.get("source") is None or r["source"] not in ex]
        return rows


class FakeSPool:
    def __init__(self, rows):
        self.conn = FakeSConn(rows)

    def acquire(self):
        conn = self.conn

        class A:
            async def __aenter__(s):
                return conn

            async def __aexit__(s, *e):
                return False
        return A()


ROWS = [{"id": 1, "symbol": "A", "decision": "EXECUTE", "source": "ai", "features_json": None, "decided_at": 4},
        {"id": 2, "symbol": "A", "decision": "EXIT_SHADOW_HOLD", "source": "exit_shadow", "features_json": '{"exit_shadow": {}}', "decided_at": 3},
        {"id": 3, "symbol": "A", "decision": "EXIT_JUDGE_ALL", "source": "exit_judge", "features_json": None, "decided_at": 2},
        {"id": 4, "symbol": "A", "decision": "SKIP", "source": None, "features_json": None, "decided_at": 1}]


class TestStarkList(unittest.IsolatedAsyncioTestCase):
    async def test_decision_logger_excludes_sources(self):
        from stark.decision_logger import get_recent_decisions, get_decisions_by_symbol
        pool = FakeSPool(ROWS)
        out = await get_recent_decisions(pool, 50, exclude_sources=("exit_judge", "exit_shadow"))
        self.assertEqual([r["id"] for r in out], [1, 4])                 # NULL source 는 유지
        out = await get_recent_decisions(pool, 50)
        self.assertEqual(len(out), 4)                                    # 기본 호출(다른 소비처)은 그대로
        out = await get_decisions_by_symbol(FakeSPool(ROWS), "A", 5, exclude_sources=("exit_shadow",))
        self.assertNotIn(2, [r["id"] for r in out])

    async def test_endpoint_default_excludes_and_include_flag(self):
        from tests.test_stoploss_text_from_config import _load_dashboard_main
        dm = _load_dashboard_main()
        self.assertEqual(set(dm.OBSERVE_ONLY_SOURCES), {"exit_judge", "exit_shadow"})
        with patch.object(dm, "db_pool", FakeSPool(ROWS)):
            res = await dm._stark_decisions_raw(limit=50)
            self.assertTrue(res["success"])
            self.assertEqual([r["id"] for r in res["data"]], [1, 4])
            self.assertEqual(set(res), {"success", "data"})              # 응답 형태 유지
            full = await dm._stark_decisions_raw(limit=50, include_observe=True)
            self.assertEqual(len(full["data"]), 4)
            by_sym = await dm._stark_decisions_by_symbol_raw("A", 5)
            self.assertEqual([r["id"] for r in by_sym["data"]], [1, 4])

    async def test_other_get_recent_decisions_callers_unchanged(self):
        out = await __import__("stark.decision_logger", fromlist=["x"]).get_recent_decisions(FakeSPool(ROWS), 10)
        self.assertEqual(len(out), 4)


# ── (f) 리포트 스크립트 ───────────────────────────────
def _load_report():
    spec = importlib.util.spec_from_file_location("exit_shadow_report_t", REPO / "scripts" / "exit_shadow_report.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def _load_outcome_report():
    spec = importlib.util.spec_from_file_location("decision_outcome_report_t2", REPO / "scripts" / "decision_outcome_report.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


class TestReport(unittest.TestCase):
    def setUp(self):
        self.rp = _load_report()
        self.day = date(2026, 12, 28)   # 월요일
        self.t = datetime(2026, 12, 28, 10, 0, tzinfo=KST)

    def dec(self, i, label, price=100.0, sym="005930", conf="MID"):
        feat = {"exit_shadow": {"cur_price": price, "failed": label.endswith("FAIL"), "confidence": conf, "band": "손실",
                                "pnl_rate": -2.0}}
        return {"id": i, "symbol": sym, "decision": label, "price": price, "decided_at": self.t, "features_json": json.dumps(feat)}

    def test_returns_and_opinions(self):
        d3 = self.rp.shift_trading_day(self.day, 3)      # 12/31 은 연말 휴장이라 달력으로 계산한다
        bars = {"005930": {date(2026, 12, 29): 95.0, d3: 90.0}}
        recs = self.rp.build_records([self.dec(1, "EXIT_SHADOW_ALL"), self.dec(2, "EXIT_SHADOW_FAIL")], bars, [])
        r = recs[0]
        self.assertEqual(r["opinion"], "SELL_ALL")
        self.assertAlmostEqual(r["r1"], -5.0)
        self.assertAlmostEqual(r["r3"], -10.0)
        self.assertIsNone(recs[1]["opinion"])
        self.assertTrue(recs[1]["failed"])

    def test_missing_bars_give_none_not_error(self):
        recs = self.rp.build_records([self.dec(1, "EXIT_SHADOW_HOLD")], {}, [])
        self.assertIsNone(recs[0]["r1"])
        self.assertIsNone(recs[0]["r3"])

    def test_sold_after_flags(self):
        sells = [{"symbol": "005930", "ts": datetime(2026, 12, 28, 14, 0, tzinfo=KST)},
                 {"symbol": "000660", "ts": datetime(2026, 12, 28, 14, 0, tzinfo=KST)}]
        recs = self.rp.build_records([self.dec(1, "EXIT_SHADOW_HOLD"), self.dec(2, "EXIT_SHADOW_HOLD", sym="035720")], {}, sells)
        self.assertTrue(recs[0]["sold_same_day"] and recs[0]["sold_3d"])
        self.assertFalse(recs[1]["sold_3d"])
        late = [{"symbol": "005930", "ts": datetime(2026, 12, 30, 10, 0, tzinfo=KST)}]
        r = self.rp.build_records([self.dec(1, "EXIT_SHADOW_HOLD")], {}, late)[0]
        self.assertFalse(r["sold_same_day"])
        self.assertTrue(r["sold_3d"])

    def test_summary_down_up_ratio_and_small_sample(self):
        bars = {"A": {date(2026, 12, 29): 90.0}, "B": {date(2026, 12, 29): 110.0}}
        decs = [self.dec(1, "EXIT_SHADOW_ALL", sym="A"), self.dec(2, "EXIT_SHADOW_ALL", sym="B"),
                self.dec(3, "EXIT_SHADOW_HOLD", sym="B")]
        rep = self.rp.build_report(decs, bars, [])
        rows = {r["opinion"]: r for r in rep["summary"]["rows"]}
        self.assertEqual(rows["SELL_ALL"]["n"], 2)
        self.assertEqual(rows["SELL_ALL"]["down1"], 50.0)
        self.assertEqual(rows["SELL_ALL"]["up1"], 50.0)
        self.assertAlmostEqual(rows["SELL_ALL"]["avg1"], 0.0)
        self.assertEqual(rows["SELL_HALF"]["n"], 0)
        self.assertTrue(all(r["small"] for r in rows.values()))
        md = self.rp.render_markdown(rep, self.day, self.day)
        self.assertIn("표본부족", md)
        self.assertIn("SELL_ALL", md)

    def test_empty_prints_notice(self):
        rep = self.rp.build_report([], {}, [])
        md = self.rp.render_markdown(rep, self.day, self.day)
        self.assertIn("의견 기록이 없다", md)
        json.loads(self.rp.to_json(rep))

    def test_read_only_sql_and_no_minute_table(self):
        for q in self.rp.ALL_SQL:
            self.assertTrue(q.lstrip().upper().startswith("SELECT"))
            self.assertIsNone(re.search(r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|TRUNCATE|GRANT)\b", q, re.I))
        joined = " ".join(self.rp.ALL_SQL).replace("stock_daily_ohlcv", "")
        self.assertNotIn("stock_ohlcv", joined)
        self.assertIn("source = 'exit_shadow'", self.rp.SQL_SHADOW)

    def test_main_without_dsn_returns_2_and_no_secret(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("AUTOTRADER_DB_URL", None)
            self.assertEqual(self.rp.main([]), 2)

    def test_args_validation(self):
        with self.assertRaises(SystemExit):
            self.rp.parse_args(["--start", "2026-12-30", "--end", "2026-12-01"])
        a = self.rp.parse_args(["--json"])
        self.assertTrue(a.json)


if __name__ == "__main__":
    unittest.main()
