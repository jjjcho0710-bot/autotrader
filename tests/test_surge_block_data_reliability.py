"""
tests/test_surge_block_data_reliability.py - [AT] fix/surge-block-data-reliability

1) KIS 대체 조회(_fetch_kis_bars_for_surge): 공유 토큰 사용, 성공 / 타임아웃 재시도 / 토큰 실패 / 예외.
2) 종목별 '오늘 이전 완성 종가' Redis 캐시(TTL 6h, 오늘 봉 제외, 적중 시 KIS 미호출).
3) 진단(diag_out, shadow_features.surge_diag)과 반환 형식 호환.
4) fail-closed(surge_data_unavailable): 둘 다 계산 불가일 때만 차단, env SURGE_FAIL_CLOSED로 끔, 텔레그램 종목당 하루 1회.
5) 한쪽만 계산되면 기존 규칙대로 판정. 채팅 경로(buy_gate)는 영향 없음.
tests/__init__.py가 테스트 프로세스 기본값을 SURGE_FAIL_CLOSED=false로 두므로 여기서는 인자/env를 명시한다.
"""
import json
import os
import sys
import types
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from common import protective_rules as pr
from stark import execution_guard as eg
from tests.test_execution_guard import FakePool, FakeRedis, make_decision, make_signal
from tests.test_single_stock_cap import _positions_fn

KST = timezone(timedelta(hours=9))
TODAY = datetime.now(KST).date()


def _prev_day():
    d = TODAY
    while True:
        d -= timedelta(days=1)
        if pr.is_trading_day(d):
            return d


class _FakeTraderModule:
    """stock_trader.kis_trader 대체 — 호출 스크립트(behaviors)를 순서대로 소비한다."""
    behaviors = []
    token_calls = 0
    created = []

    class KISTrader:
        def __init__(self):
            self.access_token = ""
            _FakeTraderModule.created.append(self)

        async def _get_token(self):
            _FakeTraderModule.token_calls += 1
            self.access_token = "issued-by-trader"

        async def get_daily_ohlcv(self, symbol, start, end):
            b = _FakeTraderModule.behaviors.pop(0)
            if b == "hang":
                import asyncio
                await asyncio.Event().wait()
            if isinstance(b, Exception):
                raise b
            return b


def _candles(closes, last_date):
    out, d = [], last_date
    for c in reversed(closes):
        out.append({"date": d.strftime("%Y%m%d"), "close": c})
        d -= timedelta(days=1)
    return list(reversed(out))


class _KisFetchBase(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        _FakeTraderModule.behaviors, _FakeTraderModule.token_calls, _FakeTraderModule.created = [], 0, []
        mod = types.ModuleType("stock_trader.kis_trader")
        mod.KISTrader = _FakeTraderModule.KISTrader
        for p in (patch.dict(sys.modules, {"stock_trader.kis_trader": mod}),
                  patch.object(eg, "config", SimpleNamespace(kis_app_key="k", kis_app_secret="s")),
                  patch("asyncio.sleep", new=AsyncMock()),
                  patch.dict(os.environ, {"SURGE_KIS_TIMEOUT_SEC": "0.05"})):
            p.start()
            self.addCleanup(p.stop)


class TestKisFetch(_KisFetchBase):
    async def test_success_uses_shared_token_not_issuing_new(self):
        _FakeTraderModule.behaviors = [_candles([100] * 7, _prev_day())]
        token_fn = AsyncMock(return_value="shared-token")
        closes, latest, reason = await eg._fetch_kis_bars_for_surge("005930", 7, token_fn)
        self.assertEqual(reason, "ok")
        self.assertEqual(len(closes), 7)
        self.assertEqual(latest, _prev_day())
        self.assertEqual(_FakeTraderModule.token_calls, 0)               # 신규 발급 없음
        self.assertEqual(_FakeTraderModule.created[0].access_token, "shared-token")
        token_fn.assert_awaited_once()

    async def test_without_token_fn_falls_back_to_trader_token(self):
        _FakeTraderModule.behaviors = [_candles([100] * 7, _prev_day())]
        _c, _l, reason = await eg._fetch_kis_bars_for_surge("005930", 7)
        self.assertEqual(reason, "ok")
        self.assertEqual(_FakeTraderModule.token_calls, 1)

    async def test_timeout_then_retry_succeeds(self):
        _FakeTraderModule.behaviors = ["hang", _candles([100] * 7, _prev_day())]
        closes, _l, reason = await eg._fetch_kis_bars_for_surge("005930", 7, AsyncMock(return_value="t"))
        self.assertEqual(reason, "ok")
        self.assertEqual(len(closes), 7)
        self.assertEqual(len(_FakeTraderModule.created), 2)              # 2회 시도

    async def test_timeout_both_attempts(self):
        _FakeTraderModule.behaviors = ["hang", "hang"]
        closes, latest, reason = await eg._fetch_kis_bars_for_surge("005930", 7, AsyncMock(return_value="t"))
        self.assertEqual((closes, latest, reason), ([], None, "timeout"))

    async def test_token_failure(self):
        closes, latest, reason = await eg._fetch_kis_bars_for_surge("005930", 7, AsyncMock(return_value=""))
        self.assertEqual((closes, latest, reason), ([], None, "token"))
        self.assertEqual(_FakeTraderModule.behaviors, [])

    async def test_exception_then_ok_and_exception_twice(self):
        _FakeTraderModule.behaviors = [RuntimeError("boom"), _candles([100] * 7, _prev_day())]
        _c, _l, reason = await eg._fetch_kis_bars_for_surge("005930", 7, AsyncMock(return_value="t"))
        self.assertEqual(reason, "ok")
        _FakeTraderModule.behaviors = [RuntimeError("a"), RuntimeError("b")]
        self.assertEqual((await eg._fetch_kis_bars_for_surge("005930", 7, AsyncMock(return_value="t")))[2], "exception")

    async def test_empty_response_is_insufficient(self):
        _FakeTraderModule.behaviors = [[], []]
        self.assertEqual((await eg._fetch_kis_bars_for_surge("005930", 7, AsyncMock(return_value="t")))[2], "insufficient")

    async def test_no_kis_keys_is_token_reason(self):
        with patch.object(eg, "config", SimpleNamespace(kis_app_key="", kis_app_secret="")):
            self.assertEqual((await eg._fetch_kis_bars_for_surge("005930", 7))[2], "token")


class TestEnvHelpers(unittest.TestCase):
    def test_timeout_default_and_override(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("SURGE_KIS_TIMEOUT_SEC", None)
            self.assertEqual(eg.surge_kis_timeout_sec(), 6.0)
        for v, exp in (("9", 9.0), ("abc", 6.0), ("0", 6.0), ("-1", 6.0)):
            with patch.dict(os.environ, {"SURGE_KIS_TIMEOUT_SEC": v}):
                self.assertEqual(eg.surge_kis_timeout_sec(), exp)

    def test_fail_closed_default_true_and_off_values(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("SURGE_FAIL_CLOSED", None)
            self.assertTrue(eg.surge_fail_closed_enabled())
        for v in ("false", "0", "no", "OFF"):
            with patch.dict(os.environ, {"SURGE_FAIL_CLOSED": v}):
                self.assertFalse(eg.surge_fail_closed_enabled())
        for v in ("true", "1", ""):
            with patch.dict(os.environ, {"SURGE_FAIL_CLOSED": v}):
                self.assertTrue(eg.surge_fail_closed_enabled())


def _empty_db_pool():
    return FakePool()  # 일봉 없음 -> DB 경로 insufficient -> KIS 대체 조회


class TestCheckSurgeBlockReliability(unittest.IsolatedAsyncioTestCase):
    async def _check(self, price, kis_ret, *, redis=None, fail_closed=False, pool=None, diag=None):
        with patch.object(eg, "_fetch_kis_bars_for_surge", AsyncMock(return_value=kis_ret)) as m:
            r = await eg.check_surge_block("005930", price, pool=pool or _empty_db_pool(), redis=redis,
                                           fail_closed=fail_closed, diag_out=diag)
        return r, m

    async def test_kis_success_blocks_and_caches_only_prior_closes(self):
        redis = FakeRedis()
        # 마지막 봉이 오늘(장중 120) — 캐시에는 오늘 봉이 섞이면 안 된다
        kis = ([100] * 6 + [120], TODAY, "ok")
        diag = {}
        r, _m = await self._check(112, kis, redis=redis, diag=diag)
        self.assertEqual(r["blocked"], "surge_block")                      # 현재가 112 vs 100 = +12%
        key = f"stark:surge_block:prior_closes:005930:{TODAY.isoformat()}"
        self.assertEqual(json.loads(redis.store[key]), [100.0] * 6)       # 오늘 봉(120) 제외
        self.assertEqual(redis.ttls[key], 6 * 60 * 60)
        self.assertEqual((diag["source"], diag["reason"], diag["cache"]), ("kis", "ok", False))
        self.assertAlmostEqual(diag["pct5"], 12.0)

    async def test_cache_hit_skips_kis(self):
        key = f"stark:surge_block:prior_closes:005930:{TODAY.isoformat()}"
        redis = FakeRedis({key: json.dumps([100.0] * 6)})
        diag = {}
        r, m = await self._check(103, ([], None, "timeout"), redis=redis, diag=diag)
        self.assertIsNone(r)
        m.assert_not_awaited()
        self.assertTrue(diag["cache"])
        self.assertEqual((diag["source"], diag["reason"]), ("kis", "ok"))

    async def test_failed_kis_is_not_cached(self):
        redis = FakeRedis()
        await self._check(103, ([], None, "timeout"), redis=redis)
        self.assertEqual(redis.store, {})

    async def test_fail_closed_blocks_when_both_unavailable(self):
        diag = {}
        r, _ = await self._check(103, ([], None, "timeout"), fail_closed=True, diag=diag)
        self.assertEqual(r["blocked"], "surge_data_unavailable")
        self.assertTrue(r["reason"].startswith("surge_data_unavailable"))
        self.assertEqual(diag["reason"], "timeout")
        self.assertEqual(diag["source"], "none")
        self.assertIsNone(diag["pct5"])
        self.assertEqual(r["diag"]["reason"], "timeout")

    async def test_fail_open_default_unchanged(self):
        r, _ = await self._check(103, ([], None, "timeout"), fail_closed=False)
        self.assertIsNone(r)

    async def test_reasons_propagate(self):
        for kis_reason in ("token", "exception", "timeout", "insufficient"):
            diag = {}
            await self._check(103, ([], None, kis_reason), fail_closed=True, diag=diag)
            self.assertEqual(diag["reason"], kis_reason)

    async def test_legacy_two_tuple_kis_double_still_works(self):
        r, _ = await self._check(112, ([100] * 7, _prev_day()))          # 구 시그니처 (closes, latest)
        self.assertEqual(r["blocked"], "surge_block")

    async def test_one_side_only_pct1_blocks_even_fail_closed(self):
        # 직전 종가 3개 -> pct5 None, pct1만 계산: 기존 규칙대로 판정(데이터 없음이 아니므로 fail-closed 아님)
        kis = ([100, 100, 100], _prev_day(), "ok")
        diag = {}
        r, _ = await self._check(108, kis, fail_closed=True, diag=diag)
        self.assertEqual(r["blocked"], "surge_block")
        self.assertIsNone(diag["pct5"])
        self.assertAlmostEqual(diag["pct1"], 8.0)
        self.assertEqual(diag["reason"], "ok")

    async def test_one_side_only_pct1_passes_when_below(self):
        kis = ([100, 100, 100], _prev_day(), "ok")
        r, _ = await self._check(103, kis, fail_closed=True)
        self.assertIsNone(r)

    async def test_db_path_diag(self):
        dates, d = [], TODAY
        while len(dates) < 7:
            d -= timedelta(days=1)
            if pr.is_trading_day(d):
                dates.append(d)
        pool = FakePool(daily_closes={"005930": [100] * 7}, daily_close_dates={"005930": list(reversed(dates))})
        diag = {}
        with patch.object(eg, "_fetch_kis_bars_for_surge", AsyncMock()) as m:
            r = await eg.check_surge_block("005930", 103, pool=pool, fail_closed=True, diag_out=diag)
        self.assertIsNone(r)
        m.assert_not_awaited()
        self.assertEqual((diag["source"], diag["reason"]), ("db", "ok"))
        self.assertAlmostEqual(diag["pct5"], 3.0)

    async def test_stale_db_then_kis_failure_reports_kis_reason(self):
        old = [TODAY - timedelta(days=60 - i) for i in range(7)]
        pool = FakePool(daily_closes={"005930": [100] * 7}, daily_close_dates={"005930": old})
        diag = {}
        r, _ = await self._check(103, ([], None, "token"), pool=pool, fail_closed=True, diag=diag)
        self.assertEqual(r["blocked"], "surge_data_unavailable")
        self.assertEqual(diag["db_reason"], "stale")
        self.assertEqual(diag["reason"], "token")

    async def test_db_exception_then_kis_failure(self):
        pool = FakePool(raise_on_daily_closes=True)
        diag = {}
        r, _ = await self._check(103, ([], None, "exception"), pool=pool, fail_closed=True, diag=diag)
        self.assertEqual(r["blocked"], "surge_data_unavailable")
        self.assertEqual(diag["db_reason"], "exception")

    async def test_diag_logged_in_one_line(self):
        with self.assertLogs("stark.execution_guard", level="INFO") as cm:
            await self._check(103, ([], None, "timeout"), fail_closed=True)
        line = [m for m in cm.output if "surge_block 판정" in m][0]
        for part in ("pct5=None", "pct1=None", "source=none", "reason=timeout", "surge_data_unavailable"):
            self.assertIn(part, line)


class _Env:
    def __init__(self, kis_ret=([], None, "timeout")):
        self.orders, self.sent, self.journal = [], [], []
        self.pool = FakePool()
        self.redis = FakeRedis()
        self.kis_ret = kis_ret
        self.signal = None

    async def run(self, price=100, token_fn=None, symbol="005930"):
        async def kis_order(sym, p, qty, is_buy):
            self.orders.append(qty)
            return {"success": True}

        async def tg(text):
            self.sent.append(text)

        async def jr(*a, **k):
            self.journal.append(a)

        async def name(sym):
            return "삼성전자"
        self.signal = make_signal(price=price, qty=1, symbol=symbol)
        eg.reset_buy_lock()
        with patch.object(pr, "realized_pnl_today", AsyncMock(return_value=0.0)), \
             patch.object(eg, "_fetch_kis_bars_for_surge", AsyncMock(return_value=self.kis_ret)):
            return await eg.execute(
                self.signal, make_decision(), pool=self.pool, redis=self.redis, kis_order_fn=kis_order,
                send_telegram_fn=tg, log_journal_fn=jr, save_trade_memory_fn=None, code_to_name_fn=name,
                get_positions_fn=_positions_fn(10_000_000), get_kis_token_fn=token_fn)


class TestExecuteFailClosed(unittest.IsolatedAsyncioTestCase):
    async def test_blocks_records_skip_and_alerts_once_per_symbol(self):
        e = _Env()
        with patch.dict(os.environ, {"SURGE_FAIL_CLOSED": "true"}):
            r = await e.run()
            r2 = await e.run()                         # 같은 종목 재시도
            await e.run(symbol="000660")               # 다른 종목
        self.assertEqual(r["blocked"], "surge_data_unavailable")
        self.assertFalse(r["executed"])
        self.assertEqual(r2["blocked"], "surge_data_unavailable")
        self.assertEqual(e.orders, [])
        self.assertTrue(any(isinstance(a, str) and a.startswith("surge_data_unavailable")
                            for a in e.pool._conn.decisions[0]))
        self.assertEqual(e.journal[0][6], "SKIP")
        self.assertEqual(len(e.sent), 2)               # 005930 1회 + 000660 1회 (종목당 하루 1회)
        self.assertIn("005930", e.sent[0])
        self.assertIn("000660", e.sent[1])

    async def test_env_off_keeps_fail_open_and_buys(self):
        e = _Env()
        with patch.dict(os.environ, {"SURGE_FAIL_CLOSED": "0"}):
            r = await e.run()
        self.assertNotEqual(r.get("blocked"), "surge_data_unavailable")
        self.assertEqual(e.orders, [1])

    async def test_diag_lands_in_shadow_features(self):
        e = _Env()
        with patch.dict(os.environ, {"SURGE_FAIL_CLOSED": "true"}):
            await e.run()
        d = e.signal["shadow_features"]["surge_diag"]
        self.assertEqual((d["source"], d["reason"], d["pct5"], d["pct1"]), ("none", "timeout", None, None))

    async def test_diag_recorded_on_normal_pass_and_existing_features_kept(self):
        e = _Env(kis_ret=([100] * 7, _prev_day(), "ok"))
        with patch.dict(os.environ, {"SURGE_FAIL_CLOSED": "true"}):
            r = await e.run(price=103)
        self.assertEqual(e.orders, [1])
        d = e.signal["shadow_features"]["surge_diag"]
        self.assertEqual((d["source"], d["reason"]), ("kis", "ok"))
        self.assertAlmostEqual(d["pct5"], 3.0)

    async def test_existing_surge_block_still_wins_and_carries_diag(self):
        e = _Env(kis_ret=([100] * 7, _prev_day(), "ok"))
        with patch.dict(os.environ, {"SURGE_FAIL_CLOSED": "true"}):
            r = await e.run(price=112)
        self.assertEqual(r["blocked"], "surge_block")
        self.assertEqual(e.orders, [])
        self.assertEqual(e.signal["shadow_features"]["surge_diag"]["reason"], "ok")

    async def test_token_fn_is_forwarded_to_check(self):
        e = _Env()
        token_fn = AsyncMock(return_value="t")
        with patch.dict(os.environ, {"SURGE_FAIL_CLOSED": "true"}), \
             patch.object(eg, "check_surge_block", AsyncMock(return_value=None)) as m:
            await e.run(token_fn=token_fn)
        self.assertIs(m.await_args.kwargs["get_kis_token_fn"], token_fn)
        self.assertTrue(m.await_args.kwargs["fail_closed"])

    async def test_non_stock_trader_bot_not_checked(self):
        # 적용 조건은 기존과 같다(is_buy and bot == "stock_trader")
        e = _Env()
        with patch.dict(os.environ, {"SURGE_FAIL_CLOSED": "true"}), \
             patch.object(eg, "check_surge_block", AsyncMock(return_value=None)) as m:
            eg.reset_buy_lock()
            sig = make_signal(bot="other_bot")
            await eg.execute(sig, make_decision(), pool=e.pool, redis=e.redis,
                             kis_order_fn=AsyncMock(return_value={"success": True}),
                             send_telegram_fn=AsyncMock(), log_journal_fn=AsyncMock(),
                             save_trade_memory_fn=None, code_to_name_fn=AsyncMock(return_value="x"))
        m.assert_not_awaited()


class TestOtherPathsUntouched(unittest.IsolatedAsyncioTestCase):
    async def test_chat_buy_gate_never_calls_surge_check(self):
        with patch.dict(os.environ, {"SURGE_FAIL_CLOSED": "true"}), \
             patch.object(eg, "check_surge_block", AsyncMock(return_value=None)) as m:
            await eg.buy_gate("005930", 100, pool=FakePool(), redis=FakeRedis(), allow_missing_deps=True)
        m.assert_not_awaited()

    def test_dashboard_wires_shared_token(self):
        src = open(os.path.join(os.path.dirname(__file__), "..", "dashboard", "main.py"), encoding="utf-8").read()
        self.assertIn("get_kis_token_fn=get_kis_token", src)


if __name__ == "__main__":
    unittest.main()
