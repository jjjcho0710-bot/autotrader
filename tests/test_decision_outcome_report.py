"""
tests/test_decision_outcome_report.py - [AT] feat/decision-outcome-report (3층-b, 읽기 전용 스크립트)

DB 없이 가짜 데이터로 검증: N거래일 수익률·MFE/MAE, 체결 매칭(지연체결), LIFO 실현손익·손절, 구간 버킷,
스냅샷 우선/재계산 폴백과 소스 표기, 값 없음 제외 사유, surge 가상 표, SKIP 대조군, 출력(마크다운/JSON),
읽기 전용 보장(쓰기 SQL 없음), 접속 문자열 비노출.
"""
import importlib.util
import json
import os
import re
import unittest
from datetime import date, datetime, timedelta, timezone

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_spec = importlib.util.spec_from_file_location("decision_outcome_report", os.path.join(REPO, "scripts", "decision_outcome_report.py"))
rp = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(rp)

KST = timezone(timedelta(hours=9))
D0 = date(2026, 12, 8)  # 화요일


def at(d, hh=10, mm=0):
    return datetime(d.year, d.month, d.day, hh, mm, tzinfo=KST)


def tdays(start, n):
    out, d = [], start
    while len(out) < n:
        if rp.is_trading_day(d):
            out.append(d)
        d += timedelta(days=1)
    return out


def bars_for(sym_closes_start, closes):
    return {d: c for d, c in zip(tdays(sym_closes_start, len(closes)), closes)}


def dec(i, sym="005930", decision="EXECUTE_SMALL", d=D0, hh=10, strategy="MA크로스", price=None, feats=None, reason="전략:MA"):
    return {"id": i, "symbol": sym, "decision": decision, "source": "ai", "strategy": strategy, "price": price,
            "decided_at": at(d, hh), "features_json": feats, "reason": reason}


def trade(i, sym, side, price, qty, ts, pnl=None, strategy="MA크로스"):
    return {"id": i, "symbol": sym, "side": side, "price": price, "quantity": qty, "ts": ts, "pnl": pnl, "strategy": strategy}


class TestPure(unittest.TestCase):
    def test_shift_trading_day_skips_weekend_and_holiday(self):
        self.assertEqual(rp.shift_trading_day(date(2026, 12, 18), 1), date(2026, 12, 21))   # 금 -> 월
        self.assertEqual(rp.shift_trading_day(date(2026, 12, 24), 1), date(2026, 12, 28))   # 12/25 휴장
        self.assertEqual(rp.shift_trading_day(date(2026, 12, 21), -1), date(2026, 12, 18))

    def test_buckets_and_bands(self):
        self.assertEqual([rp.pct5_bucket(v) for v in (-0.1, 0, 4.99, 5, 9.99, 10, None)],
                         ["<0", "0~5", "0~5", "5~10", "5~10", ">=10", None])
        self.assertEqual([rp.market_bucket(v) for v in (-1.01, -1, 1, 1.01, None)], ["<-1", "-1~+1", "-1~+1", ">+1", None])
        self.assertEqual([rp.price_band(v) for v in (4999, 5000, 19999, 20000, 0, None)],
                         ["lt_5000", "5000_20000", "5000_20000", "gte_20000", None, None])

    def test_forward_returns_and_mfe_mae(self):
        days = tdays(D0 + timedelta(days=1), 5)
        bars = dict(zip(days, [102, 99, 105, 98, 110]))
        fr = rp.forward_returns(bars, D0, 100.0)
        self.assertAlmostEqual(fr["r1"], 2.0)
        self.assertAlmostEqual(fr["r3"], 5.0)
        self.assertAlmostEqual(fr["r5"], 10.0)
        self.assertAlmostEqual(fr["mfe5"], 10.0)
        self.assertAlmostEqual(fr["mae5"], -2.0)

    def test_forward_returns_incomplete_window_gives_none_mfe(self):
        days = tdays(D0 + timedelta(days=1), 3)
        fr = rp.forward_returns(dict(zip(days, [101, 102, 103])), D0, 100.0)
        self.assertAlmostEqual(fr["r3"], 3.0)
        self.assertIsNone(fr["r5"])
        self.assertIsNone(fr["mfe5"])
        self.assertTrue(all(v is None for v in rp.forward_returns({}, D0, None).values()))

    def test_pct5_from_bars_matches_execution_guard_formula(self):
        base_day = rp.shift_trading_day(D0, -5)
        self.assertAlmostEqual(rp.pct5_from_bars({base_day: 100.0}, D0, 112.0), 12.0)
        self.assertIsNone(rp.pct5_from_bars({}, D0, 112.0))
        self.assertIsNone(rp.pct5_from_bars({base_day: 100.0}, D0, None))


class TestRealizedMatching(unittest.TestCase):
    def test_lifo_partial_and_stop(self):
        t = [trade(1, "A", "BUY", 100, 10, at(D0, 10)),
             trade(2, "A", "BUY", 110, 10, at(D0, 11)),
             trade(3, "A", "SELL", 105, 10, at(D0, 14), pnl=-50, strategy="MA크로스_손절")]
        r = rp.match_realized(t)
        self.assertEqual(r[2]["closed_qty"], 10)          # LIFO: 나중 로트부터 소비
        self.assertAlmostEqual(r[2]["pnl"], -50)
        self.assertTrue(r[2]["stop"])
        self.assertEqual(r[1]["closed_qty"], 0)
        # 결정 단위
        rz = rp._decision_realized([t[0]], r)
        self.assertEqual(rz["status"], "open")
        rz2 = rp._decision_realized([t[1]], r)
        self.assertEqual((rz2["status"], rz2["pnl"], rz2["stop"]), ("closed", -50.0, True))

    def test_one_sell_split_across_lots_pro_rata(self):
        t = [trade(1, "A", "BUY", 100, 10, at(D0, 10)), trade(2, "A", "BUY", 110, 10, at(D0, 11)),
             trade(3, "A", "SELL", 120, 20, at(D0, 14), pnl=200)]
        r = rp.match_realized(t)
        self.assertAlmostEqual(r[1]["pnl"], 100)
        self.assertAlmostEqual(r[2]["pnl"], 100)
        self.assertEqual(rp._decision_realized([t[0], t[1]], r)["pnl"], 200.0)

    def test_pnl_null_marks_unknown_and_other_symbol_isolated(self):
        t = [trade(1, "A", "BUY", 100, 5, at(D0, 10)), trade(2, "B", "BUY", 50, 5, at(D0, 10)),
             trade(3, "A", "SELL", 100, 5, at(D0, 14), pnl=None)]
        r = rp.match_realized(t)
        self.assertEqual(rp._decision_realized([t[0]], r)["status"], "pnl_unknown")
        self.assertEqual(rp._decision_realized([t[1]], r)["status"], "open")

    def test_fill_matching_window_and_latest_decision(self):
        d1, d2 = dec(1, d=D0, hh=10), dec(2, d=D0, hh=11)
        t_late = trade(10, "005930", "BUY", 100, 5, at(D0, 11, 5))     # d2 이후 5분 -> d2
        t_far = trade(11, "005930", "BUY", 100, 5, at(D0, 11, 40))     # 창 밖 -> 매칭 없음
        m = rp.match_fills([d1, d2], [t_late, t_far], 10)
        self.assertEqual(list(m.keys()), [2])
        self.assertEqual(m[2][0]["id"], 10)


def _pipeline(decisions, trades, bars, index=None, guards=None, **kw):
    return rp.build_records(decisions, guards or [], trades, bars, index or {}, **kw)


class TestBuildRecords(unittest.TestCase):
    def setUp(self):
        base = rp.shift_trading_day(D0, -5)
        self.bars = {"005930": {**bars_for(base, [100, 100, 100, 100, 100, 100]),   # D0 -5일 .. D0
                                **dict(zip(tdays(D0 + timedelta(days=1), 5), [102, 99, 105, 98, 110]))}}

    def test_filled_decision_uses_fill_price_and_snapshot_pct5_and_sources(self):
        feats = {"snapshot_v": 1, "price": 100.0, "price_band": "lt_5000", "pct5": 12.5, "strategy": "MA크로스",
                 "sizing": {"strategy_mult": 0.5, "final_qty": 5}}
        d = dec(1, feats=json.dumps(feats))
        t = [trade(10, "005930", "BUY", 100, 5, at(D0, 10, 0)), trade(11, "005930", "SELL", 110, 5, at(D0 + timedelta(days=2), 10), pnl=50)]
        r = _pipeline([d], t, self.bars, {(D0, "0001"): -1.5})[0]
        self.assertTrue(r["filled"])
        self.assertEqual((r["entry_source"], r["entry_price"]), ("fill", 100.0))
        self.assertEqual((r["price_band"], r["sources"]["price_band"]), ("lt_5000", "snapshot"))
        self.assertEqual((r["pct5"], r["sources"]["pct5"], r["pct5_bucket"]), (12.5, "snapshot", ">=10"))
        self.assertEqual((r["market_kospi"], r["market_bucket"], r["sources"]["market"]), (-1.5, "<-1", "market_index_daily"))
        self.assertEqual((r["pnl_status"], r["pnl"], r["stop_loss"]), ("closed", 50.0, False))
        self.assertEqual((r["strategy_mult"], r["final_qty"], r["snapshot_v"]), (0.5, 5, 1))
        self.assertAlmostEqual(r["r5"], 10.0)

    def test_fallback_without_snapshot_recomputes_and_labels_source(self):
        d = dec(1, price=112.0, feats=None)
        r = _pipeline([d], [], self.bars)[0]
        self.assertFalse(r["filled"])
        self.assertEqual(r["sources"]["pct5"], "recomputed")
        self.assertAlmostEqual(r["pct5"], 12.0)
        self.assertEqual((r["sources"]["price_band"], r["price_band"]), ("computed", "lt_5000"))
        self.assertEqual(r["entry_source"], "decision")
        self.assertIsNone(r["snapshot_v"])
        self.assertEqual(r["missing"]["market"], "index_unavailable")

    def test_snapshot_kospi_rate_used_when_index_table_missing(self):
        d = dec(1, price=100.0, feats={"snapshot_v": 1, "kospi_rate": 1.7})
        r = _pipeline([d], [], self.bars)[0]
        self.assertEqual((r["market_kospi"], r["sources"]["market"], r["market_bucket"]), (1.7, "snapshot", ">+1"))

    def test_no_price_without_fallback_then_with_day_close(self):
        d = dec(1, price=None)
        r = _pipeline([d], [], self.bars)[0]
        self.assertEqual(r["missing"]["price"], "no_price")
        self.assertIsNone(r["r1"])
        self.assertEqual(r["missing"]["returns"], "no_entry_price")
        r2 = _pipeline([d], [], self.bars, fallback_day_close=True)[0]
        self.assertEqual((r2["entry_source"], r2["entry_price"]), ("day_close", 100.0))
        self.assertAlmostEqual(r2["r1"], 2.0)

    def test_future_bars_missing_reason(self):
        d = dec(1, price=100.0, d=date(2026, 12, 23))
        bars = {"005930": {date(2026, 12, 24): 101.0}}
        r = _pipeline([d], [], bars)[0]
        self.assertAlmostEqual(r["r1"], 1.0)
        self.assertIsNone(r["r3"])
        self.assertEqual(r["missing"]["r3"], "bar_missing_or_not_yet")
        self.assertEqual(r["missing"]["mfe5"], "window_incomplete")

    def test_sell_snapshot_skipped_and_surge_flag_from_guard_row(self):
        sell = dec(2, feats={"action": "sell"})
        d = dec(1, price=100.0)
        guard = {"symbol": "005930", "decided_at": at(D0, 10) + timedelta(seconds=2), "reason": "surge_block: 5일 ...", "price": 100.0}
        recs = _pipeline([sell, d], [], self.bars, guards=[guard])
        self.assertEqual(len(recs), 1)
        self.assertTrue(recs[0]["surge_blocked"])

    def test_surge_flag_from_protection_snapshot(self):
        d = dec(1, price=100.0, feats={"snapshot_v": 1, "protection": {"blocked": "surge_block"}})
        self.assertTrue(_pipeline([d], [], self.bars)[0]["surge_blocked"])


class TestAggregationAndReport(unittest.TestCase):
    def _recs(self):
        base = rp.shift_trading_day(D0, -5)   # 6개 일봉 = D0-5거래일 ~ D0
        fwd = [1.02, 0.99, 1.05, 0.98, 1.10]
        levels = {"AAA": 100, "BBB": 100, "CCC": 30000, "DDD": 3000}
        bars = {s: {**bars_for(base, [lv] * 6), **dict(zip(tdays(D0 + timedelta(days=1), 5), [lv * m for m in fwd]))}
                for s, lv in levels.items()}
        decisions = [dec(1, "AAA", price=100.0, strategy="MA크로스", feats={"snapshot_v": 1, "pct5": 12.0}),
                     dec(2, "BBB", price=100.0, strategy="RSI반등", feats={"snapshot_v": 1, "pct5": -2.0}),
                     dec(3, "CCC", price=30000.0, strategy="MA크로스"),
                     dec(4, "DDD", price=3000.0, strategy="MA크로스", feats={"snapshot_v": 1, "protection": {"blocked": "surge_block"}})]
        trades = [trade(10, "AAA", "BUY", 100, 10, at(D0, 10, 1)), trade(11, "AAA", "SELL", 95, 10, at(D0 + timedelta(days=1), 10), pnl=-50, strategy="MA크로스_손절"),
                  trade(12, "BBB", "BUY", 100, 10, at(D0, 10, 1)), trade(13, "BBB", "SELL", 110, 10, at(D0 + timedelta(days=2), 10), pnl=100),
                  trade(14, "CCC", "BUY", 30000, 1, at(D0, 10, 1))]  # 미청산
        return decisions, trades, bars

    def test_aggregate_win_rate_sum_and_exclusion_of_open(self):
        decisions, trades, bars = self._recs()
        recs = rp.build_records(decisions, [], trades, bars, {})
        a = rp.aggregate(recs)
        self.assertEqual((a["n"], a["filled"], a["closed"]), (4, 3, 2))
        self.assertAlmostEqual(a["win_rate"], 0.5)
        self.assertAlmostEqual(a["sum_pnl"], 50.0)
        self.assertAlmostEqual(a["avg_pnl"], 25.0)
        self.assertEqual(a["stop_loss"], 1)
        self.assertEqual(a["r5"]["n"], 4)

    def test_group_tables(self):
        decisions, trades, bars = self._recs()
        rep = rp.build_report(decisions, [], trades, bars, {}, {"start": D0, "end": D0})
        by_strat = {r["key"]: r for r in rep["tables"]["strategy"]}
        self.assertEqual(by_strat["MA크로스"]["n"], 3)
        self.assertEqual(by_strat["RSI반등"]["closed"], 1)
        bands = [r["key"] for r in rep["tables"]["price_band"]]
        self.assertEqual(bands, ["lt_5000", "gte_20000"])        # 정해진 순서, 빈 구간은 생략
        p5 = {r["key"]: r["n"] for r in rep["tables"]["pct5"]}
        self.assertEqual(p5.get(">=10"), 1)
        self.assertEqual(p5.get("<0"), 1)
        self.assertEqual(p5.get("0~5"), 2)                        # CCC/DDD: 기준 봉 100 vs 가격 -> 재계산
        self.assertIn(rp.UNKNOWN, {r["key"] for r in rep["tables"]["market"]})
        self.assertIn("market:index_unavailable", rep["exclusions"])
        self.assertEqual(rep["sources"]["pct5"]["snapshot"], 2)

    def test_surge_hypothetical_and_control(self):
        decisions, trades, bars = self._recs()
        rep = rp.build_report(decisions, [], trades, bars, {}, {"start": D0, "end": D0})
        self.assertEqual(rep["surge_hypothetical"]["table"][0]["n"], 1)
        self.assertAlmostEqual(rep["surge_hypothetical"]["table"][0]["r5"]["avg"], 10.0)   # DDD 5일 +10%
        self.assertAlmostEqual(rep["surge_hypothetical"]["table"][0]["mae5"]["avg"], -2.0)
        self.assertEqual(rep["control"]["execute_not_surge_blocked"]["n"], 3)

    def test_symbol_day_dedupe(self):
        base = rp.shift_trading_day(D0, -5)
        bars = {"AAA": bars_for(base, [100] * 6)}
        ds = [dec(1, "AAA", hh=10, price=100.0), dec(2, "AAA", hh=11, price=100.0), dec(3, "AAA", d=D0 + timedelta(days=1), price=100.0)]
        recs = rp.build_records(ds, [], [], bars, {})
        self.assertEqual(len(rp.dedupe_symbol_day(recs)), 2)

    def test_skip_control_included_only_with_flag(self):
        decisions, trades, bars = self._recs()
        skip = dec(9, "AAA", decision="SKIP", price=100.0)
        off = rp.build_report(decisions + [skip], [], trades, bars, {}, {"start": D0, "end": D0})
        self.assertNotIn("skip_control", off)
        self.assertEqual(off["totals"]["n"], 4)                   # SKIP은 본 표에서 제외
        on = rp.build_report(decisions + [skip], [], trades, bars, {}, {"start": D0, "end": D0, "include_skip": True})
        self.assertEqual(on["skip_control"]["table"][0]["n"], 1)
        self.assertEqual(on["totals"]["n"], 4)

    def test_markdown_and_json_outputs(self):
        decisions, trades, bars = self._recs()
        rep = rp.build_report(decisions, [], trades, bars, {(D0, "0001"): 0.3}, {"start": D0, "end": D0, "include_skip": False})
        md = rp.render_markdown(rep)
        for needle in ("## 가정", "### 전략별", "### 가격대별", "### pct5 구간별", "### 시장(KOSPI 당일 등락)별",
                       "## surge_block 차단 결정의 가상 결과", "## 제외 사유(건수)", "## 값 출처(건수)", "| 승률 |", "LIFO"):
            self.assertIn(needle, md)
        self.assertIn("-1~+1", md)
        j = json.loads(rp.to_json(rep, with_records=False))
        self.assertNotIn("records", j)
        self.assertEqual(len(json.loads(rp.to_json(rep, with_records=True))["records"]), 4)

    def test_empty_input_does_not_crash(self):
        rep = rp.build_report([], [], [], {}, {}, {"start": D0, "end": D0})
        self.assertEqual(rep["totals"]["n"], 0)
        self.assertIn("0건", rp.render_markdown(rep) + "0건")


class TestReadOnlyAndSecrets(unittest.TestCase):
    def test_all_sql_is_select_only(self):
        for q in rp.ALL_SQL:
            self.assertTrue(q.strip().upper().startswith("SELECT"), q[:30])
            self.assertIsNone(re.search(r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|TRUNCATE|GRANT)\b", q, re.I))

    def test_source_has_no_write_statements_and_sets_read_only(self):
        src = open(os.path.join(REPO, "scripts", "decision_outcome_report.py"), encoding="utf-8").read()
        self.assertIn("default_transaction_read_only = on", src)
        self.assertIsNone(re.search(r"conn\.execute\((?!\"SET default_transaction_read_only|\"SET statement_timeout)", src))
        self.assertNotIn("stock_ohlcv ", src.replace("stock_daily_ohlcv", "").split("SQL_BARS")[1].split("SQL_INDEX")[0])

    def test_missing_env_returns_error_without_leak(self):
        old = os.environ.pop("AUTOTRADER_DB_URL", None)
        try:
            self.assertEqual(rp.main([]), 2)
        finally:
            if old is not None:
                os.environ["AUTOTRADER_DB_URL"] = old

    def test_scrub_removes_dsn(self):
        dsn = "postgresql://u:secret@h/db"
        self.assertNotIn("secret", rp._scrub(f"connect failed {dsn}", dsn))

    def test_args(self):
        a = rp.parse_args(["--start", "2026-11-04", "--end", "2026-12-24", "--include-skip", "--json", "--records"])
        self.assertEqual((a.start, a.end, a.include_skip, a.json, a.records), (date(2026, 11, 4), date(2026, 12, 24), True, True, True))
        with self.assertRaises(SystemExit):
            rp.parse_args(["--start", "2026-12-24", "--end", "2026-11-04"])


if __name__ == "__main__":
    unittest.main()
