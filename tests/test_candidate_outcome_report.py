"""[AT] feat/candidate-outcome-report — 후보 1분봉 경로 판정 리포트(scripts/candidate_outcome_report.py), DB 없이 검증."""
import importlib.util
import re
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("candidate_outcome_report_mod", REPO / "scripts" / "candidate_outcome_report.py")
cr = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cr)

KST = timezone(timedelta(hours=9))
DAY = date(2026, 12, 29)
AFTER_CLOSE = datetime(2026, 12, 30, 9, 0, tzinfo=KST)


def kdt(h, m, day=DAY):
    return datetime(day.year, day.month, day.day, h, m, tzinfo=KST)


def bar(ts, o, h=None, l=None, c=None):
    return {"ts": ts, "open": o, "high": h if h is not None else o, "low": l if l is not None else o,
            "close": c if c is not None else o}


def flat_day(start_h=9, start_m=0, price=100.0, end=(15, 20)):
    """start부터 end까지 매분 봉(가격 고정)."""
    out, t = [], kdt(start_h, start_m)
    stop = kdt(*end)
    while t <= stop:
        out.append(bar(t, price))
        t += timedelta(minutes=1)
    return out


def dec(i, symbol, decision, at, reason="전략:MA크로스 | x", price=None, name="n"):
    return {"id": i, "symbol": symbol, "name": name, "decision": decision, "reason": reason, "price": price,
            "decided_at": at}


class TestSimulatePath(unittest.TestCase):
    def path(self, *rows):
        return [bar(kdt(10, i), *r) for i, r in enumerate(rows)]

    def test_target_first(self):
        r = cr.simulate_path(self.path((100,), (101, 103.2, 100.5, 103), (100, 100, 97, 97)), 3, 2, 0.25)
        self.assertEqual(r["outcome"], "target")
        self.assertAlmostEqual(r["gross"], 3.0)
        self.assertAlmostEqual(r["net"], 2.75)

    def test_stop_first(self):
        r = cr.simulate_path(self.path((100,), (100, 100.5, 97.9, 98), (98, 104, 98, 104)), 3, 2, 0.25)
        self.assertEqual(r["outcome"], "stop")
        self.assertAlmostEqual(r["net"], -2.25)

    def test_same_bar_both_touched_stop_wins(self):
        r = cr.simulate_path(self.path((100, 100, 100, 100), (100, 103.5, 97.5, 100)), 3, 2, 0.25)
        self.assertEqual(r["outcome"], "stop")

    def test_entry_bar_itself_counts(self):
        """진입 분봉의 고가/저가도 판정에 포함된다(시가 진입 후 같은 분 안에서 움직임)."""
        r = cr.simulate_path(self.path((100, 103, 100, 102)), 3, 2, 0.25)
        self.assertEqual(r["outcome"], "target")

    def test_exact_touch_counts(self):
        self.assertEqual(cr.simulate_path(self.path((100, 100, 98.0, 99)), 3, 2, 0)["outcome"], "stop")
        self.assertEqual(cr.simulate_path(self.path((100, 105, 100, 104)), 5, 2, 0)["outcome"], "target")

    def test_time_expiry_uses_last_close_and_cost(self):
        r = cr.simulate_path(self.path((100,), (100, 101, 99, 100.5), (100.5, 102, 99.5, 101.0)), 3, 2, 0.25)
        self.assertEqual(r["outcome"], "time")
        self.assertAlmostEqual(r["gross"], 1.0)
        self.assertAlmostEqual(r["net"], 0.75)

    def test_each_target_independent(self):
        p = self.path((100,), (100, 104.2, 99.5, 104), (104, 104, 97, 97))
        res = {t: cr.simulate_path(p, t, 2, 0.25)["outcome"] for t in (3, 4, 5)}
        self.assertEqual(res, {3: "target", 4: "target", 5: "stop"})


class TestBreakEven(unittest.TestCase):
    def test_values_match_spec(self):
        self.assertAlmostEqual(cr.break_even_win_rate(3, 2, 0.25), 45.0)
        self.assertAlmostEqual(cr.break_even_win_rate(4, 2, 0.25), 37.5)
        self.assertAlmostEqual(cr.break_even_win_rate(5, 2, 0.25), 32.142857, places=4)


class TestSelectPath(unittest.TestCase):
    def test_normal(self):
        bars = flat_day()
        path, why = cr.select_path(bars, kdt(10, 0), AFTER_CLOSE)
        self.assertIsNone(why)
        self.assertEqual(path[0]["ts"], kdt(10, 1))          # 결정 이후 첫 분봉
        self.assertEqual(path[-1]["ts"], kdt(15, 20))

    def test_excludes_bars_after_1520_and_before_decision(self):
        bars = flat_day(end=(15, 30))
        path, _ = cr.select_path(bars, kdt(10, 0), AFTER_CLOSE)
        self.assertEqual(path[-1]["ts"], kdt(15, 20))
        self.assertTrue(all(b["ts"] > kdt(10, 0) for b in path))

    def test_pre_open_decision_enters_at_open(self):
        path, why = cr.select_path(flat_day(), kdt(8, 30), AFTER_CLOSE)
        self.assertIsNone(why)
        self.assertEqual(path[0]["ts"], kdt(9, 0))

    def test_no_bars(self):
        self.assertEqual(cr.select_path([], kdt(10, 0), AFTER_CLOSE)[1], "분봉 없음(결정 이후)")
        only_before = [b for b in flat_day() if b["ts"] <= kdt(10, 0)]
        self.assertEqual(cr.select_path(only_before, kdt(10, 0), AFTER_CLOSE)[1], "분봉 없음(결정 이후)")

    def test_zero_ohlc_rows_ignored(self):
        bars = [bar(kdt(10, 1), 0, 0, 0, 0)] + flat_day(10, 2)
        path, _ = cr.select_path(bars, kdt(10, 0), AFTER_CLOSE)
        self.assertEqual(path[0]["ts"], kdt(10, 2))

    def test_entry_gap_too_late(self):
        bars = flat_day(10, 30)
        path, why = cr.select_path(bars, kdt(10, 0), AFTER_CLOSE)
        self.assertIsNone(path)
        self.assertIn("진입 분봉 지연", why)

    def test_sparse_coverage_excluded(self):
        bars = [b for i, b in enumerate(flat_day()) if i % 10 == 0]      # 10%만 존재
        path, why = cr.select_path(bars, kdt(9, 0), AFTER_CLOSE, max_gap_min=30)
        self.assertIsNone(path)
        self.assertIn("분봉 부족", why)

    def test_after_close_decision_and_open_session(self):
        self.assertEqual(cr.select_path(flat_day(), kdt(15, 20), AFTER_CLOSE)[1], "마감(15:20) 이후 결정")
        self.assertEqual(cr.select_path(flat_day(), kdt(10, 0), kdt(12, 0))[1], "당일 장 미마감(경로 미완료)")

    def test_utc_timestamps_converted(self):
        bars = [dict(b, ts=b["ts"].astimezone(timezone.utc)) for b in flat_day()]
        path, why = cr.select_path(bars, kdt(10, 0).astimezone(timezone.utc), AFTER_CLOSE)
        self.assertIsNone(why)
        self.assertEqual(path[0]["ts"], kdt(10, 1))


class TestSurgeClassification(unittest.TestCase):
    def daily(self, closes, end=date(2026, 12, 28)):
        """closes 마지막이 end일(직전 거래일) 종가."""
        out, d = [], end
        for c in reversed(closes):
            while d.weekday() >= 5:
                d -= timedelta(days=1)
            out.append((d, c))
            d -= timedelta(days=1)
        return list(reversed(out))

    def test_five_day_surge(self):
        lab, p5, p1 = cr.classify_surge(self.daily([100, 100, 100, 100, 100, 100]), DAY, 110)
        self.assertEqual(lab, "급등")
        self.assertAlmostEqual(p5, 10.0)

    def test_one_day_surge(self):
        lab, _, p1 = cr.classify_surge(self.daily([100, 100, 100, 100, 100, 100]), DAY, 107)
        self.assertEqual(lab, "급등")
        self.assertAlmostEqual(p1, 7.0)

    def test_not_surge(self):
        self.assertEqual(cr.classify_surge(self.daily([100] * 6), DAY, 106)[0], "비급등")

    def test_matches_protective_rules_formula(self):
        from common.protective_rules import surge_pcts
        base = [100, 101, 102, 103, 104, 105]
        _, p5, p1 = cr.classify_surge(self.daily(base), DAY, 108)
        e5, e1 = surge_pcts(base, 108)
        self.assertEqual((p5, p1), (e5, e1))

    def test_same_day_bar_not_used_as_base(self):
        rows = self.daily([100] * 6) + [(DAY, 150.0)]
        self.assertEqual(cr.classify_surge(rows, DAY, 101)[0], "비급등")

    def test_unknown_when_no_or_stale_daily(self):
        self.assertEqual(cr.classify_surge([], DAY, 100)[0], "미상")
        self.assertEqual(cr.classify_surge(self.daily([100] * 6, end=date(2026, 12, 10)), DAY, 100)[0], "미상")
        self.assertEqual(cr.classify_surge(self.daily([100] * 6), DAY, None)[0], "미상")

    def test_partial_history_uses_available_pct(self):
        lab, p5, p1 = cr.classify_surge(self.daily([100, 100]), DAY, 108)
        self.assertIsNone(p5)
        self.assertEqual(lab, "급등")


class TestDedupe(unittest.TestCase):
    def test_first_row_per_symbol_day(self):
        ds = [dec(3, "A", "SKIP", kdt(11, 0)), dec(1, "A", "EXECUTE", kdt(9, 30)), dec(2, "B", "SKIP", kdt(9, 40)),
              dec(4, "A", "SKIP", kdt(9, 30, day=date(2026, 12, 30)))]
        kept, removed = cr.dedupe_decisions(ds)
        self.assertEqual(removed, 1)
        self.assertEqual({(d["symbol"], d["id"]) for d in kept}, {("A", 1), ("B", 2), ("A", 4)})

    def test_day_boundary_is_kst(self):
        a = datetime(2026, 12, 28, 14, 59, tzinfo=timezone.utc)   # KST 23:59 12/28
        b = datetime(2026, 12, 28, 15, 1, tzinfo=timezone.utc)    # KST 00:01 12/29
        kept, removed = cr.dedupe_decisions([dec(1, "A", "SKIP", a), dec(2, "A", "SKIP", b)])
        self.assertEqual((len(kept), removed), (2, 0))


class TestBuildAndAggregate(unittest.TestCase):
    def make(self, n_buy=0, n_skip=0, skip_reason="전략:MA크로스 | 사유A"):
        decisions, bars, daily = [], {}, {}
        for i in range(n_buy + n_skip):
            sym = f"{i:06d}"
            kind = "EXECUTE" if i < n_buy else "SKIP"
            decisions.append(dec(i, sym, kind, kdt(10, 0), reason=skip_reason if kind == "SKIP" else "매수"))
            b = flat_day(price=100.0)
            if i % 2 == 0:                                   # 짝수 종목: 10:05에 +3.5% 도달 -> 목표3 익절
                b = [dict(x, high=103.5) if x["ts"] == kdt(10, 5) else x for x in b]
            else:                                            # 홀수 종목: 10:05에 -2.5% -> 손절
                b = [dict(x, low=97.5) if x["ts"] == kdt(10, 5) else x for x in b]
            bars[sym] = b
            daily[sym] = [(date(2026, 12, 28) - timedelta(days=k), 100.0) for k in range(6)]
        return decisions, bars, daily

    def test_group_counts_and_rates(self):
        decisions, bars, daily = self.make(n_buy=10, n_skip=12)
        rep = cr.build_records(decisions, bars, daily, (3, 4), 2, 0.25, now=AFTER_CLOSE)
        self.assertEqual((len(rep["records"]), len(rep["excluded"])), (22, 0))
        gr = cr.build_groups(rep["records"], (3, 4), 2, 0.25)
        g = {x["label"]: x for x in gr["groups"]}
        buy = g["매수 전체"]
        self.assertEqual(buy["n"], 10)
        self.assertFalse(buy["insufficient"])
        r3 = buy["by_target"][3]
        self.assertAlmostEqual(r3["tp"], 50.0)
        self.assertAlmostEqual(r3["sl"], 50.0)
        self.assertAlmostEqual(r3["te"], 0.0)
        self.assertAlmostEqual(r3["avg"], 0.5 * 2.75 + 0.5 * -2.25)
        self.assertAlmostEqual(r3["be"], 45.0)
        self.assertAlmostEqual(r3["diff"], 5.0)
        # +4%는 3.5% 고가로 못 닿아 짝수 종목이 시간만료(종가 100 -> -0.25)
        r4 = buy["by_target"][4]
        self.assertAlmostEqual(r4["tp"], 0.0)
        self.assertAlmostEqual(r4["te"], 50.0)
        self.assertIn("SKIP / 비급등", g)

    def test_small_group_marked_insufficient(self):
        decisions, bars, daily = self.make(n_buy=3, n_skip=10)
        gr = cr.build_groups(cr.build_records(decisions, bars, daily, (3,), 2, 0.25, now=AFTER_CLOSE)["records"],
                             (3,), 2, 0.25)
        g = {x["label"]: x for x in gr["groups"]}
        self.assertTrue(g["매수 전체"]["insufficient"])
        self.assertFalse(g["SKIP 전체"]["insufficient"])

    def test_insufficient_bars_excluded_with_reason_counts(self):
        decisions, bars, daily = self.make(n_buy=2, n_skip=3)
        bars["000000"] = []                                  # 매수 1건: 분봉 없음
        bars["000003"] = flat_day(10, 40)                    # SKIP 1건: 진입 지연
        rep = cr.build_records(decisions, bars, daily, (3,), 2, 0.25, now=AFTER_CLOSE)
        self.assertEqual(len(rep["records"]), 3)
        tbl = {w: (b, s) for w, b, s in cr.exclusion_table(rep["excluded"])}
        self.assertEqual(tbl["분봉 없음(결정 이후)"], (1, 0))
        self.assertEqual(tbl[f"진입 분봉 지연(>{cr.MAX_ENTRY_GAP_MIN:g}분)"], (0, 1))

    def test_skip_reason_top_groups_by_first_40_chars(self):
        long_a = "전략:MA크로스 | " + "가" * 60
        decisions, bars, daily = self.make(n_buy=0, n_skip=12, skip_reason=long_a)
        decisions[0]["reason"] = "전략:MA크로스 | 다른 사유"
        rep = cr.build_records(decisions, bars, daily, (3,), 2, 0.25, now=AFTER_CLOSE)
        top = cr.build_groups(rep["records"], (3,), 2, 0.25)["skip_reasons"]
        self.assertEqual(top[0]["label"], long_a[:40])
        self.assertEqual(top[0]["n"], 11)
        self.assertEqual(len(top[0]["label"]), 40)

    def test_entry_price_is_next_bar_open_not_decision_price(self):
        decisions = [dec(1, "A", "SKIP", kdt(10, 0), price=50000)]
        b = flat_day(price=100.0)
        rep = cr.build_records(decisions, {"A": b}, {}, (3,), 2, 0.25, now=AFTER_CLOSE)
        self.assertEqual(rep["records"][0]["entry"], 100.0)
        self.assertEqual(rep["records"][0]["surge"], "미상")

    def test_surge_split(self):
        decisions, bars, daily = self.make(n_buy=0, n_skip=2)
        daily["000000"] = [(date(2026, 12, 28) - timedelta(days=k), 100.0 if k < 4 else 50.0) for k in range(6)]
        # 000000: base[-5](5거래일 전 종가)=50 -> 현재가(진입 시가 100) 대비 +100% 급등
        rep = cr.build_records(decisions, bars, daily, (3,), 2, 0.25, now=AFTER_CLOSE)
        sg = {r["symbol"]: r["surge"] for r in rep["records"]}
        self.assertEqual(sg["000000"], "급등")
        self.assertEqual(sg["000001"], "비급등")


class TestRenderAndSafety(unittest.TestCase):
    def args(self):
        a = cr.parse_args([])
        a.until = DAY
        return a

    def test_render_has_sections_summary_and_escapes_pipes(self):
        decisions, bars, daily = TestBuildAndAggregate().make(n_buy=10, n_skip=10)
        rep = cr.build_records(decisions, bars, daily, (3, 4, 5), 2, 0.25, now=AFTER_CLOSE)
        out = cr.render_markdown(rep, self.args())
        for h in ("## 1.", "## 2.", "## 3.", "요약:", "45.0", "37.5", "32.1"):
            self.assertIn(h, out)
        sec2 = out.split("## 2.")[1].split("## 3.")[0]
        self.assertIn("전략:MA크로스 \\| 사유A", sec2)
        for line in sec2.splitlines():
            if line.startswith("| 전략"):
                self.assertEqual(len(re.findall(r"(?<!\\)\|", line)), 10)    # 열 9개 -> 구분자 10개

    def test_render_small_sample_label_and_empty(self):
        decisions, bars, daily = TestBuildAndAggregate().make(n_buy=2, n_skip=0)
        a = self.args()
        a.targets = (3.0,)
        out = cr.render_markdown(cr.build_records(decisions, bars, daily, (3.0,), 2, 0.25, now=AFTER_CLOSE), a)
        self.assertIn("표본부족", out)
        empty = cr.render_markdown(cr.build_records([], {}, {}, (3.0,), 2, 0.25, now=AFTER_CLOSE), a)
        self.assertIn("분석 대상 없음", empty)
        self.assertIn("(제외 없음)", empty)

    def test_sql_is_select_only_and_true_minute_condition_matches_dashboard(self):
        for q in cr.ALL_SQL:
            self.assertTrue(q.strip().upper().startswith("SELECT"))
            self.assertIsNone(re.search(r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|TRUNCATE|GRANT)\b", q, re.I))
        src = (REPO / "dashboard" / "main.py").read_text(encoding="utf-8")
        m = re.search(r'^OHLCV_TRUE_MINUTE_SQL = "(.*)"$', src, re.M)
        self.assertEqual(m.group(1), cr.OHLCV_TRUE_MINUTE_SQL)
        self.assertIn(cr.OHLCV_TRUE_MINUTE_SQL, cr.SQL_MINUTE_BARS)
        self.assertIn("source = 'ai'", cr.SQL_DECISIONS)

    def test_script_forces_read_only_session_and_uses_env_only(self):
        src = (REPO / "scripts" / "candidate_outcome_report.py").read_text(encoding="utf-8")
        self.assertIn("SET default_transaction_read_only = on", src)
        self.assertIn('os.getenv("AUTOTRADER_DB_URL"', src)
        self.assertNotIn("postgres://", src)
        self.assertNotIn("postgresql://", src)

    def test_args_defaults_and_validation(self):
        a = cr.parse_args([])
        self.assertEqual((a.since, a.targets, a.stop, a.cost), (date(2026, 12, 28), (3.0, 4.0, 5.0), 2.0, 0.25))
        a = cr.parse_args(["--since", "2026-12-29", "--until", "2026-12-30", "--targets", "2,6", "--stop", "1.5", "--cost", "0"])
        self.assertEqual((a.targets, a.stop, a.cost), ((2.0, 6.0), 1.5, 0.0))
        for bad in (["--since", "2027-01-02", "--until", "2027-01-01"], ["--targets", "x"], ["--targets", "0"],
                    ["--stop", "0"], ["--cost", "-1"]):
            with self.assertRaises(SystemExit):
                cr.parse_args(bad)

    def test_main_without_env_returns_2(self):
        import os
        from unittest.mock import patch
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("AUTOTRADER_DB_URL", None)
            self.assertEqual(cr.main([]), 2)


if __name__ == "__main__":
    unittest.main()
