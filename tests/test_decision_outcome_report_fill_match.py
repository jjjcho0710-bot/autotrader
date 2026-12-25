"""
[AT] feat/decision-fill-link — 사후 결과 리포트 체결 매칭 보정(B)과 --dedupe-symbol-day 체결/손익 집계(C) 테스트.
DB 없이 가짜 데이터. 기존 헬퍼는 tests.test_decision_outcome_report에서 가져온다.
"""
import unittest
from datetime import timedelta

from tests.test_decision_outcome_report import D0, NEXT, at, bars_for, dec, rp, tdays, trade  # noqa: F401

FILL_LATE = {"executed": True, "late": True, "filled_qty": 497, "avg_price": 2135.0,
             "filled_at_kst": "2026-12-08T13:29:40+09:00", "delay_sec": 13955, "source": "uncertain"}


def with_fill(d, fill):
    d["features_json"] = {"snapshot_v": 1, "fill": fill}
    return d


class TestFillMatchingPriority(unittest.TestCase):
    def test_late_fill_matched_via_features_json_fill(self):
        d = with_fill(dec(1, "086790", hh=9, price=100.0), FILL_LATE)
        d["decided_at"] = at(D0, 9, 37)
        t = trade(10, "086790", "BUY", 100, 497, at(D0, 13, 29, ) + timedelta(seconds=35))
        m, meta = rp.match_fills_ex([d], [t], 10)
        self.assertEqual(list(m), [1])
        self.assertEqual(meta[1], {"via": {"fill_json"}, "late": True})
        # fill 정보가 없으면 10분 창 밖이라 놓친다(보정 전 동작)
        d2 = dec(1, "086790", hh=9, price=100.0)
        d2["decided_at"] = at(D0, 9, 37)
        self.assertEqual(rp.match_fills([d2], [t], 10), {})

    def test_fill_json_wins_over_window_match_of_a_later_decision(self):
        d1 = with_fill(dec(1, "A", hh=9), FILL_LATE)
        d1["decided_at"] = at(D0, 9, 37)
        d2 = dec(2, "A", hh=13)
        d2["decided_at"] = at(D0, 13, 25)                  # 기본 창이면 이 결정에 붙었을 체결
        t = trade(10, "A", "BUY", 100, 5, at(D0, 13, 29, ) + timedelta(seconds=30))
        m = rp.match_fills([d1, d2], [t], 10)
        self.assertEqual(list(m), [1])

    def test_fill_flagged_not_late_is_counted_as_normal_fill(self):
        d = with_fill(dec(1, "A", hh=10), dict(FILL_LATE, late=False, source="immediate",
                                                 filled_at_kst="2026-12-08T10:00:20+09:00"))
        t = trade(10, "A", "BUY", 100, 5, at(D0, 10, 0) + timedelta(seconds=20))
        m, meta = rp.match_fills_ex([d], [t], 10)
        self.assertEqual(meta[1], {"via": {"fill_json"}, "late": False})

    def test_journal_late_matches_same_day_preceding_decision_until_close(self):
        d = dec(1, "086790", hh=9)
        d["decided_at"] = at(D0, 9, 37)
        t = trade(10, "086790", "BUY", 100, 497, at(D0, 13, 29) + timedelta(seconds=35))
        journal = [{"symbol": "086790", "ts": at(D0, 13, 29) + timedelta(seconds=36), "qty": 497, "price": 100}]
        m, meta = rp.match_fills_ex([d], [t], 10, journal)
        self.assertEqual(list(m), [1])
        self.assertEqual(meta[1], {"via": {"journal_late"}, "late": True})

    def test_journal_late_not_applied_across_days_other_symbols_or_distant_rows(self):
        d = dec(1, "086790", hh=9)
        d["decided_at"] = at(D0, 9, 37)
        t_next_day = trade(10, "086790", "BUY", 100, 5, at(NEXT, 9, 5))
        j_next = [{"symbol": "086790", "ts": at(NEXT, 9, 5), "qty": 5, "price": 100}]
        self.assertEqual(rp.match_fills([d], [t_next_day], 10, j_next), {})               # 다음 날 체결은 같은 날이 아님
        t = trade(11, "086790", "BUY", 100, 5, at(D0, 13, 29))
        self.assertEqual(rp.match_fills([d], [t], 10, [{"symbol": "000660", "ts": at(D0, 13, 29), "qty": 5, "price": 1}]), {})
        self.assertEqual(rp.match_fills([d], [t], 10, [{"symbol": "086790", "ts": at(D0, 11, 0), "qty": 5, "price": 1}]), {})

    def test_journal_late_picks_latest_decision_of_the_day_before_the_fill(self):
        d1, d2 = dec(1, "A", hh=9), dec(2, "A", hh=11)
        t = trade(10, "A", "BUY", 100, 5, at(D0, 13, 29))
        j = [{"symbol": "A", "ts": at(D0, 13, 29), "qty": 5, "price": 100}]
        self.assertEqual(list(rp.match_fills([d1, d2], [t], 10, j)), [2])

    def test_window_option_and_default_unchanged(self):
        d = dec(1, "A", hh=10)
        t = trade(10, "A", "BUY", 100, 5, at(D0, 10, 20))
        self.assertEqual(rp.match_fills([d], [t]), {})                      # 기본 10분
        m, meta = rp.match_fills_ex([d], [t], 30)
        self.assertEqual(list(m), [1])
        self.assertEqual(meta[1], {"via": {"window"}, "late": False})

    def test_sell_trades_never_matched(self):
        d = with_fill(dec(1, "A", hh=10), FILL_LATE)
        d["decided_at"] = at(D0, 9, 37)
        t = trade(10, "A", "SELL", 100, 5, at(D0, 13, 29) + timedelta(seconds=10))
        self.assertEqual(rp.match_fills([d], [t], 10), {})


class TestRecordsAndOutput(unittest.TestCase):
    def _world(self):
        base = rp.shift_trading_day(D0, -5)
        bars = {s: bars_for(base, [100] * 6) for s in ("A", "B")}
        dA = with_fill(dec(1, "A", hh=9, price=100.0), FILL_LATE)
        dA["decided_at"] = at(D0, 9, 37)
        dB = dec(2, "B", hh=9, price=100.0)
        trades = [trade(10, "A", "BUY", 100, 497, at(D0, 13, 29) + timedelta(seconds=35)),
                  trade(11, "B", "BUY", 100, 5, at(D0, 9, 2)),
                  trade(12, "A", "SELL", 110, 497, at(NEXT, 10), pnl=4970),
                  trade(13, "B", "SELL", 90, 5, at(NEXT, 10), pnl=-50, strategy="MA크로스_손절")]
        return [dA, dB], trades, bars

    def test_records_carry_late_flag_and_via_and_report_counts_late(self):
        ds, trades, bars = self._world()
        rep = rp.build_report(ds, [], trades, bars, {}, {"start": D0, "end": D0})
        recs = {r["id"]: r for r in rep["records"]}
        self.assertTrue(recs[1]["late"] and recs[1]["filled"])
        self.assertEqual(recs[1]["fill_via"], ["fill_json"])
        self.assertFalse(recs[2]["late"])
        self.assertEqual(recs[2]["fill_via"], ["window"])
        self.assertEqual((rep["totals"]["filled"], rep["totals"]["late"], rep["totals"]["closed"]), (2, 1, 2))
        md = rp.render_markdown(rep)
        self.assertIn("| 체결 | late |", md)
        self.assertIn("중 지연 체결(late) 1", md)

    def test_no_late_info_gives_same_filled_as_before_and_zero_late(self):
        d = dec(1, "A", hh=10, price=100.0)
        t = trade(10, "A", "BUY", 100, 5, at(D0, 10, 3))
        rep = rp.build_report([d], [], [t], {"A": bars_for(rp.shift_trading_day(D0, -5), [100] * 6)}, {}, {"start": D0, "end": D0})
        self.assertEqual((rep["totals"]["filled"], rep["totals"]["late"]), (1, 0))
        self.assertNotIn("중 지연 체결(late)", rp.render_markdown(rep))   # 지연 체결이 없으면 머리말에 표기하지 않는다

    def test_journal_late_passed_through_build_report(self):
        d = dec(1, "A", hh=9, price=100.0)
        d["decided_at"] = at(D0, 9, 37)
        t = trade(10, "A", "BUY", 100, 5, at(D0, 13, 29))
        j = [{"symbol": "A", "ts": at(D0, 13, 29), "qty": 5, "price": 100}]
        bars = {"A": bars_for(rp.shift_trading_day(D0, -5), [100] * 6)}
        without = rp.build_report([d], [], [t], bars, {}, {"start": D0, "end": D0})
        with_j = rp.build_report([d], [], [t], bars, {}, {"start": D0, "end": D0}, journal_late=j)
        self.assertEqual((without["totals"]["filled"], with_j["totals"]["filled"], with_j["totals"]["late"]), (0, 1, 1))

    def test_fill_window_param_default_and_explicit(self):
        self.assertEqual(rp.parse_args([]).fill_window_min, 10)
        self.assertFalse(rp.parse_args([]).fill_window_explicit)
        a = rp.parse_args(["--fill-window-min", "30"])
        self.assertEqual((a.fill_window_min, a.fill_window_explicit), (30, True))
        d = dec(1, "A", hh=10, price=100.0)
        t = trade(10, "A", "BUY", 100, 5, at(D0, 10, 20))
        bars = {"A": bars_for(rp.shift_trading_day(D0, -5), [100] * 6)}
        self.assertEqual(rp.build_report([d], [], [t], bars, {}, {"start": D0, "end": D0})["totals"]["filled"], 0)
        self.assertEqual(rp.build_report([d], [], [t], bars, {}, {"start": D0, "end": D0, "fill_window_min": 30})["totals"]["filled"], 1)

    def test_journal_sql_is_select_only(self):
        import re
        self.assertTrue(rp.SQL_JOURNAL_LATE.strip().upper().startswith("SELECT"))
        self.assertIsNone(re.search(r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|TRUNCATE|GRANT)\b", rp.SQL_JOURNAL_LATE, re.I))
        self.assertIn(rp.SQL_JOURNAL_LATE, rp.ALL_SQL)


class TestDedupeKeepsAllFills(unittest.TestCase):
    def _world(self):
        base = rp.shift_trading_day(D0, -5)
        bars = {"AAA": bars_for(base, [100] * 6), "BBB": bars_for(base, [100] * 6)}
        ds = [dec(1, "AAA", hh=10, price=100.0), dec(2, "AAA", hh=11, price=100.0),
              dec(3, "AAA", hh=13, price=100.0),                       # 체결 없는 세 번째 결정
              dec(4, "BBB", hh=10, price=100.0)]                       # 체결 없는 다른 종목
        trades = [trade(10, "AAA", "BUY", 100, 10, at(D0, 10, 1)), trade(11, "AAA", "BUY", 100, 5, at(D0, 11, 1)),
                  trade(12, "AAA", "SELL", 110, 15, at(NEXT, 10), pnl=150)]
        return ds, trades, bars

    def test_pnl_sum_and_fill_counts_match_between_dedupe_on_and_off(self):
        ds, trades, bars = self._world()
        off = rp.build_report(ds, [], trades, bars, {}, {"start": D0, "end": D0})
        on = rp.build_report(ds, [], trades, bars, {}, {"start": D0, "end": D0, "dedupe_symbol_day": True})
        for k in ("filled", "closed", "sum_pnl", "avg_pnl", "win_rate", "stop_loss"):
            self.assertEqual(on["totals"][k], off["totals"][k], k)
        self.assertEqual((on["totals"]["n"], off["totals"]["n"]), (2, 4))      # 건수·수익률은 대표만
        self.assertEqual(on["totals"]["filled"], 2)                           # 대표 1건이 아니라 체결 결정 2건
        self.assertAlmostEqual(on["totals"]["sum_pnl"], 150.0)

    def test_group_tables_sum_to_total_with_dedupe(self):
        ds, trades, bars = self._world()
        on = rp.build_report(ds, [], trades, bars, {}, {"start": D0, "end": D0, "dedupe_symbol_day": True})
        for name in ("strategy", "price_band", "pct5", "market"):
            rows = on["tables"][name]
            self.assertEqual(sum(r["filled"] for r in rows), on["totals"]["filled"], name)
            self.assertAlmostEqual(sum((r["sum_pnl"] or 0) for r in rows), on["totals"]["sum_pnl"], msg=name)

    def test_forward_returns_still_use_representatives_only(self):
        ds, trades, bars = self._world()
        fwd = dict(zip(tdays(D0 + timedelta(days=1), 5), [102, 99, 105, 98, 110]))
        bars["AAA"].update(fwd)
        off = rp.build_report(ds, [], trades, bars, {}, {"start": D0, "end": D0})
        on = rp.build_report(ds, [], trades, bars, {}, {"start": D0, "end": D0, "dedupe_symbol_day": True})
        self.assertEqual(off["totals"]["r5"]["n"], 3)        # AAA 3건(BBB는 봉 없음 -> 미계산)
        self.assertEqual(on["totals"]["r5"]["n"], 1)         # AAA 대표 1건

    def test_assumption_and_header_text_updated(self):
        ds, trades, bars = self._world()
        on = rp.build_report(ds, [], trades, bars, {}, {"start": D0, "end": D0, "dedupe_symbol_day": True})
        md = rp.render_markdown(on)
        self.assertIn("체결·청산·승률·손익·손절 집계는 대표가 아니어도", md)
        self.assertIn("체결·손익 집계에는 포함", md)
        self.assertNotIn("손익 집계에서 빠짐", md)

    def test_off_by_default_unchanged_core_sections(self):
        ds, trades, bars = self._world()
        off = rp.build_report(ds, [], trades, bars, {}, {"start": D0, "end": D0})
        self.assertNotIn("dedupe", off)
        self.assertNotIn("종목-일 중복 제거", rp.render_markdown(off))


if __name__ == "__main__":
    unittest.main()
