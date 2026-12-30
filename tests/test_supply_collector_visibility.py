"""
data_collector/collectors/supply_collector.py 수급 수집 가시화 + 컬럼명 수정 회귀 테스트
([AT] fix/supply-visibility).

배경: stock_supply가 전체 0행인데 종목별 예외가 logger.debug로 삼켜져 원인이 드러나지 않았다.
또 pykrx 1.0.47 컬럼명과 코드가 달랐다(일반 조회: 기관합계·기타법인·개인·외국인합계·전체,
외국인 보유: 지분율) — "외국인"/"보유비율"은 존재하지 않는다. stock_trader/main.py는
스키마에 없는 institute_net 컬럼을 조회했다(정의는 institution_net).

이 샌드박스에는 pykrx·pandas가 없으므로 sys.modules에 가짜 pykrx.stock을 꽂고 최소 DataFrame
대역을 쓴다.
"""
import asyncio
import re
import sys
import types
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from tests import test_data_collector_market_hours  # noqa: E402,F401  (asyncpg/redis 스텁 설치)
import data_collector.collectors.supply_collector as sc  # noqa: E402

LOGGER = "data_collector.collectors.supply_collector"


class _Row(dict):
    def get(self, k, d=0):
        return super().get(k, d)


class _Idx:
    def __init__(self, d):
        self._d = d

    def date(self):
        return self._d


class _FakeDF:
    """pandas.DataFrame 최소 대역: columns, len, iloc[-1], index[-1].date(), df['col'].iloc[-1]"""

    def __init__(self, columns, rows, dates):
        self.columns = list(columns)
        self._rows = [_Row(zip(columns, r)) for r in rows]
        self.index = [_Idx(d) for d in dates]

    def __len__(self):
        return len(self._rows)

    @property
    def iloc(self):
        return self

    def __getitem__(self, k):
        if isinstance(k, int):
            return self._rows[k]
        return _Col([r[k] for r in self._rows])


class _Col:
    def __init__(self, v):
        self.iloc = v


def _vol_df(cols=("기관합계", "기타법인", "개인", "외국인합계", "전체"), vals=(10, 2, -30, 20, 0)):
    return _FakeDF(cols, [vals], [datetime(2026, 12, 29).date()])


def _frgn_df(col="지분율", v=55.5):
    return _FakeDF((col,), [(v,)], [datetime(2026, 12, 29).date()])


class _Conn:
    def __init__(self, store):
        self.store = store

    async def execute(self, sql, *args):
        self.store.append(args)


class _Acq:
    def __init__(self, store):
        self.store = store

    async def __aenter__(self):
        return _Conn(self.store)

    async def __aexit__(self, *a):
        return False


class _Pool:
    def __init__(self, store):
        self.store = store

    def acquire(self):
        return _Acq(self.store)


def _install_pykrx(vol, frgn):
    pk = types.ModuleType("pykrx")
    st = types.ModuleType("pykrx.stock")
    st.get_market_trading_volume_by_date = vol
    st.get_exhaustion_rates_of_foreign_investment = frgn
    pk.stock = st
    return patch.dict(sys.modules, {"pykrx": pk, "pykrx.stock": st})


def _run(symbols, vol, frgn):
    store = []
    with _install_pykrx(vol, frgn), patch.object(sc.db, "pool", _Pool(store), create=True):
        asyncio.run(sc.SupplyCollector().collect(symbols))
    return store


class TestColumnNames(unittest.TestCase):
    def test_saves_values_from_pykrx_1_0_47_columns(self):
        store = _run(["005930"], lambda *a: _vol_df(), lambda *a: _frgn_df())
        self.assertEqual(len(store), 1)
        symbol, date, foreign, inst, indiv, ratio = store[0]
        self.assertEqual((symbol, foreign, inst, indiv, ratio), ("005930", 20, 10, -30, 55.5))

    def test_old_column_names_are_not_used(self):
        """옛 컬럼명("외국인"/"보유비율")만 있는 응답은 조용히 0 저장되지 않고 실패로 집계된다."""
        old = _vol_df(cols=("기관합계", "개인", "외국인"), vals=(10, -30, 20))
        with self.assertLogs(LOGGER, level="WARNING") as cm:
            store = _run(["005930"], lambda *a: old, lambda *a: _frgn_df())
        self.assertEqual(store, [])
        self.assertTrue(any("컬럼 누락" in m and "외국인합계" in m for m in cm.output))

    def test_holding_ratio_old_name_falls_back_to_zero_and_counts(self):
        with self.assertLogs(LOGGER, level="WARNING") as cm:
            store = _run(["005930"], lambda *a: _vol_df(), lambda *a: _frgn_df(col="보유비율"))
        self.assertEqual(store[0][5], 0)
        self.assertTrue(any("보유비율 조회 실패 1건" in m for m in cm.output))

    def test_source_has_no_stale_names(self):
        src = (REPO_ROOT / "data_collector/collectors/supply_collector.py").read_text(encoding="utf-8")
        code = "\n".join(l for l in src.splitlines() if not l.strip().startswith("#"))
        self.assertNotIn('"외국인",', code)
        self.assertNotIn('"보유비율"', code)

    def test_stock_trader_queries_institution_net(self):
        src = (REPO_ROOT / "stock_trader/main.py").read_text(encoding="utf-8")
        self.assertNotIn("institute_net", src)
        self.assertRegex(src, r"SELECT foreign_net, institution_net\s+FROM stock_supply")
        self.assertIn('sup["institution_net"]', src)


class TestVisibility(unittest.TestCase):
    def test_empty_response_warns_and_counts(self):
        with self.assertLogs(LOGGER, level="WARNING") as cm:
            store = _run(["A", "B"], lambda *a: _FakeDF(("개인",), [], []), lambda *a: None)
        self.assertEqual(store, [])
        self.assertEqual(sum("빈 응답" in m for m in cm.output), 2)
        self.assertTrue(any("성공 0 / 빈응답 2 / 실패 0 / 전체 2종목" in m for m in cm.output))

    def test_none_response_counts_as_empty(self):
        with self.assertLogs(LOGGER, level="WARNING") as cm:
            _run(["A"], lambda *a: None, lambda *a: None)
        self.assertTrue(any("빈응답 1" in m for m in cm.output))

    def test_exception_warns_with_type_and_short_message(self):
        def boom(*a):
            raise ValueError("x" * 500 + "\nsecond line")

        with self.assertLogs(LOGGER, level="WARNING") as cm:
            _run(["A"], boom, lambda *a: None)
        line = next(m for m in cm.output if "수급 수집 실패 [A]" in m)
        self.assertIn("ValueError", line)
        self.assertNotIn("\n", line.split("ValueError", 1)[1])
        self.assertLess(len(line), 300)
        self.assertTrue(any("실패 1" in m and "전체 1종목" in m for m in cm.output))

    def test_only_first_errors_have_message_detail(self):
        def boom(*a):
            raise RuntimeError("detail-msg")

        syms = [f"S{i}" for i in range(6)]
        with self.assertLogs(LOGGER, level="WARNING") as cm:
            _run(syms, boom, lambda *a: None)
        detailed = [m for m in cm.output if "detail-msg" in m]
        self.assertEqual(len(detailed), sc._ERR_DETAIL_LIMIT)
        self.assertEqual(sum("수급 수집 실패" in m for m in cm.output), 6)

    def test_summary_is_single_line_and_info_on_full_success(self):
        with self.assertLogs(LOGGER, level="INFO") as cm:
            _run(["A", "B"], lambda *a: _vol_df(), lambda *a: _frgn_df())
        summ = [r for r in cm.records if "수급 데이터 수집 완료" in r.getMessage()]
        self.assertEqual(len(summ), 1)
        self.assertEqual(summ[0].levelname, "INFO")
        self.assertIn("성공 2 / 빈응답 0 / 실패 0 / 전체 2종목", summ[0].getMessage())

    def test_summary_is_warning_on_partial_failure(self):
        calls = {"n": 0}

        def vol(*a):
            calls["n"] += 1
            if calls["n"] == 2:
                raise OSError("net")
            return _vol_df()

        with self.assertLogs(LOGGER, level="INFO") as cm:
            store = _run(["A", "B", "C"], vol, lambda *a: _frgn_df())
        self.assertEqual(len(store), 2)
        summ = [r for r in cm.records if "수급 데이터 수집 완료" in r.getMessage()]
        self.assertEqual(len(summ), 1)
        self.assertEqual(summ[0].levelname, "WARNING")
        self.assertIn("성공 2 / 빈응답 0 / 실패 1 / 전체 3종목", summ[0].getMessage())

    def test_short_err_strips_newlines_and_truncates(self):
        s = sc._short_err(ValueError("a\n b" + "z" * 400))
        self.assertTrue(s.startswith("ValueError: a b"))
        self.assertNotIn("\n", s)
        self.assertLessEqual(len(s), len("ValueError: ") + sc._ERR_MSG_MAX)
        self.assertEqual(sc._short_err(KeyError()), "KeyError")


class TestNoSupplyBehaviorUnchanged(unittest.TestCase):
    def test_get_supply_score_without_rows_is_neutral(self):
        class Conn:
            async def fetch(self, *a):
                return []

        class Acq:
            async def __aenter__(self):
                return Conn()

            async def __aexit__(self, *a):
                return False

        class Pool:
            def acquire(self):
                return Acq()

        with patch.object(sc.db, "pool", Pool(), create=True):
            r = asyncio.run(sc.SupplyCollector().get_supply_score("005930"))
        self.assertEqual(r, {"score": 0, "signal": "NEUTRAL", "reason": "수급 데이터 없음"})

    def test_stock_trader_keeps_no_data_phrase(self):
        src = (REPO_ROOT / "stock_trader/main.py").read_text(encoding="utf-8")
        self.assertIn('supply_reason = "수급 데이터 없음"', src)


if __name__ == "__main__":
    unittest.main()
