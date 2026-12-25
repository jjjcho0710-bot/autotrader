#!/usr/bin/env python3
"""
자비스 결정 사후 결과 리포트 (3층-b, 읽기 전용) — [AT] feat/decision-outcome-report

stark_decisions의 매수 결정(EXECUTE/EXECUTE_SMALL, 옵션으로 SKIP)마다 사후 결과를 계산해
전략·가격대·pct5·시장등락 구간별 기대값 표를 만든다. EDITH 주간 리포트·자비스 프롬프트(3층-c) 근거용.

* 읽기 전용: SELECT만 실행한다(세션도 default_transaction_read_only=on). INSERT/UPDATE/DDL 없음.
* 접속은 환경변수만 쓴다: AUTOTRADER_DB_URL(필수), AUTOTRADER_DB_SSL(선택: disable|prefer|require, 기본 prefer).
  접속 문자열·비밀번호는 출력/로그에 내보내지 않는다(오류 메시지에서도 제거).
* 가격 기준은 일봉(stock_daily_ohlcv.close)뿐이다. 분봉(stock_ohlcv)은 쓰지 않는다
  (ts가 KST를 UTC로 오표기, open/high/low가 당일 누적값).

사용 예(저장소 루트에서, 드라이버 asyncpg 필요 — 서비스 이미지와 같은 requirements):
  export AUTOTRADER_DB_URL=...            # 읽기 전용 계정 권장
  python scripts/decision_outcome_report.py                                  # 11/4 ~ 어제, 마크다운
  python scripts/decision_outcome_report.py --start 2026-11-04 --end 2026-12-24 --include-skip
  python scripts/decision_outcome_report.py --json --records > report.json   # 결정별 레코드 포함 JSON
  python scripts/decision_outcome_report.py --fallback-day-close             # 가격 없는 결정은 결정일 종가를 기준가로(표기됨)
  python scripts/decision_outcome_report.py --dedupe-symbol-day --stop-sim 2.0   # 종목-일 중복 제거 + 손절(-2%) 반영 가상 결과

계산 가정(출력에도 명시된다)
  - 체결 매칭(우선순위): (a) 결정 행 features_json.fill(체결 확정 시 서비스가 병합) → (b) trade_journal EXECUTE_UNCERTAIN_FILLED_LATE
    행과 시각이 맞는 trade_history BUY를 같은 종목·같은 날의 직전 EXECUTE/EXECUTE_SMALL 결정에(장 마감까지) → (c) 결정 후
    --fill-window-min 분(기본 10) 이내. 지연 체결은 표의 'late' 열에 따로 센다.
  - 진입가: 체결 평균가(trade_history BUY, 위 매칭) > 스냅샷 price > stark_decisions.price
    > (옵션) 결정일 종가. 체결되지 않은 결정도 같은 기준가로 사후 수익률은 계산하고 '체결' 열로 구분한다.
  - N거래일 수익률: 결정일(KST) 이후 N번째 거래일(common.market_calendar) 일봉 종가 / 진입가 - 1.
    그날 일봉이 DB에 없으면 null. 5거래일 MFE/MAE는 1~5일 종가 5개가 모두 있을 때만 계산(최고/최저 종가 수익률).
  - 실현손익: 같은 종목 SELL을 LIFO로 BUY 로트에 소비시키고, SELL.pnl(KIS 평단 기준)을 소비 수량 비례로 배분한다.
    피라미딩(연속 매수) 구간의 손익은 로트별 진입가 손익이 아니라 "평단 기준 SELL 손익의 수량 비례 몫"이다.
    결정별 손익 = 그 결정에 매칭된 BUY 로트 몫의 합. 전량 소비 + pnl 확인 시에만 '청산'으로 집계(부분·미청산 제외).
  - 손절 여부: 소비된 SELL 중 strategy에 '손절'이 있으면 True.
"""
import argparse
import asyncio
import json
import os
import sys
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from common.market_calendar import is_trading_day  # noqa: E402

KST = timezone(timedelta(hours=9))
EXEC_DECISIONS = ("EXECUTE", "EXECUTE_SMALL")
DEFAULT_START = date(2026, 11, 4)
HORIZONS = (1, 3, 5)
BAND_ORDER = ["lt_5000", "5000_20000", "gte_20000"]
PCT5_ORDER = ["<0", "0~5", "5~10", ">=10"]
MKT_ORDER = ["<-1", "-1~+1", ">+1"]
UNKNOWN = "(미상)"
KOSPI_CODE = "0001"

STOP_MIN_N = 10          # 손절 반영 표에서 이 미만이면 '표본부족'
RSI_STRATEGY = "RSI반등"

DEDUPE_ASSUMPTION = ("--dedupe-symbol-day: 사후 수익률(1/3/5일, MFE/MAE)과 '건수'는 종목-일(종목+결정일, 대상 봇은 stock_trader뿐) 단위 대표 결정 1건만 센다. "
                     "대표 선택 규칙: 그날 체결된 결정이 있으면 그중 가장 이른 결정, 체결이 없으면 가장 이른 결정. "
                     "체결·청산·승률·손익·손절 집계는 대표가 아니어도 그 종목-일 안의 모든 체결 결정을 포함한다(대표 결정이 속한 구간에 합산) — "
                     "그래서 체결 건수가 '건수'보다 클 수 있고, 손익합은 dedupe를 켜지 않았을 때와 같다.")
STOP_ASSUMPTIONS = [
    "--stop-sim: 진입가 대비 -PCT% 손절이 있다고 가정한 가상 결과. 결정 후 1~5거래일의 일봉 저가(stock_daily_ohlcv.low)만 사용(분봉 미사용). 결정 당일 봉은 진입 전 구간이 섞여 있어 쓰지 않는다.",
    "손절 도달: 저가 <= 진입가*(1-PCT/100). 같은 날 고저 순서를 알 수 없으므로 손절 우선(보수적)으로 본다 — 그날 종가가 올랐어도 저가가 닿았으면 손절.",
    "손절가는 -PCT%로 체결 가정. 그날 시가가 손절가 이하(갭하락)이면 시가 기준 수익률(더 낮음). 시가 컬럼이 비어 있으면 -PCT%로 가정하고 '시가가정' 건수로 표시.",
    "손절 미도달이면 5거래일 종가 수익률. 저가 또는 5일 종가가 없어 판정할 수 없으면 제외(제외 사유 표시). 수수료·슬리피지·실제 손절 규칙(전략별/트레일링)은 반영하지 않는다.",
    f"표본(손절 판정 가능 건수) {STOP_MIN_N} 미만 칸은 '표본부족'으로 표시한다(n은 표시).",
]

ASSUMPTIONS = [
    "가격 기준은 stock_daily_ohlcv 종가만 사용(분봉 stock_ohlcv 미사용).",
    "체결 매칭 우선순위: (a) features_json.fill > (b) trade_journal EXECUTE_UNCERTAIN_FILLED_LATE와 시각이 맞는 BUY를 같은 종목·같은 날 직전 EXECUTE 결정에(마감까지) > (c) 결정 후 --fill-window-min 분(기본 10) 창. 지연 체결(late) 건수는 표에 별도 열로 표시.",
    "진입가: 체결 평균가 > 스냅샷 price > stark_decisions.price > (옵션 --fallback-day-close) 결정일 종가. 체결 안 된 결정도 사후 수익률은 같은 기준가로 계산하고 '체결' 열로 구분.",
    "N일 수익률: 결정일(KST) 이후 N번째 거래일 종가/진입가-1. 해당 일봉이 없으면 제외. MFE/MAE는 1~5일 종가 5개가 모두 있을 때만.",
    "실현손익: SELL을 LIFO로 BUY 로트에 소비시키고 SELL.pnl(KIS 평단 기준)을 소비 수량 비례로 배분. 피라미딩 구간은 평단 기준 SELL 손익의 수량 비례 몫이며 로트별 진입가 손익이 아니다.",
    "승률/평균손익/손익합은 전량 청산+pnl 확인된 결정만. 부분청산·미청산·SELL pnl 없음은 제외하고 사유를 별도 집계.",
    "N일 평균 수익률은 체결 여부와 무관하게 값이 계산된 모든 결정의 평균(결정 자체의 사후 성과).",
    "같은 종목이 30분 간격으로 반복 판단되므로 SKIP 대조군·surge 가상 표는 종목-일당 첫 결정만 센다.",
]


# ───────────────────────── 순수 계산 ─────────────────────────

def parse_features(raw: Any) -> Dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, (str, bytes)):
        try:
            v = json.loads(raw)
            return v if isinstance(v, dict) else {}
        except (TypeError, ValueError):
            return {}
    return {}


def _f(v: Any) -> Optional[float]:
    try:
        return None if v is None else float(v)
    except (TypeError, ValueError):
        return None


def kst_date(dt: datetime) -> date:
    return dt.astimezone(KST).date()


def shift_trading_day(d: date, k: int) -> date:
    """d에서 k거래일 뒤(k<0이면 앞)."""
    step = 1 if k > 0 else -1
    n, cur = abs(k), d
    while n:
        cur += timedelta(days=step)
        if is_trading_day(cur):
            n -= 1
    return cur


def price_band(price: Optional[float]) -> Optional[str]:
    if price is None or price <= 0:
        return None
    return "lt_5000" if price < 5000 else ("5000_20000" if price < 20000 else "gte_20000")


def pct5_bucket(v: Optional[float]) -> Optional[str]:
    if v is None:
        return None
    return "<0" if v < 0 else ("0~5" if v < 5 else ("5~10" if v < 10 else ">=10"))


def market_bucket(v: Optional[float]) -> Optional[str]:
    if v is None:
        return None
    return "<-1" if v < -1 else ("-1~+1" if v <= 1 else ">+1")


def ret_pct(close: Optional[float], entry: Optional[float]) -> Optional[float]:
    if close is None or entry is None or entry <= 0:
        return None
    return (close / entry - 1.0) * 100.0


def forward_returns(bars: Dict[date, float], d: date, entry: Optional[float]) -> Dict[str, Any]:
    out: Dict[str, Any] = {f"r{k}": None for k in HORIZONS}
    out.update(mfe5=None, mae5=None)
    if entry is None or entry <= 0:
        return out
    closes5 = []
    for k in range(1, 6):
        c = bars.get(shift_trading_day(d, k))
        closes5.append(c)
        if k in HORIZONS:
            out[f"r{k}"] = ret_pct(c, entry)
    if all(c is not None for c in closes5):
        rs = [ret_pct(c, entry) for c in closes5]
        out["mfe5"], out["mae5"] = max(rs), min(rs)
    return out


def pct5_from_bars(bars: Dict[date, float], d: date, ref_price: Optional[float]) -> Optional[float]:
    """실행 레이어(check_surge_block)와 같은 식: 현재가 vs 결정일 기준 5거래일 전 종가."""
    if ref_price is None or ref_price <= 0:
        return None
    base = bars.get(shift_trading_day(d, -5))
    return None if not base or base <= 0 else (ref_price - base) / base * 100.0


def simulate_stop(ohlc: Dict[date, Dict[str, Any]], d: date, entry: Optional[float], pct: float,
                  r5: Optional[float]) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """진입가 -pct% 손절 가정 시뮬레이션(일봉 저가만). 반환 (결과|None, 제외사유|None).
    결과: ret(%), hit, hit_day, gap(시가 갭하락 체결), open_assumed(시가 없어 -pct% 가정)."""
    if entry is None or entry <= 0:
        return None, "no_entry_price"
    stop_px = entry * (1.0 - pct / 100.0)
    for k in range(1, 6):
        bar = ohlc.get(shift_trading_day(d, k)) or {}
        low = _f(bar.get("low"))
        if low is None or low <= 0:
            return None, "low_missing"
        if low <= stop_px:  # 같은 날 고저 순서 불명 -> 손절 우선(보수적)
            op = _f(bar.get("open"))
            if op is None or op <= 0:
                return {"ret": -pct, "hit": True, "hit_day": k, "gap": False, "open_assumed": True}, None
            if op < stop_px:
                return {"ret": ret_pct(op, entry), "hit": True, "hit_day": k, "gap": True, "open_assumed": False}, None
            return {"ret": -pct, "hit": True, "hit_day": k, "gap": False, "open_assumed": False}, None
    if r5 is None:
        return None, "close5_missing"
    return {"ret": r5, "hit": False, "hit_day": None, "gap": False, "open_assumed": False}, None


def dedupe_representative(recs: List[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """종목-일 대표 선택: 체결된 결정이 있으면 그중 가장 이른 것, 없으면 가장 이른 결정. 모든 레코드에 dedupe_rep 표시."""
    groups: Dict[Tuple[str, str], List[Dict[str, Any]]] = defaultdict(list)
    for r in recs:
        groups[(r["symbol"], r["date"])].append(r)
    reps: List[Dict[str, Any]] = []
    excluded = excluded_filled = 0
    for g in groups.values():
        g.sort(key=lambda r: r["decided_at"])
        filled = [r for r in g if r["filled"]]
        chosen = filled[0] if filled else g[0]
        for r in g:
            r["dedupe_rep"] = r is chosen
            if r is not chosen:
                excluded += 1
                excluded_filled += 1 if r["filled"] else 0
        reps.append(chosen)
    reps.sort(key=lambda r: r["decided_at"])
    return reps, {"before": len(recs), "after": len(reps), "excluded": excluded,
                  "excluded_with_fills": excluded_filled, "symbol_days": len(groups),
                  "rule": "체결된 결정 우선(가장 이른 체결 결정), 없으면 가장 이른 결정 — 수익률·건수용. 체결/손익 집계는 그룹 내 모든 체결 결정 포함"}


LATE_JOURNAL_DECISION = "EXECUTE_UNCERTAIN_FILLED_LATE"
JOURNAL_TRADE_TOL_SEC = 300      # journal 행은 trade_history INSERT 직후에 쓰이므로 두 시각은 가깝다
FILL_UPPER_TOL_SEC = 300         # features_json.fill.filled_at_kst는 확정 시각 — 거래 ts가 이보다 조금 늦을 수 있다


def _fill_info(d: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """결정 행 features_json.fill(executed=true)을 읽는다. 없으면 None."""
    f = parse_features(d.get("features_json")).get("fill")
    if not isinstance(f, dict) or not f.get("executed"):
        return None
    upper = None
    try:
        if f.get("filled_at_kst"):
            upper = datetime.fromisoformat(str(f["filled_at_kst"]))
            if upper.tzinfo is None:
                upper = upper.replace(tzinfo=KST)
    except ValueError:
        upper = None
    if upper is None and _f(f.get("delay_sec")) is not None:
        upper = d["decided_at"] + timedelta(seconds=float(f["delay_sec"]))
    return {"late": bool(f.get("late")), "upper": upper, "qty": _f(f.get("filled_qty"))}


def match_fills_ex(decisions: List[Dict[str, Any]], trades: List[Dict[str, Any]], window_min: int = 10,
                   journal_late: Optional[List[Dict[str, Any]]] = None):
    """BUY 체결 trade를 결정에 배정한다. 반환: ({결정 id: [trade]}, {결정 id: {"via": set, "late": bool}}).
    우선순위 (a) features_json.fill이 있는 결정(결정 시각 ~ 확정 시각+5분) > (b) trade_journal 지연체결 행과 시각이 맞는 BUY를
    같은 종목·같은 KST 날의 직전 EXECUTE 결정에(마감까지) > (c) 직전 window_min분 안의 가장 최근 EXECUTE 결정(기존 동작)."""
    by_sym: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for d in decisions:
        if d["decision"] in EXEC_DECISIONS:
            by_sym[d["symbol"]].append(d)
    jl_by_sym: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for j in journal_late or []:
        jl_by_sym[j["symbol"]].append(j)
    win = timedelta(minutes=window_min)
    tol = timedelta(seconds=FILL_UPPER_TOL_SEC)
    jtol = timedelta(seconds=JOURNAL_TRADE_TOL_SEC)
    out: Dict[Any, List[Dict[str, Any]]] = defaultdict(list)
    meta: Dict[Any, Dict[str, Any]] = {}

    def _put(did, t, via, late):
        out[did].append(t)
        m = meta.setdefault(did, {"via": set(), "late": False})
        m["via"].add(via)
        m["late"] = m["late"] or late

    for t in trades:
        if str(t.get("side")).upper() != "BUY":
            continue
        cands = by_sym.get(t["symbol"], [])
        # (a) 결정 행에 연결된 체결 결과
        a = []
        for d in cands:
            fi = _fill_info(d)
            if fi and d["decided_at"] <= t["ts"] and (fi["upper"] is None or t["ts"] <= fi["upper"] + tol):
                a.append((d, fi))
        if a:
            d, fi = max(a, key=lambda x: x[0]["decided_at"])
            _put(d["id"], t, "fill_json", fi["late"])
            continue
        # (b) 지연체결 매매일지 행과 같은 시각의 BUY -> 같은 날 직전 결정
        if any(abs((j["ts"] - t["ts"]).total_seconds()) <= jtol.total_seconds() for j in jl_by_sym.get(t["symbol"], [])):
            same_day = [d for d in cands if d["decided_at"] <= t["ts"] and kst_date(d["decided_at"]) == kst_date(t["ts"])]
            if same_day:
                _put(max(same_day, key=lambda d: d["decided_at"])["id"], t, "journal_late", True)
                continue
        # (c) 기본 창
        c = [d for d in cands if d["decided_at"] <= t["ts"] <= d["decided_at"] + win]
        if c:
            _put(max(c, key=lambda d: d["decided_at"])["id"], t, "window", False)
    return out, meta


def match_fills(decisions: List[Dict[str, Any]], trades: List[Dict[str, Any]],
                window_min: int = 10, journal_late: Optional[List[Dict[str, Any]]] = None) -> Dict[Any, List[Dict[str, Any]]]:
    """match_fills_ex의 체결 매칭 결과만(호환용)."""
    return match_fills_ex(decisions, trades, window_min, journal_late)[0]


def match_realized(trades: List[Dict[str, Any]]) -> Dict[Any, Dict[str, Any]]:
    """모든 BUY/SELL을 시간순으로 훑어 SELL을 LIFO로 BUY 로트에 소비시킨다. 반환: {buy_trade_id: 결과}."""
    res: Dict[Any, Dict[str, Any]] = {}
    stacks: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for t in sorted(trades, key=lambda x: (x["ts"], 0 if str(x["side"]).upper() == "BUY" else 1, str(x.get("id")))):
        side, qty = str(t["side"]).upper(), _f(t.get("quantity")) or 0.0
        if side == "BUY" and qty > 0:
            res[t["id"]] = {"qty": qty, "closed_qty": 0.0, "pnl": 0.0, "pnl_unknown": False,
                            "stop": False, "exit_ts": None, "exits": []}
            stacks[t["symbol"]].append({"id": t["id"], "rem": qty})
        elif side == "SELL" and qty > 0:
            remaining, stack, spnl = qty, stacks[t["symbol"]], _f(t.get("pnl"))
            while remaining > 1e-9 and stack:
                lot = stack[-1]
                use = min(lot["rem"], remaining)
                r = res[lot["id"]]
                r["closed_qty"] += use
                if spnl is None:
                    r["pnl_unknown"] = True
                else:
                    r["pnl"] += spnl * use / qty
                if "손절" in str(t.get("strategy") or ""):
                    r["stop"] = True
                r["exit_ts"] = t["ts"]
                r["exits"].append(str(t.get("strategy") or ""))
                lot["rem"] -= use
                remaining -= use
                if lot["rem"] <= 1e-9:
                    stack.pop()
    return res


def _decision_realized(fills: List[Dict[str, Any]], realized: Dict[Any, Dict[str, Any]]) -> Dict[str, Any]:
    if not fills:
        return {"status": None, "pnl": None, "stop": None, "exit_ts": None}
    qty = sum(realized[t["id"]]["qty"] for t in fills if t["id"] in realized)
    closed = sum(realized[t["id"]]["closed_qty"] for t in fills if t["id"] in realized)
    unknown = any(realized[t["id"]]["pnl_unknown"] for t in fills if t["id"] in realized)
    pnl = sum(realized[t["id"]]["pnl"] for t in fills if t["id"] in realized)
    stop = any(realized[t["id"]]["stop"] for t in fills if t["id"] in realized)
    exits = [realized[t["id"]]["exit_ts"] for t in fills if t["id"] in realized and realized[t["id"]]["exit_ts"]]
    if qty <= 0:
        status = "open"
    elif closed >= qty - 1e-6:
        status = "pnl_unknown" if unknown else "closed"
    else:
        status = "partial" if closed > 0 else "open"
    return {"status": status, "pnl": round(pnl, 2) if status == "closed" else None, "stop": stop,
            "exit_ts": max(exits) if exits else None}


def _surge_guard_price(d: Dict[str, Any], guard_rows: List[Dict[str, Any]]) -> Tuple[bool, Optional[float]]:
    for g in guard_rows:
        if g["symbol"] == d["symbol"] and d["decided_at"] <= g["decided_at"] <= d["decided_at"] + timedelta(seconds=120) \
                and str(g.get("reason") or "").startswith("surge_block"):
            return True, _f(g.get("price"))
    return False, None


def build_records(decisions, guard_rows, trades, bars_by_symbol, index_by_date,
                  window_min: int = 10, fallback_day_close: bool = False,
                  ohlc_by_symbol: Optional[Dict[str, Dict[date, Dict[str, Any]]]] = None,
                  stop_sim: Optional[float] = None,
                  journal_late: Optional[List[Dict[str, Any]]] = None) -> List[Dict[str, Any]]:
    fills_by_dec, fill_meta = match_fills_ex(decisions, trades, window_min, journal_late)
    realized = match_realized(trades)
    recs: List[Dict[str, Any]] = []
    for d in decisions:
        feats = parse_features(d.get("features_json"))
        snap_v = feats.get("snapshot_v")
        if str(feats.get("action") or "").lower() == "sell":
            continue  # 매도 결정은 대상 아님
        day = kst_date(d["decided_at"])
        bars = bars_by_symbol.get(d["symbol"], {})
        missing: Dict[str, str] = {}
        src: Dict[str, str] = {}

        fills = fills_by_dec.get(d["id"], [])
        fq = sum(_f(t["quantity"]) or 0 for t in fills)
        fill_avg = (sum((_f(t["price"]) or 0) * (_f(t["quantity"]) or 0) for t in fills) / fq) if fq > 0 else None

        snap_price = _f(feats.get("price"))
        dec_price = _f(d.get("price"))
        guard_blocked, guard_price = _surge_guard_price(d, guard_rows)
        prot = feats.get("protection") if isinstance(feats.get("protection"), dict) else {}
        surge_blocked = guard_blocked or prot.get("blocked") == "surge_block"

        ref, ref_src = None, None
        for val, name in ((snap_price, "snapshot"), (dec_price, "decision"), (guard_price, "guard_row"), (fill_avg, "fill")):
            if val and val > 0:
                ref, ref_src = val, name
                break
        if ref is None and fallback_day_close:
            c = bars.get(day)
            if c:
                ref, ref_src = c, "day_close"
        if ref is None:
            missing["price"] = "no_price"
        src["price"] = ref_src or "none"

        entry, entry_src = (fill_avg, "fill") if fill_avg else (ref, ref_src)
        fr = forward_returns(bars, day, entry) if entry else forward_returns(bars, day, None)
        if entry is None:
            missing["returns"] = "no_entry_price"
        else:
            for k in HORIZONS:
                if fr[f"r{k}"] is None:
                    missing[f"r{k}"] = "bar_missing_or_not_yet"
            if fr["mfe5"] is None:
                missing["mfe5"] = "window_incomplete"

        # 가격대: 스냅샷 > 계산
        band = feats.get("price_band") if feats.get("price_band") in BAND_ORDER else None
        band_src = "snapshot" if band else None
        if band is None:
            band = price_band(ref or fill_avg)
            band_src = "computed" if band else None
        if band is None:
            missing["price_band"] = "no_price"
        src["price_band"] = band_src or "none"

        # pct5: 스냅샷 > 재계산
        p5 = _f(feats.get("pct5"))
        p5_src = "snapshot" if p5 is not None else None
        if p5 is None:
            p5 = pct5_from_bars(bars, day, ref or fill_avg)
            p5_src = "recomputed" if p5 is not None else None
        if p5 is None:
            missing["pct5"] = "no_price_or_base_bar"
        src["pct5"] = p5_src or "none"

        # 시장(KOSPI 당일): market_index_daily > 스냅샷 kospi_rate
        mk = index_by_date.get((day, KOSPI_CODE))
        mk_src = "market_index_daily" if mk is not None else None
        if mk is None and _f(feats.get("kospi_rate")) is not None:
            mk, mk_src = _f(feats.get("kospi_rate")), "snapshot"
        if mk is None:
            missing["market"] = "index_unavailable"
        src["market"] = mk_src or "none"

        strategy = d.get("strategy") or feats.get("strategy")
        if not strategy:
            missing["strategy"] = "strategy_missing"
        sizing = feats.get("sizing") if isinstance(feats.get("sizing"), dict) else {}

        rz = _decision_realized(fills, realized)
        if fills and rz["status"] != "closed":
            missing["pnl"] = rz["status"]
        sres = None
        if stop_sim:
            sres, swhy = simulate_stop((ohlc_by_symbol or {}).get(d["symbol"], {}), day, entry, stop_sim, fr["r5"])
            if swhy:
                missing["stop_sim"] = swhy
        rec = {
            "id": d["id"], "symbol": d["symbol"], "decision": d["decision"], "decided_at": d["decided_at"].isoformat(),
            "date": day.isoformat(), "strategy": strategy, "filled": bool(fills), "filled_qty": fq or None,
            "late": bool(fills) and fill_meta.get(d["id"], {}).get("late", False),
            "fill_via": sorted(fill_meta.get(d["id"], {}).get("via", [])),
            "entry_price": entry, "entry_source": entry_src or "none", "ref_price": ref,
            "price_band": band, "pct5": None if p5 is None else round(p5, 2), "pct5_bucket": pct5_bucket(p5),
            "market_kospi": mk, "market_bucket": market_bucket(mk), "surge_blocked": surge_blocked,
            "surge_guard_price": guard_price,
            "pnl": rz["pnl"], "pnl_status": rz["status"], "stop_loss": rz["stop"], "exit_at": rz["exit_ts"].isoformat() if rz["exit_ts"] else None,
            "strategy_mult": sizing.get("strategy_mult"), "final_qty": sizing.get("final_qty"),
            "snapshot_v": snap_v, "sources": src, "missing": missing,
        }
        rec.update(fr)
        if stop_sim:
            rec.update(stop_ret=None if sres is None else sres["ret"], stop_hit=None if sres is None else sres["hit"],
                       stop_day=None if sres is None else sres["hit_day"], stop_gap=bool(sres and sres["gap"]),
                       stop_open_assumed=bool(sres and sres["open_assumed"]))
        recs.append(rec)
    return recs


# ───────────────────────── 집계 ─────────────────────────

def _avg(vals: List[float]) -> Optional[float]:
    return sum(vals) / len(vals) if vals else None


def aggregate(recs: List[Dict[str, Any]], fill_recs: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
    """recs = 수익률·건수 기준(--dedupe-symbol-day면 대표 결정만), fill_recs = 체결/손익 집계 기준(없으면 recs와 같음).
    dedupe를 켜도 체결·손익은 그룹 안 모든 체결 결정을 포함하도록 fill_recs를 따로 받는다."""
    filled = [r for r in (recs if fill_recs is None else fill_recs) if r["filled"]]
    closed = [r for r in filled if r["pnl_status"] == "closed" and r["pnl"] is not None]
    wins = [r for r in closed if r["pnl"] > 0]
    out: Dict[str, Any] = {
        "n": len(recs), "filled": len(filled), "late": sum(1 for r in filled if r.get("late")), "closed": len(closed),
        "win_rate": (len(wins) / len(closed)) if closed else None,
        "avg_pnl": _avg([r["pnl"] for r in closed]),
        "sum_pnl": sum(r["pnl"] for r in closed) if closed else None,
        "stop_loss": sum(1 for r in closed if r["stop_loss"]),
    }
    for k in ("r1", "r3", "r5", "mfe5", "mae5"):
        vals = [r[k] for r in recs if r.get(k) is not None]
        out[k] = {"avg": _avg(vals), "n": len(vals)}
    return out


def fills_by_representative(reps: List[Dict[str, Any]], all_recs: List[Dict[str, Any]]) -> Dict[Any, List[Dict[str, Any]]]:
    """--dedupe-symbol-day: 대표 결정 id -> 같은 종목-일의 모든 결정(대표 포함). 체결·손익을 대표가 속한 구간에 합산하는 데 쓴다."""
    by_day: Dict[Tuple[str, str], List[Dict[str, Any]]] = defaultdict(list)
    for r in all_recs:
        by_day[(r["symbol"], r["date"])].append(r)
    return {r["id"]: by_day[(r["symbol"], r["date"])] for r in reps}


def group_table(recs: List[Dict[str, Any]], key: str, order: Optional[List[str]] = None,
                fills_by_rep: Optional[Dict[Any, List[Dict[str, Any]]]] = None) -> List[Dict[str, Any]]:
    groups: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for r in recs:
        groups[r.get(key) if r.get(key) is not None else UNKNOWN].append(r)
    keys = list(order or []) + sorted((k for k in groups if k not in (order or []) and k != UNKNOWN),
                                       key=lambda k: -len(groups[k]))
    if UNKNOWN in groups:
        keys.append(UNKNOWN)

    def _fill_recs(g):
        return None if fills_by_rep is None else [x for r in g for x in fills_by_rep.get(r["id"], [r])]
    return [dict(key=k, **aggregate(groups[k], _fill_recs(groups[k]))) for k in keys if k in groups]


def dedupe_symbol_day(recs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    seen, out = set(), []
    for r in sorted(recs, key=lambda r: r["decided_at"]):
        k = (r["symbol"], r["date"])
        if k not in seen:
            seen.add(k)
            out.append(r)
    return out


def _forward_only_row(label: str, recs: List[Dict[str, Any]]) -> Dict[str, Any]:
    a = aggregate(recs)
    r5 = [r["r5"] for r in recs if r["r5"] is not None]
    return {"key": label, "n": len(recs), "r1": a["r1"], "r3": a["r3"], "r5": a["r5"], "mfe5": a["mfe5"],
            "mae5": a["mae5"], "r5_pos_rate": (sum(1 for v in r5 if v > 0) / len(r5)) if r5 else None}


def forward_table(recs: List[Dict[str, Any]], with_strategy: bool = True) -> List[Dict[str, Any]]:
    rows = [_forward_only_row("전체", recs)]
    if with_strategy:
        by: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        for r in recs:
            by[r.get("strategy") or UNKNOWN].append(r)
        for k in sorted(by, key=lambda k: -len(by[k])):
            rows.append(_forward_only_row(k, by[k]))
    return rows


def exclusion_summary(recs: List[Dict[str, Any]]) -> Dict[str, int]:
    c: Counter = Counter()
    for r in recs:
        for field, why in r["missing"].items():
            c[f"{field}:{why}"] += 1
    return dict(sorted(c.items(), key=lambda kv: -kv[1]))


def source_summary(recs: List[Dict[str, Any]]) -> Dict[str, Dict[str, int]]:
    out: Dict[str, Counter] = defaultdict(Counter)
    for r in recs:
        for f, s in r["sources"].items():
            out[f][s] += 1
        out["snapshot_v"][str(r.get("snapshot_v") or "none")] += 1
        out["entry"][r["entry_source"]] += 1
    return {k: dict(v) for k, v in out.items()}


def stop_row(recs: List[Dict[str, Any]]) -> Dict[str, Any]:
    sims = [r for r in recs if r.get("stop_ret") is not None]
    n_sim = len(sims)
    c5 = [r["r5"] for r in sims if r.get("r5") is not None]
    return {"n": len(recs), "n_sim": n_sim, "insufficient": n_sim < STOP_MIN_N,
            "stop_avg": _avg([r["stop_ret"] for r in sims]),
            "hit_rate": (sum(1 for r in sims if r["stop_hit"]) / n_sim) if n_sim else None,
            "close5_avg": _avg(c5), "gap_n": sum(1 for r in sims if r.get("stop_gap")),
            "open_assumed_n": sum(1 for r in sims if r.get("stop_open_assumed"))}


def build_stop_section(blocked: List[Dict[str, Any]], passed: List[Dict[str, Any]], pct: float) -> Dict[str, Any]:
    """차단된 결정(가상)과 차단되지 않은 EXECUTE를 같은 묶음 기준으로 나란히 비교한다."""
    def strat(r):
        return r.get("strategy") or UNKNOWN
    counts = Counter(strat(r) for r in blocked + passed)
    others = [k for k, _ in counts.most_common() if k != RSI_STRATEGY]
    groups: List[Tuple[str, Any]] = [("전체", lambda r: True),
                                      (f"전체({RSI_STRATEGY} 제외)", lambda r: strat(r) != RSI_STRATEGY),
                                      (f"전략 {RSI_STRATEGY}", lambda r: strat(r) == RSI_STRATEGY)]
    groups += [(f"전략 {k}", (lambda kk: (lambda r: strat(r) == kk))(k)) for k in others]
    for b in PCT5_ORDER + [UNKNOWN]:
        pred = (lambda bb: (lambda r: (r.get("pct5_bucket") or UNKNOWN) == bb))(b)
        if any(pred(r) for r in blocked + passed):
            groups.append((f"pct5 {b}", pred))
    rows = []
    for label, pred in groups:
        b_rows, p_rows = [r for r in blocked if pred(r)], [r for r in passed if pred(r)]
        if not b_rows and not p_rows and label not in ("전체", f"전략 {RSI_STRATEGY}"):
            continue
        br, pr_ = stop_row(b_rows), stop_row(p_rows)
        avoided = None if (br["insufficient"] or br["stop_avg"] is None) else -br["stop_avg"]
        rows.append({"group": label, "blocked": br, "passed": pr_, "avoided_pp": avoided})
    excl = Counter(r["missing"].get("stop_sim") for r in blocked + passed if r["missing"].get("stop_sim"))
    return {
        "pct": pct,
        "note": (f"-{pct:g}% 손절을 가정한 5거래일 가상 결과. '차단효과'는 차단 결정의 손절 반영 평균 수익률의 부호를 뒤집은 값"
                 "(양수 = 차단으로 피한 평균 손실, %p). 종목-일 단위 결정, 체결 없는 가상 수익률이다."),
        "min_n": STOP_MIN_N, "rows": rows, "exclusions": dict(excl),
    }


def build_report(decisions, guard_rows, trades, bars_by_symbol, index_by_date, params: Dict[str, Any],
                 ohlc_by_symbol: Optional[Dict[str, Dict[date, Dict[str, Any]]]] = None,
                 journal_late: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Any]:
    exec_decisions = [d for d in decisions if d["decision"] in EXEC_DECISIONS]
    skip_decisions = [d for d in decisions if d["decision"] == "SKIP"]
    wf, fb = params.get("fill_window_min", 10), params.get("fallback_day_close", False)
    stop_pct = params.get("stop_sim")
    recs_all = build_records(exec_decisions, guard_rows, trades, bars_by_symbol, index_by_date, wf, fb,
                             ohlc_by_symbol=ohlc_by_symbol, stop_sim=stop_pct, journal_late=journal_late)
    recs, dedupe_info, fbr = recs_all, None, None
    if params.get("dedupe_symbol_day"):
        recs, dedupe_info = dedupe_representative(recs_all)
        fbr = fills_by_representative(recs, recs_all)
    extra = ([DEDUPE_ASSUMPTION] if dedupe_info else []) + (STOP_ASSUMPTIONS if stop_pct else [])
    report: Dict[str, Any] = {
        "params": {k: (v.isoformat() if isinstance(v, date) else v) for k, v in params.items()},
        "assumptions": ASSUMPTIONS + extra,
        "totals": aggregate(recs, recs_all if fbr is not None else None),
        "tables": {
            "strategy": group_table(recs, "strategy", fills_by_rep=fbr),
            "price_band": group_table(recs, "price_band", BAND_ORDER, fills_by_rep=fbr),
            "pct5": group_table(recs, "pct5_bucket", PCT5_ORDER, fills_by_rep=fbr),
            "market": group_table(recs, "market_bucket", MKT_ORDER, fills_by_rep=fbr),
        },
        "exclusions": exclusion_summary(recs),
        "sources": source_summary(recs),
    }
    surge = dedupe_symbol_day([r for r in recs if r["surge_blocked"]])
    report["surge_hypothetical"] = {
        "note": "surge_block으로 차단된 결정을 '차단 안 했다면' 가정한 사후 수익률(종목-일 첫 결정, 체결 없음 — 수량·손익은 가정하지 않음).",
        "table": forward_table(surge),
        "pct5_buckets": [_forward_only_row(k, [r for r in surge if (r["pct5_bucket"] or UNKNOWN) == k])
                         for k in PCT5_ORDER + [UNKNOWN] if any((r["pct5_bucket"] or UNKNOWN) == k for r in surge)],
    }
    passed = dedupe_symbol_day([r for r in recs if not r["surge_blocked"]])
    report["control"] = {"execute_not_surge_blocked": _forward_only_row("EXECUTE(차단 아님, 종목-일)", passed)}
    if dedupe_info:
        report["dedupe"] = dedupe_info
    if stop_pct:
        report["stop_sim"] = build_stop_section(surge, passed, stop_pct)
    if params.get("include_skip"):
        srecs = _build_skip_records(skip_decisions, bars_by_symbol, index_by_date, fb)
        report["skip_control"] = {
            "note": "AI가 SKIP한 매수 신호(종목-일 첫 결정)의 사후 수익률 — EXECUTE와 비교용 대조군.",
            "table": forward_table(dedupe_symbol_day(srecs)),
            "exclusions": exclusion_summary(srecs),
        }
    report["records"] = recs_all
    return report


def _build_skip_records(skip_decisions, bars_by_symbol, index_by_date, fallback_day_close) -> List[Dict[str, Any]]:
    """SKIP 결정: 체결/손익 없음. build_records의 가격·수익률 로직을 재사용하기 위해 EXECUTE 취급으로 흉내 낸다."""
    shadow = [dict(d, decision="EXECUTE") for d in skip_decisions]
    recs = build_records(shadow, [], [], bars_by_symbol, index_by_date, 10, fallback_day_close)
    for r in recs:
        r["decision"] = "SKIP"
    return recs


# ───────────────────────── 출력 ─────────────────────────

def _p(v: Optional[float], digits: int = 2, sign: bool = True) -> str:
    if v is None:
        return "-"
    return f"{v:+.{digits}f}%" if sign else f"{v:.{digits}f}%"


def _ra(a: Dict[str, Any]) -> str:
    return "-" if a["avg"] is None else f"{a['avg']:+.2f}%({a['n']})"


def _money(v: Optional[float]) -> str:
    return "-" if v is None else f"{v:,.0f}"


def _md(headers: List[str], rows: List[List[str]]) -> str:
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join(["---"] * len(headers)) + "|"]
    out += ["| " + " | ".join(r) + " |" for r in rows]
    return "\n".join(out)


def _main_table(title: str, rows: List[Dict[str, Any]], first: str) -> str:
    hdr = [first, "건수", "체결", "late", "청산", "승률", "평균손익", "손익합", "손절", "1일", "3일", "5일", "MFE5", "MAE5"]
    body = [[str(r["key"]), str(r["n"]), str(r["filled"]), str(r.get("late", 0)), str(r["closed"]),
             "-" if r["win_rate"] is None else f"{r['win_rate'] * 100:.0f}%", _money(r["avg_pnl"]), _money(r["sum_pnl"]),
             str(r["stop_loss"]), _ra(r["r1"]), _ra(r["r3"]), _ra(r["r5"]), _ra(r["mfe5"]), _ra(r["mae5"])] for r in rows]
    return f"### {title}\n\n" + _md(hdr, body)


def _fwd_table(title: str, rows: List[Dict[str, Any]], first: str = "구분") -> str:
    hdr = [first, "건수", "1일", "3일", "5일", "5일 양수비율", "MFE5", "MAE5"]
    body = [[str(r["key"]), str(r["n"]), _ra(r["r1"]), _ra(r["r3"]), _ra(r["r5"]),
             "-" if r["r5_pos_rate"] is None else f"{r['r5_pos_rate'] * 100:.0f}%", _ra(r["mfe5"]), _ra(r["mae5"])]
            for r in rows]
    return f"### {title}\n\n" + _md(hdr, body)


def _stop_cell(row: Dict[str, Any], field: str) -> str:
    if row["insufficient"]:
        return "표본부족"
    if field == "hit_rate":
        return "-" if row["hit_rate"] is None else f"{row['hit_rate'] * 100:.0f}%"
    return _p(row[field])


def _stop_table(st: Dict[str, Any]) -> str:
    hdr = ["구분", "차단 표본(판정/전체)", "차단 손절반영 5일", "차단 손절도달", "차단 단순 5일종가",
           "미차단 표본(판정/전체)", "미차단 손절반영 5일", "미차단 손절도달", "미차단 단순 5일종가", "차단효과(%p)"]
    body = []
    for r in st["rows"]:
        b, p = r["blocked"], r["passed"]
        body.append([r["group"], f"{b['n_sim']}/{b['n']}", _stop_cell(b, "stop_avg"), _stop_cell(b, "hit_rate"),
                     _stop_cell(b, "close5_avg"), f"{p['n_sim']}/{p['n']}", _stop_cell(p, "stop_avg"),
                     _stop_cell(p, "hit_rate"), _stop_cell(p, "close5_avg"),
                     "표본부족" if b["insufficient"] else ("-" if r["avoided_pp"] is None else f"{r['avoided_pp']:+.2f}")])
    return _md(hdr, body)


def render_markdown(rep: Dict[str, Any]) -> str:
    p, t = rep["params"], rep["totals"]
    late_txt = f" 중 지연 체결(late) {t['late']}" if t.get("late") else ""
    parts = [f"# 자비스 결정 사후 결과 리포트 ({p['start']} ~ {p['end']})", "",
             f"- 대상: EXECUTE/EXECUTE_SMALL 매수 결정 {t['n']}건 (체결 {t['filled']}{late_txt}, 청산·pnl 확인 {t['closed']}, 손절 {t['stop_loss']})"
             + (", SKIP 대조군 포함" if p.get("include_skip") else ""),
             f"- 체결 매칭: features_json.fill > 지연체결 매매일지(같은 날 직전 결정) > 기본 창 {p.get('fill_window_min', 10)}분"
             f"{'(지정값)' if p.get('fill_window_explicit') else ''}, 결정일 종가 대체: {'켬' if p.get('fallback_day_close') else '끔'}"]
    if "dedupe" in rep:
        dd = rep["dedupe"]
        parts.append(f"- 종목-일 중복 제거: 켬 — {dd['symbol_days']}개 종목-일, 결정 {dd['before']}건 중 대표 {dd['after']}건만 집계, "
                     f"중복 제외 {dd['excluded']}건(그중 체결 있던 결정 {dd['excluded_with_fills']}건 — 체결·손익 집계에는 포함, 수익률 표에서만 제외). 대표 규칙: {dd['rule']}")
    parts += ["", "## 가정", ""] + [f"- {a}" for a in rep["assumptions"]] + [""]
    parts += ["## 구간별 기대값", "", _main_table("전체", [dict(key="전체", **t)], "구분"), "",
              _main_table("전략별", rep["tables"]["strategy"], "전략"), "",
              _main_table("가격대별", rep["tables"]["price_band"], "가격대"), "",
              _main_table("pct5 구간별", rep["tables"]["pct5"], "pct5"), "",
              _main_table("시장(KOSPI 당일 등락)별", rep["tables"]["market"], "KOSPI"), ""]
    sh = rep["surge_hypothetical"]
    parts += ["## surge_block 차단 결정의 가상 결과", "", sh["note"], "",
              _fwd_table("전체/전략별", sh["table"]), "", _fwd_table("pct5 구간별", sh["pct5_buckets"], "pct5"), "",
              _fwd_table("참고: 차단되지 않은 EXECUTE", [rep["control"]["execute_not_surge_blocked"]]), ""]
    if "stop_sim" in rep:
        st = rep["stop_sim"]
        parts += [f"## 손절 반영 가상 결과 (-{st['pct']:g}%)", "", st["note"], "", _stop_table(st), ""]
        if st["exclusions"]:
            parts += ["손절 판정 제외 사유: " + ", ".join(f"{k} {v}건" for k, v in st["exclusions"].items()), ""]
        gap = sum(r["blocked"]["gap_n"] + r["passed"]["gap_n"] for r in st["rows"][:1])
        oa = sum(r["blocked"]["open_assumed_n"] + r["passed"]["open_assumed_n"] for r in st["rows"][:1])
        parts += [f"(전체 기준 갭하락 시가체결 {gap}건, 시가 없어 -{st['pct']:g}% 가정 {oa}건. '표본부족'은 판정 가능 건수 {st['min_n']} 미만)", ""]
    if "skip_control" in rep:
        sc = rep["skip_control"]
        parts += ["## SKIP 대조군", "", sc["note"], "", _fwd_table("SKIP 결정", sc["table"]), ""]
    parts += ["## 제외 사유(건수)", ""]
    ex = rep["exclusions"]
    parts += [f"- {k}: {v}" for k, v in ex.items()] if ex else ["- 없음"]
    parts += ["", "## 값 출처(건수)", ""] + [f"- {k}: {json.dumps(v, ensure_ascii=False)}" for k, v in rep["sources"].items()]
    return "\n".join(parts) + "\n"


def to_json(rep: Dict[str, Any], with_records: bool) -> str:
    d = dict(rep)
    if not with_records:
        d.pop("records", None)
    return json.dumps(d, ensure_ascii=False, indent=2, default=str)


# ───────────────────────── DB (SELECT만) ─────────────────────────

SQL_DECISIONS = """
    SELECT id, symbol, decision, source, strategy, price, decided_at, features_json, reason
    FROM stark_decisions
    WHERE decided_at >= $1 AND decided_at < $2
      AND source IN ('ai', 'rule')
      AND (decision = ANY($3::text[]))
    ORDER BY decided_at
"""
SQL_GUARD_SURGE = """
    SELECT symbol, decided_at, reason, price
    FROM stark_decisions
    WHERE decided_at >= $1 AND decided_at < $2 AND source = 'execution_guard' AND reason LIKE 'surge_block%'
"""
SQL_TRADES = """
    SELECT id, symbol, side, price, quantity, strategy, pnl, ts
    FROM trade_history
    WHERE bot = 'stock_trader' AND asset_type = 'stock' AND ts >= $1
    ORDER BY ts, id
"""
SQL_BARS = """
    SELECT symbol, ts AS d, open, low, close FROM stock_daily_ohlcv
    WHERE symbol = ANY($1::text[]) AND ts >= $2 AND close IS NOT NULL
"""
SQL_INDEX = """
    SELECT date AS d, index_code, change_rate FROM market_index_daily WHERE date >= $1 AND date <= $2
"""
SQL_JOURNAL_LATE = """
    SELECT symbol, ts, qty, price FROM trade_journal
    WHERE jarvis_decision = 'EXECUTE_UNCERTAIN_FILLED_LATE' AND action = 'buy' AND ts >= $1 AND ts < $2
"""
ALL_SQL = [SQL_DECISIONS, SQL_GUARD_SURGE, SQL_TRADES, SQL_BARS, SQL_INDEX, SQL_JOURNAL_LATE]


def _scrub(msg: str, dsn: str) -> str:
    return msg.replace(dsn, "<db-url>") if dsn else msg


async def fetch_data(dsn: str, start: date, end: date, include_skip: bool) -> Dict[str, Any]:  # noqa: C901
    import asyncpg  # 서비스 이미지와 같은 드라이버
    ssl_mode = os.getenv("AUTOTRADER_DB_SSL") or None
    kw = {"ssl": ssl_mode} if ssl_mode else {}
    conn = await asyncpg.connect(dsn, timeout=20, **kw)
    try:
        await conn.execute("SET default_transaction_read_only = on")
        await conn.execute("SET statement_timeout = '90s'")
        t0 = datetime.combine(start, datetime.min.time(), KST)
        t1 = datetime.combine(end + timedelta(days=1), datetime.min.time(), KST)
        kinds = list(EXEC_DECISIONS) + (["SKIP"] if include_skip else [])
        decisions = [dict(r) for r in await conn.fetch(SQL_DECISIONS, t0, t1, kinds)]
        if include_skip:  # SKIP은 AI가 매수 신호를 건너뛴 것만(전략 사유로 시작) — 실행 레이어 SKIP 제외
            decisions = [d for d in decisions if d["decision"] != "SKIP" or str(d.get("reason") or "").startswith("전략:")]
        guards = [dict(r) for r in await conn.fetch(SQL_GUARD_SURGE, t0, t1)]
        trades = [dict(r) for r in await conn.fetch(SQL_TRADES, t0 - timedelta(days=60))]
        symbols = sorted({d["symbol"] for d in decisions})
        bars: Dict[str, Dict[date, float]] = defaultdict(dict)
        ohlc: Dict[str, Dict[date, Dict[str, Any]]] = defaultdict(dict)
        for r in await conn.fetch(SQL_BARS, symbols, start - timedelta(days=20)):
            d = r["d"].date() if hasattr(r["d"], "date") else r["d"]
            bars[r["symbol"]][d] = float(r["close"])
            ohlc[r["symbol"]][d] = {"open": _f(r["open"]), "low": _f(r["low"]), "close": float(r["close"])}
        index: Dict[Tuple[date, str], float] = {}
        warn = None
        journal_late: List[Dict[str, Any]] = []
        try:
            journal_late = [dict(r) for r in await conn.fetch(SQL_JOURNAL_LATE, t0, t1 + timedelta(days=1))]
        except Exception as e:  # 권한 없음 등 — features_json.fill과 기본 창만 사용
            warn = f"trade_journal 조회 불가({type(e).__name__}) — 지연 체결 매칭은 features_json.fill과 기본 창만 사용"
        try:
            for r in await conn.fetch(SQL_INDEX, start, end):
                if r["change_rate"] is not None:
                    index[(r["d"], str(r["index_code"]))] = float(r["change_rate"])
        except Exception as e:  # 권한 없음 등 — 스냅샷 kospi_rate로 폴백
            w = f"market_index_daily 조회 불가({type(e).__name__}) — 스냅샷 kospi_rate만 사용"
            warn = f"{warn}; {w}" if warn else w
        return {"decisions": decisions, "guards": guards, "trades": trades, "bars": bars, "ohlc": ohlc, "index": index,
                "journal_late": journal_late, "warn": warn}
    finally:
        await conn.close()


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="자비스 결정 사후 결과 리포트(읽기 전용)")
    yesterday = datetime.now(KST).date() - timedelta(days=1)
    ap.add_argument("--start", type=lambda s: datetime.strptime(s, "%Y-%m-%d").date(), default=DEFAULT_START)
    ap.add_argument("--end", type=lambda s: datetime.strptime(s, "%Y-%m-%d").date(), default=yesterday)
    ap.add_argument("--include-skip", action="store_true", help="AI SKIP 결정도 대조군으로 별도 집계")
    ap.add_argument("--json", action="store_true", help="마크다운 대신 JSON 출력")
    ap.add_argument("--records", action="store_true", help="--json에 결정별 레코드 포함")
    ap.add_argument("--fill-window-min", type=int, default=None,
                    help="(c) 기본 창: 결정 후 체결로 매칭할 최대 분(기본 10). features_json.fill·지연체결 매매일지 매칭은 이 값과 무관하게 먼저 적용")
    ap.add_argument("--dedupe-symbol-day", action="store_true",
                    help="모든 표를 종목-일 대표 결정 1건만 집계(체결 우선, 없으면 가장 이른 결정). 기본 off")
    ap.add_argument("--stop-sim", type=float, default=None, metavar="PCT",
                    help="진입가 대비 -PCT%% 손절 가정 가상 결과(일봉 저가, 권장 2.0). 기본 off")
    ap.add_argument("--fallback-day-close", action="store_true", help="가격이 없는 결정은 결정일 종가를 기준가로 사용")
    a = ap.parse_args(argv)
    a.fill_window_explicit = a.fill_window_min is not None
    if a.fill_window_min is None:
        a.fill_window_min = 10
    elif a.fill_window_min < 0:
        ap.error("--fill-window-min은 0 이상이어야 합니다")
    if a.start > a.end:
        ap.error("--start가 --end보다 늦습니다")
    if a.stop_sim is not None and not (0 < a.stop_sim < 100):
        ap.error("--stop-sim은 0~100 사이 값(예: 2.0)이어야 합니다")
    return a


def main(argv: Optional[List[str]] = None) -> int:
    a = parse_args(argv)
    dsn = os.getenv("AUTOTRADER_DB_URL", "")
    if not dsn:
        print("환경변수 AUTOTRADER_DB_URL이 설정되지 않았습니다(값은 출력하지 않습니다).", file=sys.stderr)
        return 2
    try:
        data = asyncio.run(fetch_data(dsn, a.start, a.end, a.include_skip))
    except Exception as e:
        print(f"DB 조회 실패: {type(e).__name__}: {_scrub(str(e), dsn)}", file=sys.stderr)
        return 1
    if data["warn"]:
        print(f"[경고] {data['warn']}", file=sys.stderr)
    params = {"start": a.start, "end": a.end, "include_skip": a.include_skip,
              "fill_window_min": a.fill_window_min, "fallback_day_close": a.fallback_day_close}
    if a.fill_window_explicit:
        params["fill_window_explicit"] = True
    if a.dedupe_symbol_day:
        params["dedupe_symbol_day"] = True
    if a.stop_sim:
        params["stop_sim"] = a.stop_sim
    rep = build_report(data["decisions"], data["guards"], data["trades"], data["bars"], data["index"], params,
                       ohlc_by_symbol=data["ohlc"], journal_late=data.get("journal_late"))
    print(to_json(rep, a.records) if a.json else render_markdown(rep))
    return 0


if __name__ == "__main__":
    sys.exit(main())
