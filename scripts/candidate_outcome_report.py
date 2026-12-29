#!/usr/bin/env python3
"""
자비스 후보(매수/SKIP)의 이후 실제 1분봉 경로 판정 리포트 (읽기 전용) — [AT] feat/candidate-outcome-report

질문: "-2% 손절 / +3·4·5% 익절 규칙을 쓰면 SKIP한 후보를 샀을 때 이득이었나, 매수한 후보는 어땠나."

* 대상: stark_decisions의 source='ai' 행(EXECUTE, EXECUTE_SMALL, SKIP) 중 decided_at이 --since(기본 2026-12-28 KST)
  이후 --until(기본 오늘 KST)까지. 같은 종목·같은 KST 날짜는 가장 이른 행 1건만 센다.
* 가격 경로: stock_ohlcv의 신규(진짜) 1분봉만 쓴다. 조건은 dashboard/main.py의 OHLCV_TRUE_MINUTE_SQL과 동일
  (ts <= created_at AND open/high/low/close > 0). 구형 행(ts가 created_at보다 약 +9시간)은 진짜 분봉이 아니라 쓰지 않는다.
* 진입: 결정 시각 이후(ts > decided_at, 장 시작 전 결정이면 09:00 이후) 첫 분봉의 시가. 그 분봉부터 15:20(KST)까지
  분봉을 순서대로 따라가며 목표(+N%)가 먼저 닿는지 손절(-S%)이 먼저 닿는지 본다. 같은 분봉에서 둘 다 닿으면 손절 먼저
  (비관). 끝까지 안 닿으면 15:20 이전 마지막 분봉 종가로 청산(시간만료). 왕복 비용(--cost, 기본 0.25%)을 차감한다.
  목표·손절은 정확히 그 가격에 체결된다고 가정한다(갭·슬리피지 미반영).
* 제외(사유 표기): 분봉 없음 / 진입 분봉이 결정(또는 09:00)보다 --max-entry-gap분 초과 지연 / 진입~15:20 분봉 수가
  기대치의 --min-coverage 미만 / 마감(15:20) 이후 결정 / 당일 장 미마감.
* 분류: (a) 매수(EXECUTE+EXECUTE_SMALL) / SKIP, (b) 급등 대상 여부 — common/protective_rules.surge_pcts 산식(결정 직전 완성
  일봉 종가 기준 5거래일 수익률 >= 10% 또는 당일 등락 >= 7%, stock_daily_ohlcv), (c) SKIP이면 reason 앞 40자 상위 사유.
* 손익분기 승률 = (손절+비용)/(목표+손절). 익절률이 이보다 높아야 규칙이 이득(시간만료 손익은 평균 손익에 반영).
* 표본 10건 미만 그룹은 '표본부족'.
* 읽기 전용: SELECT만 실행(세션도 default_transaction_read_only=on). 접속은 AUTOTRADER_DB_URL만 쓰고 출력·오류에서 제거한다.

사용 예(저장소 루트, 드라이버 asyncpg 필요):
  export AUTOTRADER_DB_URL=...            # 읽기 전용 계정 권장 (AUTOTRADER_DB_SSL=disable|prefer|require 선택)
  python scripts/candidate_outcome_report.py
  python scripts/candidate_outcome_report.py --since 2026-12-28 --until 2026-12-30 --targets 3,4,5 --stop 2 --cost 0.25
"""
import argparse
import asyncio
import os
import sys
from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from common.market_calendar import is_trading_day  # noqa: E402,F401
from common.protective_rules import surge_pcts  # noqa: E402

KST = timezone(timedelta(hours=9))
DEFAULT_SINCE = date(2026, 12, 28)
DEFAULT_TARGETS = (3.0, 4.0, 5.0)
DEFAULT_STOP = 2.0
DEFAULT_COST = 0.25
MARKET_OPEN = time(9, 0)
MARKET_END = time(15, 20)
MAX_ENTRY_GAP_MIN = 10
MIN_COVERAGE = 0.5
MIN_N = 10                 # 이 미만이면 '표본부족'
SURGE_5D_PCT = 10.0        # common.config.SURGE_5D_BLOCK_PCT 기본값과 동일(보고서 고정 기준)
SURGE_1D_PCT = 7.0         # common.config.SURGE_1D_BLOCK_PCT 기본값과 동일
DAILY_STALE_DAYS = 5       # 마지막 완성 일봉이 결정일보다 이만큼(달력일) 넘게 오래되면 급등 판정 불가
TOP_REASONS = 10
EXEC_DECISIONS = ("EXECUTE", "EXECUTE_SMALL")
KINDS = ("매수", "SKIP")
SURGE_LABELS = ("급등", "비급등", "미상")

# dashboard/main.py OHLCV_TRUE_MINUTE_SQL과 같은 조건(tests가 두 문자열의 일치를 고정한다).
OHLCV_TRUE_MINUTE_SQL = "ts <= created_at AND open > 0 AND high > 0 AND low > 0 AND close > 0"

# ───────────────────────── DB (SELECT만) ─────────────────────────

SQL_DECISIONS = """
    SELECT id, symbol, name, decision, reason, price, decided_at
    FROM stark_decisions
    WHERE decided_at >= $1 AND decided_at < $2
      AND source = 'ai'
      AND decision = ANY($3::text[])
    ORDER BY decided_at, id
"""
SQL_MINUTE_BARS = f"""
    SELECT symbol, ts, open, high, low, close FROM stock_ohlcv
    WHERE symbol = ANY($1::text[]) AND ts >= $2 AND ts < $3 AND {OHLCV_TRUE_MINUTE_SQL}
    ORDER BY symbol, ts
"""
SQL_DAILY = """
    SELECT symbol, ts AS d, close FROM stock_daily_ohlcv
    WHERE symbol = ANY($1::text[]) AND ts >= $2 AND ts < $3 AND close IS NOT NULL AND close > 0
    ORDER BY symbol, ts
"""
ALL_SQL = [SQL_DECISIONS, SQL_MINUTE_BARS, SQL_DAILY]


def _scrub(msg: str, dsn: str) -> str:
    return msg.replace(dsn, "<db-url>") if dsn else msg


# ───────────────────────── 순수 함수 ─────────────────────────

def to_kst(dt: datetime) -> datetime:
    if dt.tzinfo is None:        # 방어: 시각대 없는 값은 UTC로 본다(timestamptz는 항상 aware로 온다)
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(KST)


def _f(v: Any) -> Optional[float]:
    try:
        return None if v is None else float(v)
    except (TypeError, ValueError):
        return None


def break_even_win_rate(target: float, stop: float, cost: float) -> float:
    """익절(+target%)이 이긴 판, 손절(-stop%)이 진 판이고 둘 다 비용을 낼 때 손익분기 승률(%).
    p*(target-cost) = (1-p)*(stop+cost) -> p = (stop+cost)/(target+stop). 예: +3/-2/0.25 -> 45.0."""
    return (stop + cost) / (target + stop) * 100.0


def simulate_path(path: Sequence[Dict[str, Any]], target_pct: float, stop_pct: float,
                  cost_pct: float) -> Dict[str, Any]:
    """진입 분봉(path[0])의 시가에 진입해 path를 순서대로 따라간다. outcome: target/stop/time.
    같은 분봉에서 손절가와 목표가가 모두 닿으면 손절 먼저. net = gross - cost."""
    entry = float(path[0]["open"])
    tp = entry * (100.0 + target_pct) / 100.0
    sl = entry * (100.0 - stop_pct) / 100.0
    eps = 1e-9
    for b in path:
        if float(b["low"]) <= sl + eps:
            return {"outcome": "stop", "gross": -stop_pct, "net": -stop_pct - cost_pct, "exit_ts": b["ts"]}
        if float(b["high"]) >= tp - eps:
            return {"outcome": "target", "gross": target_pct, "net": target_pct - cost_pct, "exit_ts": b["ts"]}
    last = path[-1]
    gross = (float(last["close"]) - entry) / entry * 100.0
    return {"outcome": "time", "gross": gross, "net": gross - cost_pct, "exit_ts": last["ts"]}


def classify_surge(daily: Sequence[Tuple[date, float]], decision_day: date,
                   price: Optional[float]) -> Tuple[str, Optional[float], Optional[float]]:
    """('급등'|'비급등'|'미상', pct5, pct1). base = decision_day 이전 완성 일봉 종가(오름차순).
    pct5/pct1 산식은 common.protective_rules.surge_pcts를 그대로 쓴다. 한 항목이라도 임계 이상이면 급등,
    둘 다 계산 불가이거나 마지막 일봉이 너무 오래됐으면 미상, 나머지는 비급등(운영 가드와 같은 fail-open)."""
    base_rows = [(d, float(c)) for d, c in daily if d < decision_day and c and float(c) > 0]
    if not base_rows or price is None or price <= 0:
        return "미상", None, None
    base_rows.sort(key=lambda x: x[0])
    if base_rows[-1][0] < decision_day - timedelta(days=DAILY_STALE_DAYS):
        return "미상", None, None
    pct5, pct1 = surge_pcts([c for _, c in base_rows], price)
    if pct5 is None and pct1 is None:
        return "미상", pct5, pct1
    if (pct5 is not None and pct5 >= SURGE_5D_PCT) or (pct1 is not None and pct1 >= SURGE_1D_PCT):
        return "급등", pct5, pct1
    return "비급등", pct5, pct1


def dedupe_decisions(decisions: Sequence[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], int]:
    """같은 종목·같은 KST 날짜는 decided_at이 가장 이른 행(동시각이면 id가 작은 행) 1건만. (대표 목록, 제거 건수)."""
    seen: Dict[Tuple[str, date], Dict[str, Any]] = {}
    for d in sorted(decisions, key=lambda x: (x["decided_at"], x.get("id") or 0)):
        key = (d["symbol"], to_kst(d["decided_at"]).date())
        if key not in seen:
            seen[key] = d
    kept = sorted(seen.values(), key=lambda x: (x["decided_at"], x.get("id") or 0))
    return kept, len(decisions) - len(kept)


def select_path(bars: Sequence[Dict[str, Any]], decided_at: datetime, now: Optional[datetime] = None,
                max_gap_min: float = MAX_ENTRY_GAP_MIN,
                min_coverage: float = MIN_COVERAGE) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
    """결정 이후 진입~15:20 분봉 경로. (경로, None) 또는 (None, 제외 사유)."""
    d = to_kst(decided_at)
    day = d.date()
    end_dt = datetime.combine(day, MARKET_END, KST)
    open_dt = datetime.combine(day, MARKET_OPEN, KST)
    if d >= end_dt:
        return None, "마감(15:20) 이후 결정"
    if now is not None and to_kst(now) < end_dt:
        return None, "당일 장 미마감(경로 미완료)"
    start = max(d, open_dt)
    rows = []
    for b in bars:
        t = to_kst(b["ts"])
        if t > d and t >= open_dt and t <= end_dt:
            o, h, l, c = _f(b["open"]), _f(b["high"]), _f(b["low"]), _f(b["close"])
            if o and h and l and c and o > 0 and h > 0 and l > 0 and c > 0:
                rows.append({"ts": t, "open": o, "high": h, "low": l, "close": c})
    rows.sort(key=lambda x: x["ts"])
    if not rows:
        return None, "분봉 없음(결정 이후)"
    gap_min = (rows[0]["ts"] - start).total_seconds() / 60.0
    if gap_min > max_gap_min:
        return None, f"진입 분봉 지연(>{max_gap_min:g}분)"
    expected = int((end_dt - rows[0]["ts"]).total_seconds() // 60) + 1
    if expected > 0 and len(rows) / expected < min_coverage:
        return None, f"분봉 부족(커버리지<{min_coverage * 100:.0f}%)"
    return rows, None


def reason40(reason: Any) -> str:
    return " ".join(str(reason or "").split())[:40] or "(사유 없음)"


def build_records(decisions: Sequence[Dict[str, Any]], bars: Dict[str, Sequence[Dict[str, Any]]],
                  daily: Dict[str, Sequence[Tuple[date, float]]], targets: Sequence[float],
                  stop: float = DEFAULT_STOP, cost: float = DEFAULT_COST, now: Optional[datetime] = None,
                  max_gap_min: float = MAX_ENTRY_GAP_MIN,
                  min_coverage: float = MIN_COVERAGE) -> Dict[str, Any]:
    deduped, dup_removed = dedupe_decisions(decisions)
    records: List[Dict[str, Any]] = []
    excluded: List[Dict[str, Any]] = []
    for d in deduped:
        kind = "SKIP" if d["decision"] == "SKIP" else "매수"
        path, why = select_path(bars.get(d["symbol"], []), d["decided_at"], now, max_gap_min, min_coverage)
        if why:
            excluded.append({"kind": kind, "symbol": d["symbol"], "why": why})
            continue
        day = to_kst(d["decided_at"]).date()
        px = _f(d.get("price"))
        if not px or px <= 0:
            px = path[0]["open"]
        surge, pct5, pct1 = classify_surge(daily.get(d["symbol"], []), day, px)
        records.append({
            "kind": kind, "symbol": d["symbol"], "name": d.get("name"), "date": day.isoformat(),
            "decision": d["decision"], "surge": surge, "pct5": pct5, "pct1": pct1,
            "reason40": reason40(d.get("reason")), "entry": path[0]["open"], "entry_ts": path[0]["ts"],
            "results": {t: simulate_path(path, t, stop, cost) for t in targets},
        })
    return {"records": records, "excluded": excluded, "dup_removed": dup_removed,
            "n_decisions": len(decisions), "n_unique": len(deduped)}


def summarize_group(recs: Sequence[Dict[str, Any]], targets: Sequence[float], stop: float,
                    cost: float) -> Dict[str, Any]:
    n = len(recs)
    out: Dict[str, Any] = {"n": n, "insufficient": n < MIN_N, "by_target": {}}
    for t in targets:
        outs = [r["results"][t] for r in recs]
        cnt = Counter(o["outcome"] for o in outs)
        be = break_even_win_rate(t, stop, cost)
        row = {"target": t, "be": be, "n": n}
        if n:
            tp = cnt["target"] / n * 100
            row.update(tp=tp, sl=cnt["stop"] / n * 100, te=cnt["time"] / n * 100,
                       avg=sum(o["net"] for o in outs) / n, diff=tp - be)
        else:
            row.update(tp=None, sl=None, te=None, avg=None, diff=None)
        out["by_target"][t] = row
    return out


def build_groups(records: Sequence[Dict[str, Any]], targets: Sequence[float], stop: float,
                 cost: float) -> Dict[str, Any]:
    groups: List[Dict[str, Any]] = []
    for kind in KINDS:
        rs = [r for r in records if r["kind"] == kind]
        groups.append({"label": f"{kind} 전체", "kind": kind, **summarize_group(rs, targets, stop, cost)})
        for s in SURGE_LABELS:
            sub = [r for r in rs if r["surge"] == s]
            if sub:
                groups.append({"label": f"{kind} / {s}", "kind": kind, **summarize_group(sub, targets, stop, cost)})
    skip = [r for r in records if r["kind"] == "SKIP"]
    cnt = Counter(r["reason40"] for r in skip)
    reasons = []
    for reason, _n in sorted(cnt.items(), key=lambda kv: (-kv[1], kv[0]))[:TOP_REASONS]:
        sub = [r for r in skip if r["reason40"] == reason]
        reasons.append({"label": reason, **summarize_group(sub, targets, stop, cost)})
    return {"groups": groups, "skip_reasons": reasons}


def exclusion_table(excluded: Sequence[Dict[str, Any]]) -> List[Tuple[str, int, int]]:
    """(사유, 매수 건수, SKIP 건수) 내림차순."""
    c: Dict[str, Counter] = defaultdict(Counter)
    for e in excluded:
        c[e["why"]][e["kind"]] += 1
    rows = [(why, k["매수"], k["SKIP"]) for why, k in c.items()]
    rows.sort(key=lambda r: (-(r[1] + r[2]), r[0]))
    return rows


# ───────────────────────── 출력 ─────────────────────────

def _pct(v: Optional[float], insufficient: bool, signed: bool = False) -> str:
    if insufficient:
        return "표본부족"
    if v is None:
        return "-"
    return f"{v:+.2f}" if signed else f"{v:.1f}"


def _cell(text: Any) -> str:
    """마크다운 표 셀용: 사유 원문의 '|'가 열을 깨지 않게 이스케이프한다."""
    return str(text).replace("|", "\\|")


def _group_rows(g: Dict[str, Any], targets: Sequence[float]) -> List[str]:
    rows = []
    ins = g["insufficient"]
    for t in targets:
        r = g["by_target"][t]
        rows.append(
            f"| {_cell(g['label'])} | {g['n']} | +{t:g}% | {_pct(r['tp'], ins)} | {_pct(r['sl'], ins)} | "
            f"{_pct(r['te'], ins)} | {_pct(r['avg'], ins, True)} | {r['be']:.1f} | {_pct(r['diff'], ins, True)} |")
    return rows


HEADER = ("| 그룹 | 건수 | 목표 | 익절% | 손절% | 시간만료% | 평균 손익%(비용 후) | 손익분기 승률% | 익절-손익분기(pp) |\n"
          "|---|---|---|---|---|---|---|---|---|")


def one_line_summary(groups: Sequence[Dict[str, Any]], targets: Sequence[float]) -> str:
    parts = []
    for kind in KINDS:
        g = next((x for x in groups if x["label"] == f"{kind} 전체"), None)
        if not g or g["n"] == 0:
            parts.append(f"{kind} 분석 대상 없음")
            continue
        if g["insufficient"]:
            parts.append(f"{kind}(n={g['n']}) 표본부족")
            continue
        seg = ", ".join(
            f"+{t:g}% 익절 {g['by_target'][t]['tp']:.1f}%(손익분기 {g['by_target'][t]['be']:.1f}%) "
            f"평균 {g['by_target'][t]['avg']:+.2f}%" for t in targets)
        parts.append(f"{kind}(n={g['n']}): {seg}")
    return "요약: " + " | ".join(parts)


def render_markdown(rep: Dict[str, Any], a: argparse.Namespace) -> str:
    targets = a.targets
    recs = rep["records"]
    L = [f"# 후보 결과 리포트 ({a.since} ~ {a.until}, source='ai', 실제 1분봉)", ""]
    L.append(f"- 규칙: 손절 -{a.stop:g}% / 익절 {'·'.join('+%g%%' % t for t in targets)} / 왕복 비용 {a.cost:g}% 차감 / "
             f"진입=결정 이후 첫 분봉 시가 / 청산 한도 15:20(KST 종가) / 같은 분봉 동시 도달은 손절 먼저")
    L.append(f"- 결정 {rep['n_decisions']}건 -> 종목-일 중복 제거 후 {rep['n_unique']}건(중복 {rep['dup_removed']}건 제외) "
             f"-> 분석 {len(recs)}건, 제외 {len(rep['excluded'])}건")
    L.append(f"- 표본 {MIN_N}건 미만 그룹은 '표본부족'. 급등 = 5거래일 수익률 >= {SURGE_5D_PCT:g}% 또는 당일 등락 >= {SURGE_1D_PCT:g}% "
             f"(stock_daily_ohlcv, 계산 불가는 '미상')")
    L += ["", "## 1. 그룹별 (매수 / SKIP × 급등 여부)", HEADER]
    gr = build_groups(recs, targets, a.stop, a.cost)
    for g in gr["groups"]:
        L += _group_rows(g, targets) if g["n"] else []
    L += ["", f"## 2. SKIP 사유 상위 {TOP_REASONS} (reason 앞 40자)", HEADER]
    if gr["skip_reasons"]:
        for g in gr["skip_reasons"]:
            L += _group_rows(g, targets)
    else:
        L.append("| (SKIP 분석 대상 없음) | 0 | | | | | | | |")
    L += ["", "## 3. 제외 건수와 사유", "| 사유 | 매수 | SKIP |", "|---|---|---|"]
    ex = exclusion_table(rep["excluded"])
    if ex:
        L += [f"| {_cell(w)} | {b} | {s} |" for w, b, s in ex]
    else:
        L.append("| (제외 없음) | 0 | 0 |")
    L += ["", one_line_summary(gr["groups"], targets)]
    return "\n".join(L)


# ───────────────────────── DB 조회 ─────────────────────────

async def fetch_data(dsn: str, since: date, until: date) -> Dict[str, Any]:
    import asyncpg  # 서비스 이미지와 같은 드라이버
    ssl_mode = os.getenv("AUTOTRADER_DB_SSL") or None
    conn = await asyncpg.connect(dsn, timeout=20, **({"ssl": ssl_mode} if ssl_mode else {}))
    try:
        await conn.execute("SET default_transaction_read_only = on")
        await conn.execute("SET statement_timeout = '90s'")
        t0 = datetime.combine(since, datetime.min.time(), KST)
        t1 = datetime.combine(until + timedelta(days=1), datetime.min.time(), KST)
        decisions = [dict(r) for r in await conn.fetch(SQL_DECISIONS, t0, t1, list(EXEC_DECISIONS) + ["SKIP"])]
        symbols = sorted({d["symbol"] for d in decisions})
        bars: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        daily: Dict[str, List[Tuple[date, float]]] = defaultdict(list)
        if symbols:
            for r in await conn.fetch(SQL_MINUTE_BARS, symbols, t0, t1):
                bars[r["symbol"]].append(dict(r))
            for r in await conn.fetch(SQL_DAILY, symbols, since - timedelta(days=30), until + timedelta(days=1)):
                d = r["d"].date() if hasattr(r["d"], "date") else r["d"]
                daily[r["symbol"]].append((d, float(r["close"])))
        return {"decisions": decisions, "bars": bars, "daily": daily}
    finally:
        await conn.close()


def _parse_targets(s: str) -> Tuple[float, ...]:
    try:
        vals = tuple(float(x) for x in s.split(",") if x.strip())
    except ValueError:
        raise argparse.ArgumentTypeError("--targets는 쉼표로 구분한 숫자(예: 3,4,5)여야 합니다")
    if not vals or any(v <= 0 for v in vals):
        raise argparse.ArgumentTypeError("--targets는 0보다 큰 값이어야 합니다")
    return tuple(dict.fromkeys(vals))


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="자비스 후보(매수/SKIP) 1분봉 경로 결과 리포트(읽기 전용)")
    today = datetime.now(KST).date()
    ap.add_argument("--since", type=lambda s: datetime.strptime(s, "%Y-%m-%d").date(), default=DEFAULT_SINCE,
                    help="시작일(KST, 기본 2026-12-28)")
    ap.add_argument("--until", type=lambda s: datetime.strptime(s, "%Y-%m-%d").date(), default=today,
                    help="종료일(KST, 포함, 기본 오늘)")
    ap.add_argument("--targets", type=_parse_targets, default=DEFAULT_TARGETS, help="익절 목표 %% 목록(기본 3,4,5)")
    ap.add_argument("--stop", type=float, default=DEFAULT_STOP, help="손절 %%(기본 2)")
    ap.add_argument("--cost", type=float, default=DEFAULT_COST, help="왕복 비용 %%(기본 0.25)")
    ap.add_argument("--max-entry-gap", type=float, default=MAX_ENTRY_GAP_MIN, dest="max_entry_gap",
                    help=f"진입 분봉이 결정 시각보다 이 분 초과 늦으면 제외(기본 {MAX_ENTRY_GAP_MIN})")
    ap.add_argument("--min-coverage", type=float, default=MIN_COVERAGE, dest="min_coverage",
                    help=f"진입~15:20 분봉 수/기대 분 수가 이 값 미만이면 제외(기본 {MIN_COVERAGE})")
    a = ap.parse_args(argv)
    if a.since > a.until:
        ap.error("--since가 --until보다 늦습니다")
    if not (0 < a.stop < 100):
        ap.error("--stop은 0~100 사이 값(예: 2)이어야 합니다")
    if a.cost < 0 or a.cost >= 100:
        ap.error("--cost는 0 이상 100 미만이어야 합니다")
    if not (0 <= a.min_coverage <= 1):
        ap.error("--min-coverage는 0~1 사이여야 합니다")
    return a


def main(argv: Optional[List[str]] = None) -> int:
    a = parse_args(argv)
    dsn = os.getenv("AUTOTRADER_DB_URL", "")
    if not dsn:
        print("환경변수 AUTOTRADER_DB_URL이 설정되지 않았습니다(값은 출력하지 않습니다).", file=sys.stderr)
        return 2
    try:
        data = asyncio.run(fetch_data(dsn, a.since, a.until))
    except Exception as e:
        print(f"DB 조회 실패: {type(e).__name__}: {_scrub(str(e), dsn)}", file=sys.stderr)
        return 1
    rep = build_records(data["decisions"], data["bars"], data["daily"], a.targets, a.stop, a.cost,
                        now=datetime.now(KST), max_gap_min=a.max_entry_gap, min_coverage=a.min_coverage)
    print(render_markdown(rep, a))
    return 0


if __name__ == "__main__":
    sys.exit(main())
