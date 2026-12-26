#!/usr/bin/env python3
"""
보유 종목 자비스 "보유/매도 의견" shadow 사후 비교 리포트 (읽기 전용) — [AT] feat/exit-shadow-judgment

stark_decisions(source='exit_shadow') 행마다 판단 시점 가격(features_json.exit_shadow.cur_price, 없으면 price) 대비
이후 거래일 종가(+1일, +3일; stock_daily_ohlcv)와 이후 실제 매도 여부(trade_history SELL)를 붙여
의견별(HOLD/SELL_HALF/SELL_ALL) 건수·이후 평균 변동률·하락/상승 비율을 표로 출력한다.

* 읽기 전용: SELECT만 실행(세션도 default_transaction_read_only=on). 접속은 AUTOTRADER_DB_URL만 쓰고 출력·오류에서 제거한다.
* 가격 기준은 일봉(stock_daily_ohlcv.close)뿐이다. 분봉(stock_ohlcv)은 쓰지 않는다.
* 해석: SELL 의견 뒤 가격이 내려갔으면 의견이 맞은 것, HOLD 의견 뒤 올랐으면 맞은 것. 표본이 적으면(n<10) '표본부족'.

사용 예(저장소 루트, 드라이버 asyncpg 필요):
  export AUTOTRADER_DB_URL=...
  python scripts/exit_shadow_report.py                       # 최근 14일, 마크다운
  python scripts/exit_shadow_report.py --start 2026-12-28 --end 2027-01-11 --json
"""
import argparse
import asyncio
import json
import os
import sys
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from common.market_calendar import is_trading_day  # noqa: E402

KST = timezone(timedelta(hours=9))
HORIZONS = (1, 3)
OPINION_BY_DECISION = {"EXIT_SHADOW_HOLD": "HOLD", "EXIT_SHADOW_HALF": "SELL_HALF", "EXIT_SHADOW_ALL": "SELL_ALL"}
FAIL_DECISION = "EXIT_SHADOW_FAIL"
OPINION_ORDER = ["HOLD", "SELL_HALF", "SELL_ALL"]
MIN_N = 10   # 이 미만이면 '표본부족'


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


def shift_trading_day(d: date, k: int) -> date:
    cur, n = d, k
    while n:
        cur += timedelta(days=1)
        if is_trading_day(cur):
            n -= 1
    return cur


def ret_pct(close: Optional[float], entry: Optional[float]) -> Optional[float]:
    if close is None or entry is None or entry <= 0:
        return None
    return (close / entry - 1.0) * 100.0


def _avg(vals: List[float]) -> Optional[float]:
    return sum(vals) / len(vals) if vals else None


def build_records(decisions: List[Dict[str, Any]], bars_by_symbol: Dict[str, Dict[date, float]],
                  sells: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """shadow 행 → 레코드. 의견(HOLD/SELL_*), 실패, 이후 수익률, 이후 실제 매도 여부를 붙인다."""
    sells_by_symbol: Dict[str, List[datetime]] = defaultdict(list)
    for s in sells:
        if s.get("ts") is not None:
            sells_by_symbol[s["symbol"]].append(s["ts"])
    out = []
    for d in decisions:
        at = d["decided_at"]
        if at.tzinfo is None:
            at = at.replace(tzinfo=timezone.utc)
        day = at.astimezone(KST).date()
        feat = parse_features(d.get("features_json")).get("exit_shadow") or {}
        label = d.get("decision")
        failed = label == FAIL_DECISION or bool(feat.get("failed"))
        opinion = None if failed else OPINION_BY_DECISION.get(label)
        entry = _f(feat.get("cur_price")) or _f(d.get("price"))
        bars = bars_by_symbol.get(d["symbol"], {})
        rec = {"id": d.get("id"), "symbol": d["symbol"], "day": day, "decided_at": at, "opinion": opinion,
               "failed": failed, "confidence": feat.get("confidence"), "band": feat.get("band"),
               "pnl_rate": _f(feat.get("pnl_rate")), "entry": entry}
        for k in HORIZONS:
            rec[f"r{k}"] = ret_pct(bars.get(shift_trading_day(day, k)), entry)
        end3 = shift_trading_day(day, 3)
        end_dt = datetime.combine(end3 + timedelta(days=1), datetime.min.time(), KST)
        after = [t for t in sells_by_symbol.get(d["symbol"], []) if at < t < end_dt]
        same_end = datetime.combine(day + timedelta(days=1), datetime.min.time(), KST)
        rec["sold_same_day"] = any(t < same_end for t in after)
        rec["sold_3d"] = bool(after)
        out.append(rec)
    return out


def summarize(recs: List[Dict[str, Any]]) -> Dict[str, Any]:
    rows = []
    for op in OPINION_ORDER:
        rs = [r for r in recs if r["opinion"] == op]
        row = {"opinion": op, "n": len(rs), "symbol_days": len({(r["symbol"], r["day"]) for r in rs}),
               "sold_same_day": sum(1 for r in rs if r["sold_same_day"]),
               "sold_3d": sum(1 for r in rs if r["sold_3d"])}
        for k in HORIZONS:
            vals = [r[f"r{k}"] for r in rs if r[f"r{k}"] is not None]
            row[f"n{k}"] = len(vals)
            row[f"avg{k}"] = _avg(vals)
            row[f"down{k}"] = (sum(1 for v in vals if v < 0) / len(vals) * 100) if vals else None
            row[f"up{k}"] = (sum(1 for v in vals if v > 0) / len(vals) * 100) if vals else None
        row["small"] = len(rs) < MIN_N
        rows.append(row)
    return {"rows": rows, "failed": sum(1 for r in recs if r["failed"]),
            "total": len(recs), "parsed": sum(1 for r in recs if r["opinion"])}


def _p(v: Optional[float], d: int = 2, sign: bool = True) -> str:
    if v is None:
        return "-"
    return f"{v:+.{d}f}%" if sign else f"{v:.{d}f}%"


def _md(headers: List[str], rows: List[List[str]]) -> str:
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join(["---"] * len(headers)) + "|"]
    out += ["| " + " | ".join(r) + " |" for r in rows]
    return "\n".join(out)


def render_markdown(rep: Dict[str, Any], start: date, end: date) -> str:
    s = rep["summary"]
    lines = [f"# 보유/매도 의견 shadow 리포트 ({start} ~ {end})", "",
             f"- 전체 {s['total']}건 (의견 {s['parsed']}건, 실패 {s['failed']}건). 실제 매매에는 쓰이지 않은 관찰 기록이다.",
             "- 가격 기준: 판단 시점 현재가 대비 이후 거래일 종가(일봉). 분봉 미사용.",
             "- 해석: SELL 의견 뒤 '하락' 비율이 높고 HOLD 뒤 '상승' 비율이 높으면 의견이 유효했다는 뜻.", ""]
    if s["parsed"] == 0:
        lines.append("**의견 기록이 없다** (기간·배포 시점·EXIT_SHADOW_ENABLED 확인).")
        return "\n".join(lines)
    hdr = ["의견", "건수", "종목-일", "+1일 평균(n)", "+1일 하락%", "+1일 상승%", "+3일 평균(n)", "+3일 하락%", "+3일 상승%",
           "당일 매도", "3일내 매도", "비고"]
    rows = []
    for r in s["rows"]:
        rows.append([r["opinion"], str(r["n"]), str(r["symbol_days"]),
                     f"{_p(r['avg1'])}({r['n1']})", _p(r["down1"], 0, False), _p(r["up1"], 0, False),
                     f"{_p(r['avg3'])}({r['n3']})", _p(r["down3"], 0, False), _p(r["up3"], 0, False),
                     str(r["sold_same_day"]), str(r["sold_3d"]), "표본부족(n<%d)" % MIN_N if r["small"] else ""])
    lines.append(_md(hdr, rows))
    lines += ["", "※ 같은 종목이 30분마다 반복 판단되므로 건수는 독립 표본이 아니다(종목-일 열 참고).",
              "※ '매도'는 의견 이후 같은 종목의 실제 SELL(규칙 매도 포함) 존재 여부이며 의견의 결과가 아니다."]
    return "\n".join(lines)


def to_json(rep: Dict[str, Any]) -> str:
    def _d(o):
        if isinstance(o, (datetime, date)):
            return o.isoformat()
        raise TypeError(type(o))
    return json.dumps(rep, ensure_ascii=False, default=_d, indent=2)


SQL_SHADOW = """
    SELECT id, symbol, decision, price, decided_at, features_json, reason
    FROM stark_decisions
    WHERE source = 'exit_shadow' AND decided_at >= $1 AND decided_at < $2
    ORDER BY decided_at
"""
SQL_BARS = """
    SELECT symbol, ts AS d, close FROM stock_daily_ohlcv
    WHERE symbol = ANY($1::text[]) AND ts >= $2 AND close IS NOT NULL
"""
SQL_SELLS = """
    SELECT symbol, ts FROM trade_history
    WHERE bot = 'stock_trader' AND asset_type = 'stock' AND side = 'SELL' AND ts >= $1
"""
ALL_SQL = [SQL_SHADOW, SQL_BARS, SQL_SELLS]


def _scrub(msg: str, dsn: str) -> str:
    return msg.replace(dsn, "<db-url>") if dsn else msg


async def fetch_data(dsn: str, start: date, end: date) -> Dict[str, Any]:
    import asyncpg
    ssl_mode = os.getenv("AUTOTRADER_DB_SSL") or None
    conn = await asyncpg.connect(dsn, timeout=20, **({"ssl": ssl_mode} if ssl_mode else {}))
    try:
        await conn.execute("SET default_transaction_read_only = on")
        await conn.execute("SET statement_timeout = '60s'")
        t0 = datetime.combine(start, datetime.min.time(), KST)
        t1 = datetime.combine(end + timedelta(days=1), datetime.min.time(), KST)
        decisions = [dict(r) for r in await conn.fetch(SQL_SHADOW, t0, t1)]
        symbols = sorted({d["symbol"] for d in decisions})
        bars: Dict[str, Dict[date, float]] = defaultdict(dict)
        for r in await conn.fetch(SQL_BARS, symbols, start - timedelta(days=5)):
            d = r["d"].date() if hasattr(r["d"], "date") else r["d"]
            bars[r["symbol"]][d] = float(r["close"])
        sells = [dict(r) for r in await conn.fetch(SQL_SELLS, t0)]
        return {"decisions": decisions, "bars": bars, "sells": sells}
    finally:
        await conn.close()


def build_report(decisions, bars, sells) -> Dict[str, Any]:
    recs = build_records(decisions, bars, sells)
    return {"summary": summarize(recs), "records": recs}


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="보유/매도 의견 shadow 사후 비교 리포트(읽기 전용)")
    today = datetime.now(KST).date()
    ap.add_argument("--start", type=lambda s: datetime.strptime(s, "%Y-%m-%d").date(), default=today - timedelta(days=14))
    ap.add_argument("--end", type=lambda s: datetime.strptime(s, "%Y-%m-%d").date(), default=today)
    ap.add_argument("--json", action="store_true", help="마크다운 대신 JSON(레코드 포함)")
    a = ap.parse_args(argv)
    if a.start > a.end:
        ap.error("--start가 --end보다 늦습니다")
    return a


def main(argv: Optional[List[str]] = None) -> int:
    a = parse_args(argv)
    dsn = os.getenv("AUTOTRADER_DB_URL", "")
    if not dsn:
        print("환경변수 AUTOTRADER_DB_URL이 설정되지 않았습니다(값은 출력하지 않습니다).", file=sys.stderr)
        return 2
    try:
        data = asyncio.run(fetch_data(dsn, a.start, a.end))
    except Exception as e:
        print(f"DB 조회 실패: {type(e).__name__}: {_scrub(str(e), dsn)}", file=sys.stderr)
        return 1
    rep = build_report(data["decisions"], data["bars"], data["sells"])
    print(to_json(rep) if a.json else render_markdown(rep, a.start, a.end))
    return 0


if __name__ == "__main__":
    sys.exit(main())
