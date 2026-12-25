"""
KOSPI/KOSDAQ 지수 일별 수집기 — [AT] feat/market-index-daily

손절이 시장 때문인지 종목 때문인지 분리하려면 일별 지수가 필요하다. 저장 대상은 V015가 만든
기존 market_index_daily(date, index_code, close, change_rate, UNIQUE(date,index_code))이며
스키마는 바꾸지 않는다. dashboard의 _collect_market_index_daily(15:41~16:30)와 같은 UNIQUE 키로
UPSERT하므로 둘이 같은 날 돌아도 충돌하지 않는다(마지막 기록이 남는다).

- 일일 수집: KIS 업종지수 현재가(FHPUP02100000, 기존 KISTrader.get_index_price와 같은 호출).
  거래일 16시 이후에는 현재지수 = 당일 종가다. 새 유료 API 없음.
- 백필: pykrx(data_collector/requirements.txt에 이미 있음) get_index_ohlcv. 수동 호출 전용, 멱등.
- 어떤 실패도 예외로 전파하지 않는다(호출부의 일봉 수집을 막지 않는다) — 결과 dict에 사유만 담는다.
"""
import asyncio
import logging
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional

import aiohttp

from common.config import config
from common.database import db

logger = logging.getLogger(__name__)

KST = timezone(timedelta(hours=9))

# market_index_daily.index_code 값(기존 dashboard와 동일). KIS FID_INPUT_ISCD도 같은 값.
INDEX_CODES = {"KOSPI": "0001", "KOSDAQ": "1001"}
# pykrx 지수 티커(KIS 코드와 다르다): KOSPI=1001, KOSDAQ=2001
_PYKRX_TICKERS = {"0001": "1001", "1001": "2001"}

UPSERT_SQL = """
    INSERT INTO market_index_daily (date, index_code, close, change_rate)
    VALUES ($1, $2, $3, $4)
    ON CONFLICT (date, index_code) DO UPDATE
    SET close = EXCLUDED.close, change_rate = EXCLUDED.change_rate
"""


async def upsert_index_row(trade_date: date, index_code: str, close: float, change_rate: Optional[float]) -> None:
    """market_index_daily 1행 UPSERT(멱등). 예외는 호출부가 처리한다."""
    async with db.pool.acquire() as conn:
        await conn.execute(UPSERT_SQL, trade_date, index_code, close, change_rate)


class IndexCollector:
    """KIS 업종지수 일별 수집. DailyCollector의 세션·토큰·헤더를 재사용한다."""

    def __init__(self, daily):
        self.daily = daily

    async def _fetch_index_price(self, index_code: str) -> Dict[str, Any]:
        """반환 {"ok": True, "close", "change_rate"} 또는 {"ok": False, "reason": ...}. 예외 없음."""
        try:
            if not self.daily.access_token:
                await self.daily._get_token()
            if not self.daily.access_token:
                return {"ok": False, "reason": "KIS 토큰 없음"}
            url = f"{self.daily.BASE_URL}/uapi/domestic-stock/v1/quotations/inquire-index-price"
            params = {"FID_COND_MRKT_DIV_CODE": "U", "FID_INPUT_ISCD": index_code}
            data: Dict[str, Any] = {}
            for attempt in range(2):
                async with self.daily.session.get(
                    url, headers=self.daily._headers("FHPUP02100000"), params=params,
                    timeout=aiohttp.ClientTimeout(total=10),
                ) as resp:
                    data = await resp.json()
                if data.get("msg_cd") == "EGW00201" and attempt == 0:  # KIS 초당 호출 제한
                    await asyncio.sleep(1.5)
                    continue
                break
            if data.get("rt_cd") != "0":
                return {"ok": False, "reason": f"rt_cd={data.get('rt_cd')} msg_cd={data.get('msg_cd')} "
                                               f"msg1={data.get('msg1')}"}
            out = data.get("output") or {}
            close = float(out.get("bstp_nmix_prpr", 0) or 0)
            change = float(out.get("bstp_nmix_prdy_ctrt", 0) or 0)
            if close <= 0:
                return {"ok": False, "reason": "현재지수 0 이하"}
            return {"ok": True, "close": close, "change_rate": change}
        except Exception as e:
            return {"ok": False, "reason": f"{type(e).__name__}: {e}"}

    async def collect_daily(self, trade_date: Optional[date] = None) -> Dict[str, Dict[str, Any]]:
        """KOSPI·KOSDAQ 당일 종가·등락률을 upsert한다. 지수별로 독립 실패하며 예외를 던지지 않는다.
        거래일 판정은 호출부(data_collector 일봉 게이트) 책임이다."""
        trade_date = trade_date or datetime.now(KST).date()
        results: Dict[str, Dict[str, Any]] = {}
        for name, code in INDEX_CODES.items():
            try:
                r = await self._fetch_index_price(code)
                if r["ok"]:
                    await upsert_index_row(trade_date, code, r["close"], r["change_rate"])
                    logger.info(f"✅ 지수 저장: {name} {trade_date} 종가 {r['close']:,.2f} ({r['change_rate']:+.2f}%)")
                else:
                    logger.warning(f"⚠️ 지수 수집 실패(무시) [{name}]: {r['reason']}")
                results[name] = r
            except Exception as e:  # DB 오류 등
                logger.warning(f"⚠️ 지수 저장 실패(무시) [{name}]: {type(e).__name__}: {e}")
                results[name] = {"ok": False, "reason": f"{type(e).__name__}: {e}"}
            await asyncio.sleep(0.3)
        return results


# ── 백필(수동 호출 전용) ───────────────────────────────────

def fetch_index_history_pykrx(index_code: str, start: date, end: date) -> List[Dict[str, Any]]:
    """pykrx로 [start, end] 지수 일봉을 조회해 [{"date","close","change_rate"}](오래된 순)로 돌려준다.
    pykrx에 등락률 컬럼이 없으면 직전 거래일 종가로 계산한다(구간 첫날은 시작 전 한 달을 함께 조회해 보정).
    동기 함수 — 호출부가 run_in_executor로 부른다."""
    from pykrx import stock

    ticker = _PYKRX_TICKERS[index_code]
    warm = start - timedelta(days=10)  # 첫날 등락률 계산용 직전 거래일 확보
    df = stock.get_index_ohlcv(warm.strftime("%Y%m%d"), end.strftime("%Y%m%d"), ticker)
    rows: List[Dict[str, Any]] = []
    if df is None or len(df) == 0:
        return rows
    prev_close = None
    has_rate = "등락률" in getattr(df, "columns", [])
    for idx, r in df.iterrows():
        d = idx.date() if hasattr(idx, "date") else idx
        close = float(r["종가"])
        if has_rate:
            rate = float(r["등락률"])
        else:
            rate = round((close / prev_close - 1) * 100, 2) if prev_close else None
        prev_close = close
        if d >= start:
            rows.append({"date": d, "close": close, "change_rate": rate})
    return rows


async def backfill_market_index(
    start: date, end: date,
    fetch_fn: Optional[Callable[[str, date, date], List[Dict[str, Any]]]] = None,
    dry_run: bool = False,
) -> Dict[str, Any]:
    """[start, end] 구간 지수 일별 데이터를 market_index_daily에 채운다. 멱등(UPSERT).
    자동 실행하지 않는다 — data_collector/backfill_market_index.py로 수동 호출한다.
    fetch_fn(index_code, start, end) -> 행 목록(기본: pykrx). 반환: {"KOSPI": {"fetched","written"|"error"}, ...}"""
    fetch_fn = fetch_fn or fetch_index_history_pykrx
    loop = asyncio.get_event_loop()
    summary: Dict[str, Any] = {}
    for name, code in INDEX_CODES.items():
        try:
            rows = await loop.run_in_executor(None, fetch_fn, code, start, end)
        except Exception as e:
            logger.error(f"지수 백필 조회 실패 [{name}]: {type(e).__name__}: {e}")
            summary[name] = {"fetched": 0, "written": 0, "error": f"{type(e).__name__}: {e}"}
            continue
        written = 0
        if not dry_run:
            for r in rows:
                if r["date"] > end or r["date"] < start or not r.get("close"):
                    continue
                await upsert_index_row(r["date"], code, r["close"], r.get("change_rate"))
                written += 1
        logger.info(f"📥 지수 백필 {name}: 조회 {len(rows)}행, 기록 {written}행{' (dry-run)' if dry_run else ''}")
        summary[name] = {"fetched": len(rows), "written": written}
    return summary
