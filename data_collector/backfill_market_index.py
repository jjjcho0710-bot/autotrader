"""
KOSPI/KOSDAQ 지수 일별 백필 — 수동 실행 전용(자동 실행 금지), 멱등(UPSERT).

사용법 (data-collector 컨테이너/로컬에서 DB 접속 환경변수가 설정된 상태):
  cd /app/data_collector && python backfill_market_index.py                 # 2026-11-01 ~ 어제
  python backfill_market_index.py --start 2026-11-01 --end 2026-12-24
  python backfill_market_index.py --dry-run                                  # 조회만, DB 쓰기 없음
같은 구간을 여러 번 실행해도 (date, index_code) 기준 UPSERT라 행이 늘지 않는다.
소스는 pykrx(KRX)다. KRX가 막히면 해당 지수는 error로 표시되고 다른 지수는 계속 진행한다.
"""
import argparse
import asyncio
import logging
import sys
from datetime import date, datetime, timedelta, timezone

sys.path.insert(0, "/app")

from common.database import db  # noqa: E402
from collectors.index_collector import backfill_market_index  # noqa: E402

KST = timezone(timedelta(hours=9))
DEFAULT_START = date(2026, 11, 1)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s — %(message)s")


def _parse(s: str) -> date:
    return datetime.strptime(s, "%Y-%m-%d").date()


async def _run(start: date, end: date, dry_run: bool):
    await db.connect()
    try:
        return await backfill_market_index(start, end, dry_run=dry_run)
    finally:
        await db.disconnect()


def main():
    ap = argparse.ArgumentParser(description="market_index_daily 백필(수동, 멱등)")
    ap.add_argument("--start", type=_parse, default=DEFAULT_START)
    ap.add_argument("--end", type=_parse, default=datetime.now(KST).date() - timedelta(days=1))
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    if a.start > a.end:
        ap.error("--start가 --end보다 늦습니다")
    print(asyncio.run(_run(a.start, a.end, a.dry_run)))


if __name__ == "__main__":
    main()
