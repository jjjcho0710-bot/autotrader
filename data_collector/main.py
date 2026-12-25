"""
data-collector — AutoTrader
시세 수집 메인 프로세스
KIS (주식) + 업비트 (코인) → PostgreSQL + Redis
"""
import asyncio
import logging
import signal
import sys
from datetime import datetime, time, timedelta, timezone

from common.config import config
from common.database import db, cache
from common.market_calendar import is_trading_day, is_calendar_stale, CALENDAR_COVERS_THROUGH
from collectors.kis_collector import KISCollector
from collectors.daily_collector import DailyCollector
from collectors.index_collector import IndexCollector

# ── 장 시간 수집 윈도우(KST) ──────────────────────────────
# KIS 모의투자 호출 한도를 dashboard/stock-trader/data-collector가 한 앱키로
# 나눠 쓰므로, 장외 시간에는 분봉 수집을 건너뛴다(COLLECT_ALWAYS=1이면 예외).
# 서버 TZ가 UTC(또는 그 외 임의의 값)여도 동일하게 동작해야 하므로, 서버 로컬
# datetime.now()가 아니라 timezone-aware datetime.now(KST)로 KST를 직접 구한다.
KST = timezone(timedelta(hours=9))
COLLECT_WINDOW_START = time(8, 55)
COLLECT_WINDOW_END = time(15, 35)


# [AT] fix/collector-observability
CYCLE_TIMEOUT_SEC = 180          # 수집 사이클 1회 상한(종목 44개 정상 소요 약 40초) — 초과 시 취소 후 다음 사이클
INSERT_STALL_ALERT_SEC = 600     # 장중 이 시간 동안 insert 0건이면 텔레그램 경보(일 1회)


def _in_collect_window(now_kst: datetime) -> bool:
    """now_kst: KST 기준 timezone-aware datetime. 휴장일이 아닌 평일(월~금)
    COLLECT_WINDOW_START~END(양끝 포함) 사이인지 여부."""
    if now_kst.weekday() >= 5:  # 5=토, 6=일
        return False
    if not is_trading_day(now_kst.date()):
        return False
    return COLLECT_WINDOW_START <= now_kst.time() <= COLLECT_WINDOW_END

# ── 로깅 설정 ──────────────────────────────────────────
import time as _time

class KSTFormatter(logging.Formatter):
    def converter(self, timestamp):
        return _time.gmtime(timestamp + 9 * 3600)

_fmt = KSTFormatter(
    fmt="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logging.basicConfig(level=logging.INFO)
logging.root.handlers[0].setFormatter(_fmt)
logger = logging.getLogger("data-collector")


class DataCollector:
    def __init__(self):
        self.running = False
        self.kis = KISCollector()
        self.daily = DailyCollector()
        self.index = IndexCollector(self.daily)  # [AT] feat/market-index-daily
        self.last_daily_collect = None
        self._last_should_collect = None  # 장중/장외 전환 로그를 1줄만 남기기 위한 이전 상태
        self._calendar_stale_warned_date = None  # 달력 커버 범위 초과 경고, 하루 1회만 로그
        self._last_insert_kst = None        # 마지막으로 분봉 insert가 1건 이상 성공한 시각(KST) 또는 오늘 장중 첫 사이클 시각
        self._stall_baseline_date = None    # _last_insert_kst 기준일(날짜가 바뀌면 새 기준)
        self._stall_alerted_date = None     # 경보를 보낸 날짜(일 1회)

    async def collect_supply_dart(self):
        """수급 + 공시 수동 수집"""
        try:
            symbols = await db.get_watchlist_symbols()
            if not symbols:
                symbols = config.STOCK_SYMBOLS
            logger.info(f"📊 수급/공시 수동 수집 시작: {len(symbols)}종목")

            try:
                from collectors.supply_collector import SupplyCollector
                supply = SupplyCollector()
                await supply.collect(symbols)
                logger.info(f"✅ 수급 수집 완료: {len(symbols)}종목")
            except Exception as e:
                logger.error(f"수급 수집 오류: {e}")

            try:
                from collectors.dart_collector import DARTCollector
                dart = DARTCollector()
                from common.telegram import send_stock
                await dart.collect_and_alert(symbols, telegram_func=send_stock)
                logger.info(f"✅ 공시 수집 완료: {len(symbols)}종목")
            except Exception as e:
                logger.error(f"공시 수집 오류: {e}")

        except Exception as e:
            logger.error(f"수급/공시 수집 전체 오류: {e}")

    async def _check_insert_stall(self, now_kst: datetime, inserted: int):
        """장중 최근 INSERT_STALL_ALERT_SEC 동안 분봉 insert가 0건이면 텔레그램 경보(일 1회).
        기준 시각은 마지막 insert 성공 시각, 없으면 오늘 첫 장중 사이클 시각이다."""
        today = now_kst.date()
        if self._stall_baseline_date != today:
            self._stall_baseline_date = today
            self._last_insert_kst = now_kst
        if inserted > 0:
            self._last_insert_kst = now_kst
            return
        idle = (now_kst - self._last_insert_kst).total_seconds()
        if idle < INSERT_STALL_ALERT_SEC or self._stall_alerted_date == today:
            return
        self._stall_alerted_date = today
        msg = (
            f"🚨 data-collector 분봉 수집 중단 의심 — 장중 {int(idle // 60)}분 동안 stock_ohlcv insert 0건 "
            f"({now_kst.strftime('%Y-%m-%d %H:%M')} KST). 로그의 'KIS 현재가 오류' 줄(rt_cd/msg_cd)을 확인하세요."
        )
        logger.error(msg)
        try:
            from common.telegram import send_stock
            await send_stock(msg)
        except Exception as e:
            logger.warning(f"분봉 중단 경보 전송 실패(무시): {e}")

    async def start(self):
        logger.info("=" * 50)
        logger.info("🚀 AutoTrader data-collector 시작")
        logger.info(f"   수집 주기: {config.COLLECT_INTERVAL_SEC}초")
        logger.info(f"   주식 종목: {len(config.STOCK_SYMBOLS)}개")
        logger.info("=" * 50)

        # DB / Redis 연결
        await db.connect()
        await cache.connect()

        # 수집기 시작
        await self.kis.start()
        await self.daily.start()

        # 봇 상태 Redis에 등록
        try:
            stock_count = len(await db.get_watchlist_symbols()) or len(config.STOCK_SYMBOLS)
        except Exception:
            stock_count = len(config.STOCK_SYMBOLS)

        await cache.set_bot_status("data_collector", {
            "status": "running",
            "started_at": datetime.now().isoformat(),
            "stock_symbols": stock_count,
        })

        self.running = True
        await self._loop()

    async def _loop(self):
        """메인 수집 루프"""
        while self.running:
            start_time = asyncio.get_event_loop().time()
            now = datetime.now()
            now_kst = datetime.now(KST)

            if is_calendar_stale(now_kst.date()) and self._calendar_stale_warned_date != now_kst.date():
                self._calendar_stale_warned_date = now_kst.date()
                logger.warning(
                    f"⚠️ 휴장일 달력 범위 초과 — {now_kst.date()} (달력 커버 범위: ~{CALENDAR_COVERS_THROUGH}). "
                    f"common/market_calendar.py 갱신 필요")

            should_collect = config.COLLECT_ALWAYS or _in_collect_window(now_kst)

            if should_collect != self._last_should_collect:
                if should_collect:
                    logger.info(f"🔛 장중 수집 시작 [{now_kst.strftime('%H:%M:%S')} KST]")
                else:
                    logger.info(f"🔚 장외 — 수집 건너뜀 [{now_kst.strftime('%H:%M:%S')} KST]")
                self._last_should_collect = should_collect

            try:
                if should_collect:
                    logger.info(f"🔄 수집 사이클 시작 [{now_kst.strftime('%H:%M:%S')} KST]")
                    inserted = 0
                    try:
                        # 한 사이클이 멈춰도(네트워크 hang 등) 루프 전체가 묶이지 않도록 상한을 둔다
                        result = await asyncio.wait_for(self.kis.collect_all(), timeout=CYCLE_TIMEOUT_SEC)
                        inserted = result if isinstance(result, int) and not isinstance(result, bool) else 0
                    except asyncio.TimeoutError:
                        logger.error(f"❌ 수집 사이클 타임아웃 ({CYCLE_TIMEOUT_SEC}초 초과) — 취소하고 다음 사이클로")
                    except Exception as e:
                        logger.error(f"❌ 수집 사이클 예외: {e}")
                    # 장중(창 안)에만 중단 감시한다. COLLECT_ALWAYS로 장외에 돌 때는 제외.
                    if _in_collect_window(now_kst):
                        await self._check_insert_stall(now_kst, inserted)

                # 일봉 수집 (하루 1번 서버 시간 16:00 이후) — 장 시간 검사와 무관하게 동작.
                # 서버 TZ가 UTC면 이 조건은 KST 01:00에 동작한다(이번 수정 범위 밖, 변경 없음).
                if (now.hour >= 16 and
                    (self.last_daily_collect is None or
                     self.last_daily_collect.date() < now.date())):
                    logger.info("📅 일봉 + 지표 수집 시작")
                    await self.daily.collect_all()
                    self.last_daily_collect = now
                    logger.info("✅ 일봉 + 지표 수집 완료")

                    # KOSPI/KOSDAQ 일별 지수 저장([AT] feat/market-index-daily) — 일봉과 같은 기준으로
                    # 서버 로컬 now.date()(= 수집 대상 봉의 날짜 D)가 거래일일 때만 D일 종가를 D일로 기록한다
                    # (일봉 게이트의 거래일 검사 유무와 무관하게 자체 검사). 운영 서버는 UTC라 금요일 16:00 UTC
                    # (토 01:00 KST) 실행이 금요일 종가를 받는다. 실패해도 이후 수집을 막지 않는다.
                    if is_trading_day(now.date()):
                        try:
                            await self.index.collect_daily(now.date())
                        except Exception as e:
                            logger.warning(f"지수 일별 수집 오류(무시, 일봉 수집은 계속): {e}")

                    # 수급 데이터 수집 (일봉 수집 후)
                    try:
                        from collectors.supply_collector import SupplyCollector
                        supply = SupplyCollector()
                        symbols = await db.get_watchlist_symbols()
                        if not symbols:
                            symbols = config.STOCK_SYMBOLS
                        await supply.collect(symbols)
                    except Exception as e:
                        logger.error(f"수급 수집 오류: {e}")

                    # DART 공시 수집 (일봉 수집 후)
                    try:
                        from collectors.dart_collector import DARTCollector
                        dart = DARTCollector()
                        symbols = await db.get_watchlist_symbols()
                        if not symbols:
                            symbols = config.STOCK_SYMBOLS
                        from common.telegram import send_stock
                        await dart.collect_and_alert(symbols, telegram_func=send_stock)
                    except Exception as e:
                        logger.error(f"DART 공시 수집 오류: {e}")

                    # 뉴스 감성 분석 (일봉 수집 후)
                    try:
                        from collectors.news_collector import NewsCollector
                        news = NewsCollector()
                        symbols = await db.get_watchlist_symbols()
                        if not symbols:
                            symbols = config.STOCK_SYMBOLS
                        await news.collect_and_save(symbols)
                    except Exception as e:
                        logger.error(f"뉴스 감성 분석 오류: {e}")

                # 상태 업데이트
                await cache.set_bot_status("data_collector", {
                    "status": "running",
                    "last_collect": datetime.now().isoformat(),
                    "stock_symbols": len(config.STOCK_SYMBOLS),
                })

            except Exception as e:
                logger.error(f"❌ 수집 오류: {e}")
                await cache.set_bot_status("data_collector", {
                    "status": "error",
                    "error": str(e),
                    "ts": datetime.now().isoformat(),
                })

            # 다음 수집까지 대기
            elapsed = asyncio.get_event_loop().time() - start_time
            wait = max(0, config.COLLECT_INTERVAL_SEC - elapsed)
            logger.info(f"⏳ 다음 수집까지 {wait:.1f}초 대기")
            await asyncio.sleep(wait)

    async def stop(self):
        logger.info("🛑 data-collector 종료 중...")
        self.running = False
        await self.kis.stop()
        await self.daily.stop()
        await db.disconnect()
        await cache.disconnect()
        logger.info("✅ 종료 완료")


# ── FastAPI 서버 (수동 수집 트리거용) ────────────────────
import fastapi
import uvicorn

_collector_instance: DataCollector = None
api = fastapi.FastAPI()

@api.post("/api/collect/supply")
async def trigger_supply():
    """수급 + 공시 수동 수집 트리거"""
    if _collector_instance:
        asyncio.create_task(_collector_instance.collect_supply_dart())
        return {"success": True, "message": "수급/공시 수집 시작"}
    return {"success": False, "error": "collector 미초기화"}

@api.post("/api/collect/ohlcv")
async def trigger_ohlcv(request: fastapi.Request):
    """OHLCV 수집 트리거"""
    return {"success": True, "message": "OHLCV는 자동 수집 중"}

@api.get("/api/health")
async def health():
    return {"status": "ok"}


# ── 진입점 ──────────────────────────────────────────────
async def main():
    global _collector_instance
    collector = DataCollector()
    _collector_instance = collector

    # 시그널 처리
    loop = asyncio.get_event_loop()

    def shutdown():
        logger.info("SIGTERM 수신 — 종료 시작")
        loop.create_task(collector.stop())

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, shutdown)

    # FastAPI 서버 + 수집기 동시 실행
    server = uvicorn.Server(uvicorn.Config(api, host="0.0.0.0", port=8000, log_level="warning"))
    await asyncio.gather(
        collector.start(),
        server.serve(),
    )


if __name__ == "__main__":
    asyncio.run(main())
