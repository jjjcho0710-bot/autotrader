"""
AutoTrader Dashboard — FastAPI 서버
실시간 DB/Redis 데이터를 API로 제공
"""
import asyncio
import json
import logging
import os
import sys
from datetime import date, datetime, timedelta, timezone
from datetime import time as dtime
from typing import Optional, Dict, Any

KST = timezone(timedelta(hours=9))

import fastapi
from fastapi import FastAPI, HTTPException, Request
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
import asyncpg
import redis.asyncio as aioredis

from common.config import config, compute_total_pnl
from common import strategy_audit
from common import protective_rules
from common.late_fill_tracker import LATE_FILL_JOURNAL_DECISION, late_fill_tracker_loop
from common.uncertain_order_tracker import uncertain_order_tracker_loop
from common.migrations import run_migrations
from common.market_calendar import is_trading_day, is_calendar_stale, CALENDAR_COVERS_THROUGH
from market.universe import Universe
from market.sync_batch import sync_stock_universe
from chat.memory import (
    save_chat_history as _mem_save_chat_history,
    get_chat_history as _mem_get_chat_history,
    summarize_old_chats as _mem_summarize_old_chats,
    get_reliable_baseline as _mem_get_reliable_baseline,
    is_summary_before_baseline as _mem_is_summary_before_baseline,
)
from chat.llm import ask_openwebui as _llm_ask_openwebui
from chat import stock_snapshot as _snap
from learning.collector import (
    extract_youtube_id as _collector_extract_youtube_id,
    fetch_learning_text as _collector_fetch_learning_text,
    gemini_watch_youtube as _collector_gemini_watch_youtube,
    learn_from_url as _collector_learn_from_url,
)
from learning.curator import (
    get_jarvis_knowledge as _curator_get_jarvis_knowledge,
    get_position_management_principles as _curator_get_position_management_principles,
    jarvis_knowledge_curate as _curator_jarvis_knowledge_curate,
)
from learning.repository import (
    get_active_rules,
    get_learning_sources,
    get_learning_source_detail,
    get_rules_by_source,
)
from router import intent_router
from router.handlers import directive_handler, order_handler, setting_handler, watchlist_handler
from stark import context_collector, decision_engine, decision_snapshot, execution_guard
from stark.decision_logger import get_recent_decisions, get_decisions_by_symbol

# 관찰 전용 판단 기록(실행·집계와 무관) — stark 판단 목록에서 기본 제외([AT] feat/exit-shadow-judgment)
OBSERVE_ONLY_SOURCES = ("exit_judge", "exit_shadow")
from bot import telegram_bot
from dashboard import kis_history_reconcile as _kis_recon
from dashboard import health_report as _health_report
from common import data_health as _data_health

import time as _time

class KSTFormatter(logging.Formatter):
    def converter(self, timestamp):
        return _time.gmtime(timestamp + 9 * 3600)

_fmt = KSTFormatter(
    fmt="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logging.basicConfig(level=logging.INFO)

# pykrx 내부의 깨진 logging.info(args, kwargs) 호출이 KRX 차단 시
# 'Logging error' 트레이스백을 대량 발생 → pykrx 발 레코드 차단
class _PykrxNoiseFilter(logging.Filter):
    def filter(self, record):
        try:
            if "pykrx" in (record.pathname or ""):
                return False
            if record.name == "root" and "Expecting value" in str(record.msg):
                return False
        except Exception:
            pass
        return True

for _h in logging.root.handlers:
    _h.addFilter(_PykrxNoiseFilter())
logging.raiseExceptions = False  # 포맷 오류 트레이스백 출력 억제
logging.root.handlers[0].setFormatter(_fmt)
logger = logging.getLogger("dashboard")

app = FastAPI(title="AutoTrader Dashboard")

# SSE 이벤트 큐 (실시간 알림)
import queue
sse_clients: list = []

async def push_event(event_type: str, data: dict):
    """SSE 클라이언트에게 이벤트 푸시"""
    import json
    msg = f"event: {event_type}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"
    for q in sse_clients[:]:
        try:
            await q.put(msg)
        except:
            sse_clients.remove(q)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# DB / Redis 연결
db_pool: Optional[asyncpg.Pool] = None
redis_client: Optional[aioredis.Redis] = None

# 전종목 코드/이름 조회기 (market/universe.py) — startup()에서 db_pool 생성 후 초기화
universe: Universe = Universe(None)



# ── KIS 토큰 캐시 ──────────────────────────────────────
import aiohttp as _aiohttp
_kis_token_cache: dict = {"token": "", "expires": 0}
_kis_token_lock: Optional[asyncio.Lock] = None
# 신규 발급이 빈 토큰/예외로 끝났을 때의 실제 사유(비밀값 아님, KIS error_description 등) —
# 토큰이 빈 문자열이라는 사실만으로는 호출부가 원인을 알 수 없어 추가([AT]
# fix/market-index-shared-token, PM 승인).
_kis_token_last_error: str = ""

async def get_kis_token(force_new: bool = False) -> str:
    """KIS 액세스 토큰 — Redis 캐시 우선 (force_new=True면 강제 재발급).
    모든 KIS 호출 경로가 이 함수를 통해서만 토큰을 받아야 한다 — 발급은 락으로
    직렬화해 동시에 여러 호출이 들어와도 실제 발급은 한 번만 일어난다."""
    global _kis_token_lock, _kis_token_last_error
    import time
    now = time.time()

    redis_key = "kis:paper_token" if config.KIS_IS_PAPER else "kis:access_token"

    # 1. 메모리 캐시 확인 (락 없이 빠른 경로)
    if not force_new and _kis_token_cache["token"] and now < _kis_token_cache["expires"]:
        return _kis_token_cache["token"]

    if _kis_token_lock is None:
        _kis_token_lock = asyncio.Lock()

    async with _kis_token_lock:
        now = time.time()
        if force_new:
            _kis_token_cache["token"] = None
            _kis_token_cache["expires"] = 0
            try:
                if redis_client:
                    await redis_client.delete(redis_key)
            except Exception:
                pass
        elif _kis_token_cache["token"] and now < _kis_token_cache["expires"]:
            # 락을 기다리는 동안 다른 호출이 이미 발급을 끝냈으면 그 결과를 재사용
            return _kis_token_cache["token"]

        # 2. Redis 캐시 확인 (모의투자/실전 구분)
        try:
            if redis_client and not force_new:
                cached = await redis_client.get(redis_key)
                if cached:
                    token = cached if isinstance(cached, str) else cached.decode('utf-8')
                    # 메모리 만료는 Redis 저장 당시(발급 시각)가 아니라 지금 남은 TTL
                    # 기준으로 맞춘다 — 23시간으로 고정하면 실제로는 곧 만료될 토큰을
                    # 한참 더 유효한 것처럼 캐싱해 "기간이 만료된 token" 에러가 계속
                    # 재발급 없이 재사용되는 사고로 이어진다. TTL 조회 실패/만료정보
                    # 없음(-1, -2)이면 보수적으로 짧게(10분)만 신뢰한다.
                    try:
                        ttl = await redis_client.ttl(redis_key)
                    except Exception:
                        ttl = -1
                    _kis_token_cache["token"] = token
                    _kis_token_cache["expires"] = now + ttl if ttl and ttl > 0 else now + 600
                    return token
        except Exception:
            pass

        # 3. 새 토큰 발급
        try:
            import ssl as _ssl_mod
            _ssl_ctx = _ssl_mod.create_default_context()
            _ssl_ctx.check_hostname = False
            _ssl_ctx.verify_mode = _ssl_mod.CERT_NONE
            base = config.kis_base_url
            async with _aiohttp.ClientSession(connector=_aiohttp.TCPConnector(ssl=_ssl_ctx)) as session:
                res = await session.post(f"{base}/oauth2/tokenP", json={
                    "grant_type": "client_credentials",
                    "appkey": config.kis_app_key,
                    "appsecret": config.kis_app_secret,
                }, timeout=_aiohttp.ClientTimeout(total=10))
                data = await res.json()
                token = data.get("access_token", "")
                if token:
                    _kis_token_last_error = ""
                    _kis_token_cache["token"] = token
                    _kis_token_cache["expires"] = now + 82800  # 23시간
                    # Redis에 저장
                    try:
                        if redis_client:
                            save_key = "kis:paper_token" if config.KIS_IS_PAPER else "kis:access_token"
                            await redis_client.setex(save_key, 82800, token)
                    except Exception:
                        pass
                else:
                    _kis_token_last_error = (
                        data.get("error_description") or data.get("error_code")
                        or data.get("msg1") or "발급 실패(원인 미상)"
                    )
                return token
        except Exception as e:
            logger.error(f"KIS 토큰 발급 실패: {e}")
            _kis_token_last_error = f"{type(e).__name__}: {e}"
            return _kis_token_cache.get("token", "")

def _code_to_name_sync(code: str) -> str:
    """메모리 캐시만으로 즉시 조회 (동기, DB 접근 없음) — 실패 시 code 그대로 반환.
    급하지 않은 표시용(로그, 텔레그램 메시지 등)에 사용. 확실한 이름이 필요하면 _code_to_name 사용."""
    return universe.code_cache.get(code) or code


async def _code_to_name(code: str) -> str:
    """종목코드→이름, 메모리 캐시 실패 시 stocks·watchlist DB까지 확인하는 완전한 조회.
    종목마스터 캐시가 불완전해도(재적재 중 등) watchlist에 등록된 종목이면 정확한 이름을 찾는다."""
    name = universe.code_cache.get(code)
    if name:
        return name
    try:
        async with db_pool.acquire() as conn:
            name = await conn.fetchval("SELECT name FROM stocks WHERE symbol=$1", code)
            if not name:
                name = await conn.fetchval("SELECT name FROM watchlist WHERE symbol=$1", code)
    except Exception:
        name = None
    return name or code


@app.on_event("startup")
async def startup():
    global db_pool, redis_client, universe
    db_pool = await asyncpg.create_pool(
        host=config.DB_HOST, port=config.DB_PORT,
        database=config.DB_NAME, user=config.DB_USER,
        password=config.DB_PASS, min_size=2, max_size=5,
    )
    redis_client = aioredis.from_url(config.redis_url, decode_responses=True)
    universe = Universe(db_pool)
    logger.info("✅ Dashboard 서버 시작")

    # 스키마 정본은 migrations/*.sql (common/migrations.py 러너로 순차 적용).
    # dashboard는 common.database.Database를 쓰지 않고 자체 db_pool을 관리하므로
    # 여기서 직접 마이그레이션을 실행해야 테이블이 생성된다.
    try:
        applied = await run_migrations(db_pool)
        if applied:
            logger.info(f"✅ 신규 마이그레이션 적용: {', '.join(applied)}")
        else:
            logger.info("✅ DB 스키마 최신 상태 (신규 마이그레이션 없음)")
    except Exception as e:
        logger.error(f"마이그레이션 실행 실패: {e}")

    # 텔레그램 webhook 자동 등록
    await _auto_register_webhook()

    # 전체 종목 캐시 백그라운드 로드 (시작 지연 없이)
    import asyncio
    asyncio.create_task(sync_stock_universe(db_pool, universe))
    asyncio.create_task(_jarvis_scheduler())
    asyncio.create_task(_cache_warmer())
    asyncio.create_task(late_fill_tracker_loop(
        redis_client, db_pool, _late_fill_get_filled_qty,
        lambda msg: _send_telegram(msg, dest="personal"),
        _log_journal,  # [AT] fix/late-fill-journal-and-finalize-guard: 증분 체결도 매매일지에 1행
    ))
    asyncio.create_task(uncertain_order_tracker_loop(
        redis_client, db_pool, get_stock_positions, invalidate_stock_positions_cache,
        lambda msg: _send_telegram(msg, dest="personal"), _log_journal,
        _late_fill_get_filled_qty,  # order_no 기반 체결수량 조회([AT] fix/uncertain-order-extended-tracking)
    ))


async def _auto_register_webhook():
    """서버 시작 시 STARK 텔레그램 webhook 자동 등록 (bot/telegram_bot.py 이관)"""
    public_url = os.getenv("RAILWAY_PUBLIC_DOMAIN", "")
    if not telegram_bot.resolve_token(config) or not public_url:
        logger.warning("텔레그램 webhook 자동 등록 스킵 (토큰 또는 도메인 없음)")
        return
    result = await telegram_bot.register_webhook(f"https://{public_url}", config)
    if result.get("success"):
        logger.info(f"텔레그램 webhook 자동 등록: {result.get('webhook_url')} → {result.get('result')}")
    else:
        logger.warning(f"텔레그램 webhook 자동 등록 실패: {result.get('error')}")


# KIS 시세 조회 동시 호출 제한 — 모의서버 "초당 거래건수 초과" 거절 대응 (화면 진입 시 동시 요청 폭주)
_KIS_QUOTE_CONCURRENCY = 2
_KIS_QUOTE_SEM = asyncio.Semaphore(_KIS_QUOTE_CONCURRENCY)
_KIS_RATE_LIMIT_RETRIES = 2
_KIS_RATE_LIMIT_DELAY = 0.7
_KIS_REAL_BASE = "https://openapi.koreainvestment.com:9443"
_KIS_DAILY_RETRY_DELAY = 1.5  # 일봉 조회가 모의/실전 폴백까지 다 실패하면 일시적 오류로 보고 1회 더 시도

# 주문 접수(rt_cd=0) 후 실제 체결 수량 확인 재시도 간격 — stock_trader/kis_trader.py
# KISTrader.buy()/sell()과 동일한 타이밍([AT] fix/record-filled-qty).
_KIS_FILL_CHECK_INITIAL_DELAY = 1.5
_KIS_FILL_RETRY_DELAYS_SEC = (3.0, 7.0)


def _scrub_kis_msg(msg) -> str:
    """KIS 응답/예외 메시지에서 계좌번호·앱키·시크릿 제거 (로그·API 응답 노출 방지)"""
    import re as _re
    text = str(msg or "")
    acct = config.kis_account_no or ""
    for secret in (acct, acct.split("-")[0], config.kis_app_key, config.kis_app_secret):
        if secret:
            text = text.replace(secret, "********")
    return _re.sub(r"\d{8,}", "********", text)


async def _kis_quote_get(sess, base: str, token: str, path: str, tr_id: str, params: dict,
                         symbol: str, label: str) -> dict:
    """KIS 시세 조회 1회 (일봉·분봉 공용). 동시 호출은 _KIS_QUOTE_SEM으로 제한하고,
    msg1에 '초당'이 있으면 0.7초 뒤 최대 2회 재시도 (대기 중에는 세마포어를 반납)"""
    data = {}
    for attempt in range(_KIS_RATE_LIMIT_RETRIES + 1):
        async with _KIS_QUOTE_SEM:
            r = await sess.get(
                f"{base}{path}",
                headers={"authorization": f"Bearer {token}", "appkey": config.kis_app_key,
                         "appsecret": config.kis_app_secret,
                         "tr_id": tr_id, "custtype": "P"},
                params=params,
                timeout=_aiohttp.ClientTimeout(total=8))
            data = await r.json()
        if not isinstance(data, dict):
            data = {}
        if "초당" not in str(data.get("msg1", "")):
            break
        if attempt < _KIS_RATE_LIMIT_RETRIES:
            logger.info(f"{label} 호출 제한 재시도 [{symbol}] {attempt + 1}/{_KIS_RATE_LIMIT_RETRIES}")
            await asyncio.sleep(_KIS_RATE_LIMIT_DELAY)
    return data


def _kis_ccld_page_fetcher(sess, base: str, token: str, cano: str, acnt_prdt_cd: str, tr_id: str):
    """kis_history_reconcile.PageFetcher 규격의 체결내역(inquire-daily-ccld) 페이지 조회 함수를
    만들어 반환한다. 속도제한(EGW00201)은 _kis_quote_get과 동일한 횟수(_KIS_RATE_LIMIT_RETRIES)
    만큼 재시도한다([AT] feat/kis-history-reconcile)."""
    async def fetch_page(date_str: str, ctx_fk100: str, ctx_nk100: str, tr_cont: str) -> dict:
        params = {
            "CANO": cano, "ACNT_PRDT_CD": acnt_prdt_cd,
            "INQR_STRT_DT": date_str, "INQR_END_DT": date_str,
            "SLL_BUY_DVSN_CD": "00", "INQR_DVSN": "00",
            "PDNO": "", "CCLD_DVSN": "00",
            "ORD_GNO_BRNO": "", "ODNO": "",
            "INQR_DVSN_3": "00", "INQR_DVSN_1": "",
            "CTX_AREA_FK100": ctx_fk100, "CTX_AREA_NK100": ctx_nk100,
        }
        headers = {
            "authorization": f"Bearer {token}", "appkey": config.kis_app_key,
            "appsecret": config.kis_app_secret, "tr_id": tr_id, "custtype": "P",
            "tr_cont": tr_cont,
        }
        data: dict = {}
        resp_tr_cont = ""
        for attempt in range(_KIS_RATE_LIMIT_RETRIES + 1):
            async with _KIS_QUOTE_SEM:
                resp = await sess.get(
                    f"{base}/uapi/domestic-stock/v1/trading/inquire-daily-ccld",
                    headers=headers, params=params, timeout=_aiohttp.ClientTimeout(total=10))
                data = await resp.json()
                resp_tr_cont = resp.headers.get("tr_cont", "")
            if not isinstance(data, dict):
                data = {}
            if data.get("msg_cd") != "EGW00201" and "초당" not in str(data.get("msg1", "")):
                break
            if attempt < _KIS_RATE_LIMIT_RETRIES:
                logger.info(f"체결내역 조회 속도제한 재시도 [{date_str}] {attempt + 1}/{_KIS_RATE_LIMIT_RETRIES}")
                await asyncio.sleep(_KIS_RATE_LIMIT_DELAY)
        if data.get("msg1"):
            data["msg1"] = _scrub_kis_msg(data["msg1"])
        data["_resp_tr_cont"] = resp_tr_cont
        return data
    return fetch_page


async def _fetch_trade_history_for_range(start_date, end_date) -> list:
    """trade_history를 KST 날짜 구간(포함)으로 조회한다. crypto_trader는 제외(요구사항).
    읽기 전용 — DB에 쓰지 않는다. amount/pnl은 [AT] feat/reconcile-apply의 보정 계획
    (qty_mismatch UPDATE 대상의 old_amount/old_pnl 계산)에 쓰인다. price/strategy/ts_kst는
    [AT] feat/reconcile-manual의 수동확인 출력(DB 후보 행 상세 표시)과 지정 보정
    (fix_delete/fix_update)의 안전조건 검사·감사 기록에 쓰인다."""
    async with db_pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT id, symbol, side, price, quantity, amount, pnl, strategy, ts
            FROM trade_history
            WHERE bot != 'crypto_trader'
              AND DATE(ts AT TIME ZONE 'Asia/Seoul') BETWEEN $1 AND $2
            ORDER BY ts
        """, start_date, end_date)
    return [
        {
            "id": r["id"], "symbol": r["symbol"], "side": (r["side"] or "").upper(),
            "qty": float(r["quantity"] or 0),
            "price": float(r["price"]) if r["price"] is not None else None,
            "amount": float(r["amount"]) if r["amount"] is not None else None,
            "pnl": float(r["pnl"]) if r["pnl"] is not None else None,
            "strategy": r["strategy"],
            "date": r["ts"].astimezone(KST).strftime("%Y%m%d"),
            "ts": r["ts"], "ts_kst": r["ts"].astimezone(KST),
        }
        for r in rows
    ]


async def _kis_daily_get(sess, base: str, token: str, symbol: str, start: str, end: str) -> dict:
    """일봉 API 1회 호출 (제한·재시도는 _kis_quote_get)"""
    return await _kis_quote_get(
        sess, base, token, "/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice",
        "FHKST03010100",
        {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": symbol,
         "FID_INPUT_DATE_1": start, "FID_INPUT_DATE_2": end,
         "FID_PERIOD_DIV_CODE": "D", "FID_ORG_ADJ_PRC": "1"},
        symbol, "일봉")


async def _fetch_daily_ohlcv_ex(symbol: str, days: int = 40) -> tuple:
    """KIS 일봉 조회 → ([{date,open,high,low,close,vol}] 오래된→최신, 실패사유)
    데이터가 있으면 사유는 빈 문자열. 사유에는 계좌번호·키를 마스킹한 KIS 응답 msg가 들어간다.
    모의투자 서버는 중소형주 일봉이 비어있는 경우가 있어 실전 시세 도메인도 폴백 시도(시세 조회는 주문이 아니라 안전).
    모의/실전 폴백까지 다 실패하고 오류 응답(rt_cd != "0")이면 일시적 오류로 보고 1회 더 재시도한다."""
    try:
        token = await get_kis_token()
        if not token:
            logger.warning(f"일봉 조회 불가 [{symbol}] KIS 토큰 없음")
            return [], "KIS 토큰 없음"
        import ssl as _ssl
        _c = _ssl.create_default_context(); _c.check_hostname = False; _c.verify_mode = _ssl.CERT_NONE
        from datetime import timedelta as _td
        end = datetime.now(KST).strftime("%Y%m%d")
        start = (datetime.now(KST) - _td(days=days * 2)).strftime("%Y%m%d")
        bases = [config.kis_base_url]
        if config.KIS_IS_PAPER and _KIS_REAL_BASE not in bases:
            bases.append(_KIS_REAL_BASE)

        async def _attempt_all_bases():
            rows = []
            results = []  # 서버별 응답 (첫 항목이 기본 서버)
            async with _aiohttp.ClientSession(connector=_aiohttp.TCPConnector(ssl=_c)) as sess:
                for base in bases:
                    data = await _kis_daily_get(sess, base, token, symbol, start, end)
                    results.append((base, data))
                    rows = data.get("output2", []) or []
                    if rows:
                        break
            return rows, results

        rows, results = await _attempt_all_bases()
        primary_data = results[0][1]
        # "초당" 호출 제한은 _kis_quote_get 내부에서 이미 재시도했으므로 여기서는 그 외 오류만 재시도
        if not rows and primary_data.get("rt_cd") != "0" and "초당" not in str(primary_data.get("msg1", "")):
            logger.info(f"일봉 빈응답 재시도 [{symbol}] rt_cd={primary_data.get('rt_cd')} "
                        f"{_KIS_DAILY_RETRY_DELAY}초 뒤 1회 더 시도")
            await asyncio.sleep(_KIS_DAILY_RETRY_DELAY)
            rows, results = await _attempt_all_bases()
        err = ""
        if not rows:
            for base, data in results:
                logger.warning(
                    f"일봉 빈응답 [{symbol}] server={'paper/기본' if base == bases[0] else '실전폴백'} "
                    f"rt_cd={data.get('rt_cd')} msg_cd={data.get('msg_cd')} "
                    f"msg={_scrub_kis_msg(data.get('msg1'))[:80]}")
            primary = results[0][1]  # 사유는 기본 서버 응답 기준 (폴백은 부가 시도)
            msg = _scrub_kis_msg(primary.get("msg1"))
            if primary.get("rt_cd") == "0":
                err = f"일봉 데이터 없음 (KIS 응답: {msg})" if msg else "일봉 데이터 없음"
            else:
                err = msg or f"KIS 일봉 조회 실패 (rt_cd={primary.get('rt_cd')})"
        out = []
        for it in rows:
            try:
                out.append({
                    "date": it.get("stck_bsop_date", ""),
                    "open": int(it.get("stck_oprc", 0) or 0),
                    "high": int(it.get("stck_hgpr", 0) or 0),
                    "low": int(it.get("stck_lwpr", 0) or 0),
                    "close": int(it.get("stck_clpr", 0) or 0),
                    "vol": int(it.get("acml_vol", 0) or 0),
                })
            except Exception:
                pass
        out = [o for o in out if o["close"] > 0]
        # 같은 날짜 중복 제거 (마지막 값 유지) → 차트 렌더 오류 방지
        _dd = {}
        for o in out:
            _dd[o["date"]] = o
        out = sorted(_dd.values(), key=lambda x: x["date"])
        if rows and not out:
            err = "일봉 응답에 유효한 종가 데이터 없음"
        return out[-days:], err
    except Exception as e:
        err = f"일봉 조회 예외: {type(e).__name__}: {_scrub_kis_msg(e)}"[:200]
        logger.warning(f"일봉 조회 실패 [{symbol}]: {err}")
        return [], err


async def _fetch_daily_ohlcv(symbol: str, days: int = 40) -> list:
    """KIS 일봉 조회 → [{date,open,high,low,close,vol}] 오래된→최신 (실패 시 빈 목록; 사유가 필요하면 _fetch_daily_ohlcv_ex)"""
    rows, _ = await _fetch_daily_ohlcv_ex(symbol, days)
    return rows


_SNAPSHOT_CACHE_TTL = 30  # 채팅 종목 스냅샷 Redis 캐시(초) — 성공 결과만 캐시


async def _fetch_kis_inquire_price(symbol: str) -> Optional[dict]:
    """KIS 현재가(inquire-price) output 1회 조회 — 기존 _kis_quote_get(_KIS_QUOTE_SEM·재시도)을 재사용.
    실패/빈 응답이면 None (호출부가 일봉만으로 폴백)"""
    try:
        token = await get_kis_token()
        if not token:
            return None
        import ssl as _ssl
        _c = _ssl.create_default_context(); _c.check_hostname = False; _c.verify_mode = _ssl.CERT_NONE
        async with _aiohttp.ClientSession(connector=_aiohttp.TCPConnector(ssl=_c)) as sess:
            data = await _kis_quote_get(
                sess, config.kis_base_url, token,
                "/uapi/domestic-stock/v1/quotations/inquire-price", "FHKST01010100",
                {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": symbol}, symbol, "현재가")
        out = data.get("output") or {}
        return out if int(out.get("stck_prpr", 0) or 0) > 0 else None
    except Exception as e:
        logger.debug(f"현재가 조회 실패 [{symbol}]: {_scrub_kis_msg(e)[:80]}")
        return None


async def _last_known_daily_date(symbol: str) -> str:
    """KIS 조회가 모두 실패했을 때 안내용: DB(stock_daily_ohlcv)에 있는 마지막 일봉 날짜(YYYYMMDD, 없으면 빈 문자열)"""
    try:
        async with db_pool.acquire() as conn:
            d = await conn.fetchval("SELECT MAX(ts) FROM stock_daily_ohlcv WHERE symbol=$1", symbol)
        return d.strftime("%Y%m%d") if d else ""
    except Exception:
        return ""


async def _build_stock_snapshot(symbol: str, name: str, now: Optional[datetime] = None) -> dict:
    """채팅용 종목 스냅샷 (감시/보유 여부와 무관). 일봉(_fetch_daily_ohlcv_ex)과 장중 현재가(inquire-price)를
    기존 조회 함수로 가져와 chat.stock_snapshot.build_snapshot으로 계산한다. 새 외부 호출 종류는 없다.
    성공(ok=True)만 Redis에 30초 캐시. 실패 시 {'ok': False, 'error', 'last_daily_date'} — 숫자 없음."""
    cache_key = f"chat:stock_snapshot:{symbol}"
    try:
        cached = await redis_client.get(cache_key) if redis_client else None
        if cached:
            snap = json.loads(cached if isinstance(cached, str) else cached.decode())
            if isinstance(snap, dict) and snap.get("ok"):
                return snap
    except Exception:
        pass
    now = now or datetime.now(KST)
    try:
        want_quote = _snap.is_market_hours(now)
        rows_res, quote = await asyncio.gather(
            _fetch_daily_ohlcv_ex(symbol, 250),
            _fetch_kis_inquire_price(symbol) if want_quote else asyncio.sleep(0),
            return_exceptions=True)
        rows, err = ([], f"일봉 조회 예외: {type(rows_res).__name__}") if isinstance(rows_res, BaseException) else rows_res
        quote = quote if isinstance(quote, dict) else None
        if not rows:
            return _snap.build_failure(symbol, name, err, await _last_known_daily_date(symbol))
        snap = _snap.build_snapshot(symbol, name, rows, quote=quote, now=now)
    except Exception as e:
        logger.warning(f"종목 스냅샷 실패 [{symbol}]: {_scrub_kis_msg(e)[:120]}")
        return _snap.build_failure(symbol, name, f"스냅샷 계산 오류: {type(e).__name__}", "")
    if snap.get("ok") and redis_client:
        try:
            await redis_client.setex(cache_key, _SNAPSHOT_CACHE_TTL, json.dumps(snap, ensure_ascii=False))
        except Exception:
            pass
    return snap


def _candle_pattern(rows: list) -> str:
    """최근 1~2봉 캔들 패턴 해석"""
    if len(rows) < 2:
        return ""
    a, b = rows[-2], rows[-1]  # 전일, 당일
    body = abs(b["close"] - b["open"])
    rng = max(1, b["high"] - b["low"])
    lower_wick = min(b["open"], b["close"]) - b["low"]
    upper_wick = b["high"] - max(b["open"], b["close"])
    pats = []
    if b["close"] > b["open"] and a["close"] < a["open"] and        b["close"] >= a["open"] and b["open"] <= a["close"]:
        pats.append("상승장악형(강세반전)")
    if b["close"] < b["open"] and a["close"] > a["open"] and        b["open"] >= a["close"] and b["close"] <= a["open"]:
        pats.append("하락장악형(약세반전)")
    if lower_wick > body * 2 and upper_wick < body:
        pats.append("망치형(지지시도)")
    if upper_wick > body * 2 and lower_wick < body:
        pats.append("역망치/유성형(저항압력)")
    if body < rng * 0.1:
        pats.append("도지(방향모색)")
    return ", ".join(pats) if pats else ("양봉" if b["close"] > b["open"] else "음봉")


async def _analyze_chart(symbol: str, name: str = "") -> str:
    """차트 리서치: 추세·지지/저항·캔들·거래량 → 판단용 요약 텍스트"""
    rows = await _fetch_daily_ohlcv(symbol, 40)
    if len(rows) < 21:
        return ""
    closes = [r["close"] for r in rows]
    cur = closes[-1]
    ma5 = sum(closes[-5:]) / 5
    ma20 = sum(closes[-20:]) / 20
    support = min(r["low"] for r in rows[-10:])
    resistance = max(r["high"] for r in rows[-10:])
    vol_recent = sum(r["vol"] for r in rows[-3:]) / 3
    vol_base = max(1, sum(r["vol"] for r in rows[-13:-3]) / 10)
    vol_ratio = vol_recent / vol_base
    trend = ("정배열 상승(현재가>5일선>20일선)" if cur > ma5 > ma20
             else "역배열 하락(현재가<5일선<20일선)" if cur < ma5 < ma20
             else "혼조/횡보")
    pos_in_range = (cur - support) / max(1, resistance - support) * 100
    pattern = _candle_pattern(rows)
    return (f"[차트 리서치] {name or symbol}\n"
            f"- 추세: {trend} (현재 {cur:,} / 5일선 {ma5:,.0f} / 20일선 {ma20:,.0f})\n"
            f"- 지지 {support:,} / 저항 {resistance:,} (박스 내 위치 {pos_in_range:.0f}%)\n"
            f"- 캔들: {pattern}\n"
            f"- 거래량: 최근3일이 평소의 {vol_ratio:.1f}배")

async def _get_price_ceiling() -> int:
    """활성 지시에서 'N만원 이하' 가격 상한 파싱 (없으면 0)"""
    try:
        import re as _re
        txt = await _get_active_directives(20)
        m = _re.search(r"(\d+)\s*만\s*원?\s*이하", txt or "")
        return int(m.group(1)) * 10000 if m else 0
    except Exception:
        return 0


SCAN_MAX_CHANGE_PCT = 15.0  # 당일 등락률이 이 값(%) 초과면 감시 편입 제외 — 상한가 근접 급등 추격 방지

# _kis_scan_candidates가 최근 호출에서 당일 등락률 초과로 제외한 종목 수(_intraday_scan 텔레그램 요약용)
_last_kis_scan_surge_excluded = 0

# [AT] fix/scan-surge-prefilter — 스캔 단계 급등 사전 제외(surge_block 기준 재사용).
# 스캔 1회 동안 제외된 종목 [{"symbol","name","pct5","pct1"}]. 스캐너가 시작 시 clear()하고
# pykrx 경로·KIS 경로가 append한다(텔레그램/로그 표시용, 매매 판단에는 쓰지 않는다).
_last_scan_surge_prefiltered: list = []


def _scan_surge_prefilter_enabled() -> bool:
    """env SCAN_SURGE_PREFILTER(기본 true). 0/false/no/off면 기존 동작(사전 제외 없음)."""
    v = os.getenv("SCAN_SURGE_PREFILTER")
    if v is None or not v.strip():
        return True
    return v.strip().lower() not in ("0", "false", "no", "off")


def _scan_surge_check(closes) -> Optional[Dict[str, Any]]:
    """과거→최신 종가 목록의 마지막 봉을 '현재가', 그 이전 봉들을 '완성된 종가'로 보고
    protective_rules.surge_pcts/evaluate_surge로 surge_block 대상인지 판정한다(임계값은
    config.SURGE_5D_BLOCK_PCT/SURGE_1D_BLOCK_PCT 그대로). 대상이면 {"pct5","pct1","reason"},
    아니거나 데이터 부족·오류·비활성(SCAN_SURGE_PREFILTER=false)이면 None(fail-open)."""
    if not _scan_surge_prefilter_enabled():
        return None
    try:
        if closes is None or len(closes) < 2:
            return None
        base = [float(x) for x in closes[:-1]]
        pct5, pct1 = protective_rules.surge_pcts(base, float(closes[-1]))
        return protective_rules.evaluate_surge(pct5, pct1)
    except Exception:
        return None


def _fmt_scan_surge_prefiltered(items=None, limit: int = 5) -> str:
    """급등 사전 제외 요약 한 덩어리(없으면 빈 문자열). 같은 종목은 한 번만 센다."""
    items = _last_scan_surge_prefiltered if items is None else items
    seen, uniq = set(), []
    for it in items:
        if it["symbol"] in seen:
            continue
        seen.add(it["symbol"])
        uniq.append(it)
    if not uniq:
        return ""

    def _p(v):
        return "-" if v is None else f"{v:+.1f}%"
    lines = [f"급등 사전제외 {len(uniq)}종목 (surge_block 기준):"]
    for it in uniq[:limit]:
        lines.append(f"· {it.get('name') or it['symbol']}({it['symbol']}) "
                     f"5일 {_p(it.get('pct5'))} 당일 {_p(it.get('pct1'))}")
    if len(uniq) > limit:
        lines.append(f"외 {len(uniq) - limit}종목")
    return "\n".join(lines)


async def _kis_scan_candidates() -> list:
    """KRX(pykrx) 차단 시 폴백: KIS 거래량순위 → KIS 일봉으로 스코어링"""
    import asyncio as _asyncio
    token = await get_kis_token()
    if not token:
        logger.error("🔍 KIS 폴백 스캔: 토큰 없음")
        return None  # 하드 실패

    import ssl as _ssl
    ctx = _ssl.create_default_context(); ctx.check_hostname = False; ctx.verify_mode = _ssl.CERT_NONE
    conn = _aiohttp.TCPConnector(ssl=ctx)

    def _hdr(tr_id):
        return {"authorization": f"Bearer {token}", "appkey": config.kis_app_key,
                "appsecret": config.kis_app_secret, "tr_id": tr_id, "custtype": "P"}

    # 1) 거래량 순위로 후보 유니버스 (코스피 0001 / 코스닥 1001, 각 상위 30)
    # 모의투자 서버는 순위 TR 미지원일 수 있어 실전 시세 도메인도 시도
    bases = [config.kis_base_url]
    if config.KIS_IS_PAPER:
        bases.append("https://openapi.koreainvestment.com:9443")
    universe = []
    async with _aiohttp.ClientSession(connector=conn) as sess:
        for mkt_code in ["0001", "1001"]:
            got = []
            for base in bases:
                try:
                    r = await sess.get(
                        f"{base}/uapi/domestic-stock/v1/quotations/volume-rank",
                        headers=_hdr("FHPST01710000"),
                        params={"FID_COND_MRKT_DIV_CODE": "J", "FID_COND_SCR_DIV_CODE": "20171",
                                "FID_INPUT_ISCD": mkt_code, "FID_DIV_CLS_CODE": "0",
                                "FID_BLNG_CLS_CODE": "0", "FID_TRGT_CLS_CODE": "111111111",
                                "FID_TRGT_EXLS_CLS_CODE": "0000000000", "FID_INPUT_PRICE_1": "",
                                "FID_INPUT_PRICE_2": "", "FID_VOL_CNT": "", "FID_INPUT_DATE_1": ""},
                        timeout=_aiohttp.ClientTimeout(total=10))
                    data = await r.json()
                    rows = data.get("output", []) or []
                    if rows:
                        got = [(x.get("mksc_shrn_iscd"), x.get("hts_kor_isnm")) for x in rows[:30]]
                        break
                except Exception as e:
                    logger.debug(f"거래량순위 실패({base}): {e}")
            universe.extend([(s, n) for s, n in got if s])
            await _asyncio.sleep(0.3)

        if not universe:
            logger.error("🔍 KIS 폴백: 거래량순위 조회 실패")
            return None  # 하드 실패
        logger.info(f"🔍 KIS 폴백 유니버스: {len(universe)}종목")

        # 2) 각 종목 일봉 30개로 스코어링 (기존 pykrx 로직과 동일)
        price_ceiling = await _get_price_ceiling()
        if price_ceiling:
            logger.info(f"🔍 지시 반영: 주당 {price_ceiling:,}원 이하만 스캔")
        from datetime import timedelta as _td
        end = datetime.now(KST).strftime("%Y%m%d")
        start = (datetime.now(KST) - _td(days=60)).strftime("%Y%m%d")
        results = []
        excluded_surge = []
        prefiltered_surge = []  # [AT] fix/scan-surge-prefilter
        for symbol, name in universe:
            try:
                # 특수증권 제외: 6자리 숫자 보통주(끝 0)만, 스팩 제외
                if not (symbol and symbol.isdigit() and len(symbol) == 6 and symbol.endswith("0")):
                    continue
                if name and ("스팩" in name or "SPAC" in name.upper()):
                    continue
                r = await sess.get(
                    f"{config.kis_base_url}/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice",
                    headers=_hdr("FHKST03010100"),
                    params={"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": symbol,
                            "FID_INPUT_DATE_1": start, "FID_INPUT_DATE_2": end,
                            "FID_PERIOD_DIV_CODE": "D", "FID_ORG_ADJ_PRC": "1"},
                    timeout=_aiohttp.ClientTimeout(total=10))
                data = await r.json()
                rows = [x for x in (data.get("output2") or []) if x.get("stck_clpr")]
                if len(rows) < 22:
                    continue
                rows.reverse()  # 과거→최신
                closes = [float(x["stck_clpr"]) for x in rows]
                vols   = [float(x.get("acml_vol", 0) or 0) for x in rows]
                close = closes[-1]
                if close < 1000:
                    continue
                if price_ceiling and close > price_ceiling:
                    continue  # 주인 지시: 가격 상한
                vol, vol_avg = vols[-1], (sum(vols[-6:-1]) / 5 if len(vols) >= 6 else 0)
                # 등락률: 마지막 서로 다른 두 종가 기준 (중복 캔들 0.0% 버그 방지)
                change = 0.0
                for k in range(len(closes) - 2, -1, -1):
                    if closes[k] != closes[-1]:
                        change = (closes[-1] / closes[k] - 1) * 100
                        break
                # 당일 급등주 제외 (상한가 근접 추격 방지)
                if change > SCAN_MAX_CHANGE_PCT:
                    logger.info(f"🔍 급등 제외: {name or symbol}({symbol}) {change:+.1f}%")
                    excluded_surge.append((symbol, name, change))
                    continue
                ma5 = sum(closes[-5:]) / 5; ma20 = sum(closes[-20:]) / 20
                ma5p = sum(closes[-6:-1]) / 5; ma20p = sum(closes[-21:-1]) / 20
                golden_cross = ma5p < ma20p and ma5 > ma20
                ma_trend_ok = ma5 > ma20
                vol_ok = vol > vol_avg * 1.5 if vol_avg > 0 else False
                gains = [max(closes[i] - closes[i-1], 0) for i in range(-14, 0)]
                losses = [max(closes[i-1] - closes[i], 0) for i in range(-14, 0)]
                ag, al = sum(gains) / 14, sum(losses) / 14
                rsi = 100.0 if al == 0 else 100 - 100 / (1 + ag / al)
                momentum_5d = (closes[-1] / closes[-6] - 1) * 100 if len(closes) >= 6 else 0
                # 폭락 종목 제외 (떨어지는 칼날)
                if momentum_5d <= -5:
                    continue
                score = (3 if golden_cross else 0) + (2 if vol_ok else 0)
                score += (1 if change > 1 else 0) + (1 if change > 3 else 0)
                score += (2 if 30 <= rsi <= 55 else 0) + (1 if 50 < rsi <= 70 else 0)
                score += (1 if momentum_5d > 1.5 else 0)
                score += (1 if (ma_trend_ok and not golden_cross) else 0)
                if score >= 4:
                    # [AT] fix/scan-surge-prefilter: surge_block 대상은 후보에서 뺀다. 여기서 빼므로 아래
                    # 정렬·상위 20 절단에서 다음 순위가 자동으로 채워진다(backfill). 데이터 부족은 fail-open.
                    _sg = _scan_surge_check(closes)
                    if _sg:
                        logger.info(f"🔍 급등 사전제외: {name or symbol}({symbol}) {_sg['reason']}")
                        prefiltered_surge.append({"symbol": symbol, "name": name or symbol,
                                                  "pct5": _sg.get("pct5"), "pct1": _sg.get("pct1")})
                        continue
                    results.append({"symbol": symbol, "name": name or symbol, "change": change,
                                    "vol_ratio": vol / vol_avg if vol_avg > 0 else 1,
                                    "golden_cross": golden_cross, "score": score, "close": int(close),
                                    "rsi": round(rsi, 1), "momentum_5d": round(momentum_5d, 2)})
            except Exception:
                pass
            await _asyncio.sleep(0.5)  # 모의투자 rate limit (초당 2건)

    global _last_kis_scan_surge_excluded
    _last_kis_scan_surge_excluded = len(excluded_surge)
    _last_scan_surge_prefiltered.extend(prefiltered_surge)
    logger.info(f"🔍 KIS 폴백 스캔 완료: {len(results)}종목 통과, 급등 제외 {len(excluded_surge)}종목, "
                f"급등 사전제외 {len(prefiltered_surge)}종목")
    # 종목명 캐시 보강 (pykrx 실패 시에도 이름 표시 가능)
    try:
        for r_ in results:
            if r_.get("name"):
                universe.name_cache[r_["name"]] = r_["symbol"]
                universe.code_cache[r_["symbol"]] = r_["name"]
    except Exception:
        pass
    return sorted(results, key=lambda x: x["score"], reverse=True)[:20]


# [AT] fix/scan-parallel — 아침스캔 종목별 일봉 조회 동시 요청 수. 환경변수
# SCAN_FETCH_WORKERS로 조정하되 KRX 차단 위험을 고려해 1~8로 클램프한다(기본 5).
_SCAN_FETCH_WORKERS_DEFAULT = 5
_SCAN_FETCH_WORKERS_MAX = 8
# 병렬 조회 실패율이 이 값을 넘으면 KRX 동시요청 차단으로 의심하고 순차 조회로
# 폴백한다([AT] fix/scan-parallel).
_SCAN_FETCH_FAIL_RATIO_FALLBACK = 0.3


def _scan_fetch_workers() -> int:
    try:
        n = int(os.getenv("SCAN_FETCH_WORKERS", str(_SCAN_FETCH_WORKERS_DEFAULT)))
    except (TypeError, ValueError):
        n = _SCAN_FETCH_WORKERS_DEFAULT
    return max(1, min(n, _SCAN_FETCH_WORKERS_MAX))


async def _jarvis_stock_scanner():
    """08:30 — 코스피/코스닥 전종목 스캔 → 유망 종목 watchlist 자동 추가"""
    try:
        from pykrx import stock as pykrx_stock
        import asyncio
        from datetime import datetime, timedelta

        from datetime import timezone, timedelta
        KST = timezone(timedelta(hours=9))
        now_kst = datetime.now(KST)
        _scan_t0 = _time.monotonic()  # [AT] feat/scan-timing — 전체 소요시간 측정
        logger.info("🔍 Jarvis 전종목 스캔 시작...")
        _last_scan_surge_prefiltered.clear()  # [AT] fix/scan-surge-prefilter

        # 08:30 스캔은 장 시작 전이라 '오늘' 데이터가 아직 없음.
        # pykrx가 실제 보유한 최근 거래일 기준으로 분석해야 함.
        # 넉넉히 today까지 요청하되, 최근 거래일을 pykrx로 확인.
        today = now_kst.strftime("%Y%m%d")
        d30 = (now_kst - timedelta(days=45)).strftime("%Y%m%d")
        try:
            # 삼성전자(005930)로 실제 마지막 거래일 확인
            _probe = pykrx_stock.get_market_ohlcv(d30, today, "005930")
            if _probe is not None and len(_probe) > 0:
                last_trading_day = _probe.index[-1].strftime("%Y%m%d")
                logger.info(f"🔍 최근 거래일: {last_trading_day} (오늘: {today})")
                today = last_trading_day  # 분석 종료일을 실제 마지막 거래일로
            else:
                logger.warning("🔍 pykrx 프로브 데이터 없음 — 기본 날짜 사용")
        except Exception as e:
            logger.warning(f"🔍 거래일 확인 실패: {e}")

        # 티커 목록 조회가 끝까지 실패할 경우의 최후 폴백 — DB 종목 유니버스(stocks 테이블).
        # pykrx 재시도도 KRX 자체가 막힌 상황이라 소용없을 수 있으므로, 그날 전체를
        # 빈 목록으로 흘려보내지 않도록 미리 조회해둔다.
        db_universe_symbols = []
        try:
            async with db_pool.acquire() as conn:
                db_universe_symbols = [r["symbol"] for r in await conn.fetch(
                    "SELECT symbol FROM stocks WHERE is_active=TRUE"
                )]
            logger.info(f"🔍 DB 종목 유니버스 폴백 준비: {len(db_universe_symbols)}개")
        except Exception as e:
            logger.warning(f"🔍 DB 종목 유니버스 조회 실패(무시): {e}")

        loop = asyncio.get_event_loop()

        def _scan():
            import time as _t
            import concurrent.futures
            results = []
            stats = {"total": 0, "no_data": 0, "low_price": 0, "scored": 0, "err": 0, "surge": 0}
            fetch_elapsed = 0.0  # [AT] feat/scan-timing — 데이터 조회(get_market_ohlcv) 누적 소요
            score_elapsed = 0.0  # [AT] feat/scan-timing — 스코어링 계산 누적 소요
            fetch_fail_count = 0  # [AT] fix/scan-parallel — 조회 실패(예외) 종목 수
            fallback_markets = []
            db_universe_used = False
            fetch_workers = _scan_fetch_workers()

            def _fetch_one(ticker):
                _tf0 = _t.time()
                try:
                    return ticker, pykrx_stock.get_market_ohlcv(d30, today, ticker), _t.time() - _tf0, None
                except Exception as e:
                    return ticker, None, _t.time() - _tf0, e

            def _fetch_batch(ticker_list):
                """ticker_list 전체의 일봉을 동시 N개로 조회해 {ticker: (df, exc)}를 반환하고
                누적 조회시간·실패수를 더한다. 실패율이 너무 높으면(KRX 동시요청 차단 의심)
                WARNING을 남기고 기존 순차 방식으로 다시 조회한다([AT] fix/scan-parallel)."""
                nonlocal fetch_elapsed, fetch_fail_count
                dfs = {}
                batch_fail = 0
                with concurrent.futures.ThreadPoolExecutor(max_workers=fetch_workers) as ex:
                    for ticker, df, dur, err in ex.map(_fetch_one, ticker_list):
                        fetch_elapsed += dur
                        dfs[ticker] = (df, err)
                        if err is not None:
                            batch_fail += 1

                if ticker_list and batch_fail / len(ticker_list) > _SCAN_FETCH_FAIL_RATIO_FALLBACK:
                    logger.warning(
                        f"🔍 병렬 조회 실패율 {batch_fail}/{len(ticker_list)} > "
                        f"{_SCAN_FETCH_FAIL_RATIO_FALLBACK:.0%} — 순차 조회로 폴백(KRX 동시요청 차단 의심)")
                    dfs = {}
                    batch_fail = 0
                    for ticker in ticker_list:
                        _tf0 = _t.time()
                        try:
                            dfs[ticker] = (pykrx_stock.get_market_ohlcv(d30, today, ticker), None)
                        except Exception as e:
                            dfs[ticker] = (None, e)
                            batch_fail += 1
                        fetch_elapsed += _t.time() - _tf0

                fetch_fail_count += batch_fail
                return dfs
            for market in ["KOSPI", "KOSDAQ"]:
                # KRX가 간헐적으로 빈 응답 반환 → 최대 3회 재시도
                tickers = []
                for attempt in range(3):
                    try:
                        # 날짜 명시 → pykrx 내부 '최근 영업일 탐색'(불안정) 우회
                        tickers = pykrx_stock.get_market_ticker_list(today, market=market)
                        if tickers:
                            break
                    except Exception as e:
                        logger.warning(f"🔍 {market} 티커 조회 {attempt+1}차 실패: {e}")
                    _t.sleep(3)
                logger.info(f"🔍 {market} 종목 수: {len(tickers)}")
                if not tickers:
                    # DB 종목 유니버스는 시장 구분 없이 전체를 담고 있으므로 한 번만 사용한다
                    # (양쪽 다 실패해도 같은 유니버스를 두 번 스캔하지 않도록).
                    if db_universe_used:
                        logger.error(f"🔍 {market} 티커 목록 조회 최종 실패 — 스킵(DB 유니버스는 이미 사용)")
                        continue
                    if not db_universe_symbols:
                        logger.error(f"🔍 {market} 티커 목록 조회 최종 실패 — DB 유니버스도 없음, 스킵")
                        continue
                    logger.error(f"🔍 {market} 티커 목록 조회 최종 실패 — DB 종목 유니버스로 대체")
                    tickers = db_universe_symbols
                    db_universe_used = True
                    fallback_markets.append(market)
                try:
                    # [AT] fix/scan-parallel — 종목별 일봉 조회를 동시 N개로 병렬화.
                    # 이후 루프는 원래 순서(tickers)대로 돌아 스코어링·결과 순서는 그대로다.
                    fetched = _fetch_batch(tickers)
                    for ticker in tickers:  # 전체 종목
                        stats["total"] += 1
                        try:
                            # 30일 데이터로 MA크로스 체크
                            df, _fetch_err = fetched.get(ticker, (None, None))
                            if _fetch_err is not None:
                                raise _fetch_err
                            if df is None or len(df) < 22:
                                stats["no_data"] += 1
                                continue

                            _ts0 = _t.time()  # [AT] feat/scan-timing — 이하 스코어링 구간
                            try:
                                close = df["종가"].iloc[-1]
                                if close < 1000:  # 동전주 제외
                                    stats["low_price"] += 1
                                    continue

                                vol = df["거래량"].iloc[-1]
                                vol_avg = df["거래량"].iloc[-6:-1].mean()  # 5일 평균 거래량
                                change = df["등락률"].iloc[-1]

                                # MA 크로스 계산
                                closes = df["종가"].tolist()
                                ma5 = sum(closes[-5:]) / 5
                                ma20 = sum(closes[-20:]) / 20
                                ma5_prev = sum(closes[-6:-1]) / 5
                                ma20_prev = sum(closes[-21:-1]) / 20

                                # 골든크로스: 5일선이 20일선 상향 돌파
                                golden_cross = ma5_prev < ma20_prev and ma5 > ma20
                                # MA 정배열
                                ma_trend_ok = ma5 > ma20

                                # 거래량 조건: 평균 대비 1.5배 이상
                                vol_ok = vol > vol_avg * 1.5 if vol_avg > 0 else False

                                # RSI 계산 (14일)
                                rsi = 50.0
                                if len(closes) >= 15:
                                    gains, losses = [], []
                                    for i in range(-14, 0):
                                        d = closes[i] - closes[i - 1]
                                        gains.append(max(d, 0))
                                        losses.append(max(-d, 0))
                                    avg_gain = sum(gains) / 14
                                    avg_loss = sum(losses) / 14
                                    if avg_loss > 0:
                                        rs = avg_gain / avg_loss
                                        rsi = 100 - (100 / (1 + rs))
                                    else:
                                        rsi = 100.0
                                rsi_bounce = 30 <= rsi <= 55  # 과매도 반등
                                rsi_strong = 50 < rsi <= 70   # 강세 추세

                                # 모멘텀: 5일 수익률
                                momentum_5d = (closes[-1] / closes[-6] - 1) * 100 if len(closes) >= 6 else 0
                                momentum_ok = momentum_5d > 1.5

                                score = 0
                                if golden_cross:
                                    score += 3
                                if vol_ok:
                                    score += 2
                                if change > 1:
                                    score += 1
                                if change > 3:
                                    score += 1
                                if rsi_bounce:
                                    score += 2
                                if rsi_strong:
                                    score += 1
                                if momentum_ok:
                                    score += 1
                                if ma_trend_ok and not golden_cross:
                                    score += 1

                                if score >= 4:  # 강화된 기준
                                    if momentum_5d <= -5:  # 폭락 종목 제외
                                        continue
                                    if not (ticker.isdigit() and ticker.endswith("0")):  # 특수증권 제외
                                        continue
                                    name = pykrx_stock.get_market_ticker_name(ticker)
                                    if name and "스팩" in name:
                                        continue
                                    # [AT] fix/scan-surge-prefilter: surge_block 대상 제외(fail-open). 결과에
                                    # 넣기 전에 빼므로 아래 상위 20 절단에서 다음 순위가 채워진다(backfill).
                                    _sg = _scan_surge_check(closes)
                                    if _sg:
                                        stats["surge"] += 1
                                        _last_scan_surge_prefiltered.append({
                                            "symbol": ticker, "name": name or ticker,
                                            "pct5": _sg.get("pct5"), "pct1": _sg.get("pct1")})
                                        continue
                                    stats["scored"] += 1
                                    results.append({
                                        "symbol": ticker,
                                        "name": name,
                                        "change": change,
                                        "vol_ratio": vol / vol_avg if vol_avg > 0 else 1,
                                        "golden_cross": golden_cross,
                                        "score": score,
                                        "close": close,
                                        "rsi": round(rsi, 1),
                                        "momentum_5d": round(momentum_5d, 2),
                                    })
                            finally:  # [AT] feat/scan-timing
                                score_elapsed += _t.time() - _ts0  # [AT] feat/scan-timing
                        except Exception:
                            stats["err"] += 1
                            continue
                except Exception as e:
                    logger.error(f"🔍 {market} 스캔 오류: {e}")
                    continue
            logger.info(f"🔍 스캔 통계: 전체 {stats['total']} · 데이터부족 {stats['no_data']} · "
                        f"동전주 {stats['low_price']} · 급등제외 {stats['surge']} · 통과 {stats['scored']} · 오류 {stats['err']}")
            # [AT] feat/scan-timing — 데이터 조회/스코어링 단계별 소요시간도 함께 반환
            # [AT] fix/scan-parallel — 조회 종목수·실패 종목수도 함께 반환(헬스리포트 계측용)
            return (sorted(results, key=lambda x: x["score"], reverse=True)[:20], fallback_markets,
                    fetch_elapsed, score_elapsed, stats["total"], fetch_fail_count)

        (candidates, fallback_markets, fetch_elapsed, score_elapsed,
         scan_total, scan_fetch_fail) = await loop.run_in_executor(None, _scan)
        logger.info(f"⏱️ [아침스캔] 데이터조회 {fetch_elapsed:.1f}s · 스코어링 {score_elapsed:.1f}s · "
                    f"종목수 {scan_total} · 실패 {scan_fetch_fail}")
        try:  # [AT] fix/scan-parallel — 헬스리포트용 상세 계측(7일 TTL, 관측 전용)
            await redis_client.setex(
                f"health:scan_detail:{now_kst.strftime('%Y-%m-%d')}", 86400 * 7,
                json.dumps({
                    "fetch_elapsed": round(fetch_elapsed, 2),
                    "score_elapsed": round(score_elapsed, 2),
                    "total": scan_total,
                    "fail": scan_fetch_fail,
                }, ensure_ascii=False))
        except Exception:
            pass

        fallback_notes = []
        if fallback_markets:
            fallback_notes.append(f"⚠️ {'/'.join(fallback_markets)} 종목목록 조회 실패 → DB 유니버스 대체")

        if not candidates:
            logger.warning("🔍 pykrx 스캔 실패/0종목 → KIS API 폴백 스캔 시도")
            candidates = await _kis_scan_candidates()
            fallback_notes.append("⚠️ pykrx 스캔 0종목 → KIS API 폴백 사용")

        if candidates is None:
            # 스캔 자체 실패 → 기존 watchlist 보존
            logger.error("🔍 스캔 실패 — 기존 watchlist 유지")
            note = ("\n".join(fallback_notes) + "\n") if fallback_notes else ""
            _notify_t0 = _time.monotonic()  # [AT] feat/scan-timing
            await _send_telegram(
                f"🔍 한강뷰매니저 스캔 [{now_kst.strftime('%m/%d %H:%M')}]\n{note}⚠️ 스캔 실패 (기존 감시종목 유지)",
                dest="personal")
            logger.info(f"⏱️ [아침스캔] 알림발송 {_time.monotonic()-_notify_t0:.2f}s · "
                        f"종료 — 총 소요 {_time.monotonic()-_scan_t0:.1f}s")
            return

        if not candidates:
            # 스캔은 성공했으나 통과 종목 없음 → 잔재 정리
            cleaned = await _cleanup_scanner_watchlist()
            logger.info(f"🔍 스캔 완료: 유망 종목 없음 (잔재 {cleaned}개 정리)")
            note = ("\n".join(fallback_notes) + "\n") if fallback_notes else ""
            _notify_t0 = _time.monotonic()  # [AT] feat/scan-timing
            await _send_telegram(
                f"🔍 한강뷰매니저 스캔 [{now_kst.strftime('%m/%d %H:%M')}]\n{note}유망 종목 없음"
                + (f" · 기존 {cleaned}종목 해제" if cleaned else ""),
                dest="personal"
            )
            logger.info(f"⏱️ [아침스캔] 알림발송 {_time.monotonic()-_notify_t0:.2f}s · "
                        f"종료 — 총 소요 {_time.monotonic()-_scan_t0:.1f}s")
            return

        # ── watchlist 갱신 ──────────────────────────────────
        # 매일 재선정: 스캐너가 넣은 기존 종목은 비활성화하되,
        # 현재 보유 중인 종목과 수동 추가 종목은 유지
        held_symbols = set()
        positions_ok = False
        try:
            pos_res = await get_stock_positions()
            if isinstance(pos_res, dict) and pos_res.get("success") and not pos_res.get("stale"):
                held_symbols = {p["symbol"] for p in pos_res.get("data", []) if p.get("symbol")}
                positions_ok = True
            else:
                logger.warning(f"보유 종목 조회 실패/stale — 오늘 비활성화 건너뜀(오탐 방지): {pos_res}")
        except Exception as e:
            logger.warning(f"보유 종목 조회 실패(예외) — 오늘 비활성화 건너뜀(오탐 방지): {e}")

        today_symbols = {c["symbol"] for c in candidates}
        added = []
        async with db_pool.acquire() as conn:
            # 1) 스캐너가 넣었던 종목 중 오늘 안 뽑혔고 보유중도 아닌 것 → 비활성화.
            # 보유 종목 조회가 실패/stale이면 held_symbols를 신뢰할 수 없으므로 이 블록
            # 전체를 건너뛴다 — 조회 실패를 "보유 중 아님"으로 오판해 실제 보유종목의
            # 일봉 수집을 끊어버리는 사고를 막는다([AT] fix/holdings-daily-collect,
            # 000270/249420 사례).
            deactivated = 0
            # [AT] fix/post-exit-collect: 최근 10거래일 거래 종목도 보호한다(청산 직후 수집 중단 방지).
            # 조회 실패(None)면 비활성화 블록 전체를 건너뛴다.
            recent_symbols = await _recently_traded_symbols(conn) if positions_ok else None
            if positions_ok and recent_symbols is not None:
                old_scanner = await conn.fetch(
                    "SELECT symbol FROM watchlist WHERE is_active=TRUE AND added_by='jarvis_scanner'"
                )
                for r in old_scanner:
                    sym = r["symbol"]
                    if (sym not in today_symbols and sym not in held_symbols
                            and sym not in recent_symbols):
                        await conn.execute(
                            "UPDATE watchlist SET is_active=FALSE, updated_at=NOW() WHERE symbol=$1", sym
                        )
                        deactivated += 1

            # 2) 오늘 뽑은 종목 활성화 (신규는 추가, 기존은 갱신)
            existing_active = {r["symbol"] for r in await conn.fetch(
                "SELECT symbol FROM watchlist WHERE is_active=TRUE"
            )}
            for c in candidates:
                gc = "🌟" if c["golden_cross"] else ""
                rsi_tag = f" RSI{c.get('rsi',50):.0f}"
                mom_tag = f" 5d{c.get('momentum_5d',0):+.1f}%"
                reason = (f"{'골든크로스+' if c['golden_cross'] else ''}"
                          f"거래량{c['vol_ratio']:.1f}배 등락률{c['change']:+.1f}%"
                          f" RSI{c.get('rsi',50):.0f} 모멘텀{c.get('momentum_5d',0):+.1f}%")
                await conn.execute("""
                    INSERT INTO watchlist (symbol, name, added_by, reason, is_active)
                    VALUES ($1, $2, 'jarvis_scanner', $3, TRUE)
                    ON CONFLICT (symbol) DO UPDATE
                    SET is_active=TRUE, added_by='jarvis_scanner', reason=$3, updated_at=NOW()
                """, c["symbol"], c["name"], reason)
                if c["symbol"] not in existing_active:
                    added.append(f"  {gc}{c['name']}({c['symbol']}) {c['close']:,}원 {c['change']:+.1f}%{rsi_tag}{mom_tag}")

        msg = f"🔍 한강뷰매니저 스캔 [{now_kst.strftime('%m/%d %H:%M')}]\n"
        if fallback_notes:
            msg += "\n".join(fallback_notes) + "\n"
        msg += f"총 {len(candidates)}종목 선정 (재선정)"
        if deactivated:
            msg += f" · 기존 {deactivated}종목 해제"
        if held_symbols:
            msg += f" · 보유 {len(held_symbols)}종목 유지"
        if added:
            msg += f"\n신규 {len(added)}종목:\n" + "\n".join(added[:10])
        _surge_line = _fmt_scan_surge_prefiltered()  # [AT] fix/scan-surge-prefilter
        if _surge_line:
            msg += "\n" + _surge_line
            logger.info("🔍 " + _surge_line.replace("\n", " | "))
        _notify_t0 = _time.monotonic()  # [AT] feat/scan-timing
        await _send_telegram(msg, dest="personal")
        logger.info(f"⏱️ [아침스캔] 알림발송 {_time.monotonic()-_notify_t0:.2f}s · "
                    f"종료 — 총 소요 {_time.monotonic()-_scan_t0:.1f}s")
        logger.info(f"✅ 스캐너 완료: {len(candidates)}종목 선정, 신규 {len(added)}, 해제 {deactivated}")

    except Exception as e:
        logger.error(f"Jarvis 스캐너 실패: {e}")


AUTO_ANALYSIS_ENABLED = False  # ML 예측 확률이 동전 던지기 수준이라 비활성화 (기본값)


async def _jarvis_auto_analysis():
    """Jarvis 자동 분석 — 감시 종목 전체 ML 예측 후 텔레그램 리포트"""
    if not AUTO_ANALYSIS_ENABLED:
        return
    try:
        from ml.model import MLModelManager
        manager = MLModelManager(db_pool)

        async with db_pool.acquire() as conn:
            watchlist = await conn.fetch("SELECT symbol, name FROM watchlist WHERE is_active=TRUE")
            symbols = [r["symbol"] for r in watchlist]
            name_map = {r["symbol"]: r["name"] for r in watchlist}

        if not symbols:
            return

        buy_list, sell_list, hold_list = [], [], []

        for symbol in symbols:
            try:
                async with db_pool.acquire() as conn:
                    rows = await conn.fetch(
                        "SELECT * FROM stock_daily_ohlcv WHERE symbol=$1 AND close>0 ORDER BY ts ASC",
                        symbol
                    )
                if len(rows) < 70:
                    continue
                ohlcv = [{"ts": str(r["ts"]), "open": float(r["open"]), "high": float(r["high"]),
                          "low": float(r["low"]), "close": float(r["close"]), "volume": float(r["volume"])}
                         for r in rows]
                result = await manager.predict(symbol, ohlcv)
                if not result.get("success"):
                    continue
                name = name_map.get(symbol, symbol)
                signal = result.get("signal", "HOLD")
                prob = result.get("buy_prob", 0.5)
                if signal == "BUY":
                    buy_list.append(f"  🟢 {name}({symbol}) {prob:.0%}")
                elif signal == "SELL":
                    sell_list.append(f"  🔴 {name}({symbol})")
                else:
                    hold_list.append(name)
            except:
                continue

        # 텔레그램 리포트
        now = datetime.now(timezone(timedelta(hours=9))).strftime("%m/%d %H:%M")
        msg = f"🤖 한강뷰매니저 자동 분석 [{now}]\n"
        msg += f"총 {len(symbols)}종목 분석\n\n"
        if buy_list:
            msg += "📈 매수 신호:\n" + "\n".join(buy_list) + "\n\n"
        if sell_list:
            msg += "📉 매도 신호:\n" + "\n".join(sell_list) + "\n\n"
        msg += f"🟡 관망: {len(hold_list)}종목"

        await _send_telegram(msg, dest="personal")
        logger.info(f"✅ Jarvis 자동 분석 완료: BUY {len(buy_list)}, SELL {len(sell_list)}, HOLD {len(hold_list)}")

    except Exception as e:
        logger.error(f"Jarvis 자동 분석 실패: {e}")


async def _trigger_ohlcv_collect():
    """watchlist 종목에 대한 OHLCV 수집을 data-collector에 트리거"""
    try:
        import aiohttp
        import os
        from datetime import timezone, timedelta
        KST = timezone(timedelta(hours=9))

        if not db_pool:
            return

        async with db_pool.acquire() as conn:
            symbols = [r["symbol"] for r in await conn.fetch(
                "SELECT symbol FROM watchlist WHERE is_active=TRUE"
            )]

        if not symbols:
            return

        # data-collector API 호출 (내부 통신)
        collector_url = os.getenv("COLLECTOR_URL", "http://autotrader.railway.internal:8000")
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session:
                await session.post(f"{collector_url}/api/collect/ohlcv",
                                   json={"symbols": symbols[:50]})  # 최대 50종목
            logger.info(f"📡 OHLCV 수집 트리거: {len(symbols)}종목")
        except Exception:
            # data-collector 연결 실패 시 직접 pykrx로 수집
            logger.info(f"📡 data-collector 미연결 — 직접 수집 스킵 (stock-trader가 처리)")
    except Exception as e:
        logger.warning(f"OHLCV 수집 트리거 실패: {e}")


async def _closing_report_today_profit_line(real_account: dict, valid_today: bool,
                                            today: Optional[date] = None) -> str:
    """마감 결산 채널 블록의 "오늘 수익" 줄 계산.
    기준값은 "직전 거래일(common.protective_rules.prev_trading_day, 주말·휴장일 건너뜀)"의 마감
    balance_snapshot.total_krw 하나뿐이다. 그 날짜 행이 없으면 더 이전 행(이틀 전 등)으로 대신하지
    않는다 — 11/2 스냅샷이 빠진 날 10/30 값과 비교해 두 거래일 치 손익(-75,176원)이 "오늘 수익"으로
    표시된 사고([AT] fix/daily-pnl-baseline). 기준 행이 없으면 오늘 trade_history 실현손익 합계를
    "기준 총자산 없음"과 함께 표시한다. 오늘 날짜 행은 비교 대상이 아니다(15:35 이후 먼저 기록되면
    항상 0이 되므로). 오늘 총자산이 stale/0이면 "집계 시작 전"."""
    if not valid_today or not db_pool:
        return "📅 오늘 수익: 집계 시작 전"
    today = today or datetime.now(KST).date()
    base_date = protective_rules.prev_trading_day(today)
    prev_total = None
    realized = None
    try:
        async with db_pool.acquire() as conn:
            prev_total = await conn.fetchval("""
                SELECT total_krw FROM balance_snapshot
                WHERE bot='stock_trader'
                  AND (ts AT TIME ZONE 'Asia/Seoul')::date = $1
                ORDER BY ts DESC LIMIT 1
            """, base_date)
            if not prev_total or float(prev_total) <= 0:
                prev_total = None
                realized = await conn.fetchval("""
                    SELECT COALESCE(SUM(pnl), 0) FROM trade_history
                    WHERE asset_type='stock' AND side='SELL' AND pnl IS NOT NULL
                      AND (ts AT TIME ZONE 'Asia/Seoul')::date = $1
                """, today)
    except Exception as e:
        logger.warning(f"오늘 수익 비교용 직전 거래일 총자산 조회 실패: {e}")
        return "📅 오늘 수익: 집계 시작 전"
    if prev_total is None:
        logger.warning(f"오늘 수익: 직전 거래일({base_date}) 마감 스냅샷 없음 — 실현손익으로 대체 표시")
        return (f"📅 오늘 수익: 기준 총자산 없음 (직전 거래일 {base_date.strftime('%m/%d')} 스냅샷 미기록) · "
                f"오늘 실현손익 {float(realized or 0):+,.0f}원")
    prev_total = float(prev_total)
    today_eval = float(real_account.get("total_eval", 0) or 0)
    today_profit = today_eval - prev_total
    today_profit_rate = today_profit / prev_total * 100
    return f"📅 오늘 수익 {today_profit:+,.0f}원 ({today_profit_rate:+.2f}%)"


async def _jarvis_closing_report():
    """장 마감 후 오늘 거래 결과 텔레그램 리포트 (실제 KIS 계좌 기준) — 채널 전용
    ([AT] feat/telegram-routing). 본문은 금액 없이 수량·%만 쓰고, 마지막 채널용 블록
    한 곳에서만 원금·오늘 수익·누적 수익·총자산 금액을 보여준다."""
    try:
        from datetime import timezone, timedelta
        from common.telegram import format_fill_lines
        KST = timezone(timedelta(hours=9))
        now_kst = datetime.now(KST)

        if not db_pool:
            return

        async with db_pool.acquire() as conn:
            trades = await conn.fetch("""
                SELECT symbol, side, price, quantity, amount, pnl, strategy, ts
                FROM trade_history
                WHERE DATE(ts AT TIME ZONE 'Asia/Seoul') = $1
                  AND asset_type = 'stock'
                ORDER BY ts DESC
            """, now_kst.date())
            wl_count = await conn.fetchval("SELECT COUNT(*) FROM watchlist WHERE is_active=TRUE")

        # 보유 현황은 추정치가 아닌 실제 KIS 계좌 조회로 (DB 누적 추정은 부정확할 수 있음)
        real_positions = []
        real_account = {}
        pos_success = False
        pos_stale = False
        try:
            pos_res = await get_stock_positions()
            pos_success = bool(pos_res.get("success"))
            pos_stale = bool(pos_res.get("stale"))
            if pos_success:
                real_positions = pos_res.get("data") or []
                real_account = pos_res.get("account") or {}
        except Exception:
            pass
        today_eval = float(real_account.get("total_eval", 0) or 0)
        valid_today = pos_success and not pos_stale and today_eval > 0

        buy_trades = [t for t in trades if t["side"] == "BUY"]
        sell_trades = [t for t in trades if t["side"] == "SELL"]

        msg = f"📊 <b>한강뷰매니저 마감 결산</b> [{now_kst.strftime('%m/%d')}]\n"
        msg += f"{'='*25}\n"

        if not trades:
            msg += "오늘 거래 없음\n"

        # [AT] feat/channel-slim: 개별 체결 알림이 더 이상 채널로 가지 않으므로, 마감 결산
        # (일지)에서 하루 체결을 볼 수 있게 요약 블록을 추가한다. trades는 쿼리에서 ts DESC로
        # 가져왔으므로 reversed()로 시간순(오래된 것부터) 표시 — 6시간 리포트와 같은 공용
        # 포맷(common.telegram.format_fill_lines)을 재사용한다.
        fill_dicts = [
            {"side": t["side"], "name": await _code_to_name(t["symbol"]),
             "price": t["price"], "quantity": t["quantity"], "pnl": t["pnl"]}
            for t in reversed(trades)
        ]
        msg += (f"\n오늘 체결: 매수 {len(buy_trades)}건 / 매도 {len(sell_trades)}건\n"
                + "\n".join(format_fill_lines(fill_dicts, max_trades=10)))

        msg += f"\n📋 감시종목 {wl_count}개 | 실보유 {len(real_positions)}종목"
        if real_positions:
            # 전부 표시(과거엔 8개로 잘려 종목이 안 보이는 문제가 있었다)
            hold_list = "\n".join(
                f"  · {p.get('name') or p.get('symbol')} {p.get('qty')}주 ({p.get('pnl_rate', 0):+.1f}%)"
                for p in real_positions)
            msg += f"\n{hold_list}"

        today_profit_line = await _closing_report_today_profit_line(real_account, valid_today)
        if valid_today:
            cum_pnl = real_account.get("total_pnl", 0)
            cum_pnl_rate = real_account.get("total_pnl_rate", 0)
            cum_line = f"📈 누적 수익 {cum_pnl:+,.0f}원 ({cum_pnl_rate:+.2f}%)"
            total_asset_line = f"💰 총자산 {today_eval:,.0f}원"
        else:
            cum_line = "📈 누적 수익: 조회 실패"
            total_asset_line = "💰 총자산: 조회 실패"

        msg += (
            f"\n{'─'*13}\n"
            f"💼 원금 {config.INITIAL_SEED_KRW:,.0f}원\n"
            f"{today_profit_line}\n"
            f"{cum_line}\n"
            f"{total_asset_line}"
        )

        await _send_telegram(msg, dest="channel")
        logger.info("✅ Jarvis 마감 리포트 전송 완료")

    except Exception as e:
        logger.error(f"Jarvis 마감 리포트 실패: {e}")


async def _get_jarvis_knowledge(limit: int = 5) -> str:
    """학습 지식 — learning_rules 우선, 없으면 jarvis_notes (learning.curator 이관)"""
    return await _curator_get_jarvis_knowledge(limit=limit, pool=db_pool)


async def _get_position_management_principles(limit: int = 10) -> str:
    """보유중 종목 추가매수(물타기) 원칙 — jarvis_notes category='position_management'
    (learning.curator 이관, 신규 진입 원칙(_get_jarvis_knowledge)과는 별도 관리)"""
    return await _curator_get_position_management_principles(limit=limit, pool=db_pool)


_extract_youtube_id = _collector_extract_youtube_id
_fetch_learning_text = _collector_fetch_learning_text


async def _web_research_stock(query: str, symbol: str = "", name: str = "", aux: bool = False) -> str:
    """시스템 미등록 종목/기업 질문 → Gemini + Google 검색으로 웹 조사 후 요약 답변
    aux=True(채팅 보조용): '날짜 | 출처 | 내용' 줄만 골라 "ℹ️ 웹 정보(검증 안 됨)" 소제목 아래에 돌려준다.
    조건에 맞는 줄이 없거나 실패하면 빈 문자열(실패 문구도 답변에 섞지 않는다)."""
    key = os.getenv("GEMINI_API_KEY", "") or config.GEMINI_API_KEY
    if not key:
        return "" if aux else "❌ 웹 검색 기능을 쓰려면 GEMINI_API_KEY 설정이 필요해요."
    subject = name or query
    if aux:
        prompt = f"""'{subject}' 한국 상장 종목의 최근 뉴스·공시를 검색해라.
각 항목은 반드시 한 줄에 정확히 이 형식으로만 쓴다: YYYY-MM-DD | 출처명 | 내용 한 문장
- 날짜와 출처를 확인할 수 없는 내용은 쓰지 마라. 주가·등락률·거래량 같은 시세 숫자는 쓰지 마라.
- 최대 5줄. 다른 문장·머리말·맺음말은 쓰지 마라. 확인되는 항목이 없으면 아무것도 쓰지 마라."""
    else:
        prompt = f"""'{subject}' 이 한국 상장(또는 예정) 기업/종목에 대해 최신 정보를 검색해서 알려줘.
포함할 내용: 어떤 회사인지(사업), 최근 주요 뉴스나 공시(있으면 날짜 포함), 최근 주가 동향(알 수 있으면).
모르는 내용은 추측하지 말고 "확인 안 됨"이라고 써라. 5~8문장, 한국어 존댓말로 자연스럽게 작성."""
    body = {"contents": [{"parts": [{"text": prompt}]}],
            "tools": [{"google_search": {}}]}
    try:
        async with _aiohttp.ClientSession() as sess:
            r = await sess.post(
                "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent",
                params={"key": key}, json=body, timeout=_aiohttp.ClientTimeout(total=30))
            data = await r.json()
        text = data["candidates"][0]["content"]["parts"][0]["text"]
        if aux:
            return _snap.format_web_info(_snap.filter_web_items(text))
        return f"🔎 웹 조사: {subject}\n\n{text}\n\n(참고: 실시간 시세·매매 판단용이 아닌 일반 정보입니다)"
    except Exception as e:
        if aux:
            logger.debug(f"보조 웹 조사 실패(생략): {e}")
            return ""
        return f"❌ 웹 조사 실패: {str(e)[:120]}"


_gemini_watch_youtube = _collector_gemini_watch_youtube

async def _learn_from_url(url: str, hint: str = "") -> str:
    """URL 학습: 자막/본문 원문 전문 영구 보존 및 원칙 추출 (learning.collector 이관)"""
    return await _collector_learn_from_url(url, hint=hint, pool=db_pool, ask_llm_fn=_ask_openwebui)


async def _get_jarvis_lessons(limit: int = 5) -> str:
    """최근 복기 교훈 로드 (아침 작전 수립·능동제안·주간예습·매도판단·매수판단 컨텍스트 공용).
    PM이 is_active=FALSE로 끈 교훈(편향 유도 등)이 다시 섞여 들어가지 않도록
    is_active=TRUE만 읽는다([AT] fix/lesson-hygiene — 10/2 공격 유도 교훈 10건을 꺼도
    최신 3개가 계속 프롬프트에 들어가던 문제)."""
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT content FROM jarvis_notes WHERE category='lesson' AND is_active=TRUE "
                "ORDER BY created_at DESC LIMIT $1",
                limit)
        return "\n".join(f"- {r['content']}" for r in rows) if rows else "(아직 없음)"
    except Exception:
        return "(로드 실패)"


def _strip_internal_ids(text: str) -> str:
    """'오늘의 작전' 프롬프트에만 쓰는 지역 정제 — 지시사항((#29))·지식(K83, R12) 앞에 붙는
    내부 관리번호를 지워 AI가 사람이 못 알아듣는 번호를 작전 문장에 그대로 베끼지 않게 한다.
    directive_handler/curator 쪽 원본 포맷(#id, K{id}, R{id})은 지시 취소·원칙 통계 파싱에
    쓰이므로 그대로 두고, 여기서는 이 함수가 받은 텍스트에서만 걷어낸다([AT] fix/daily-plan-facts)."""
    import re as _re
    text = _re.sub(r"^-\s*\(#\d+\)\s*", "- ", text, flags=_re.MULTILINE)
    text = _re.sub(r"^-\s*[KR]\d+\s+", "- ", text, flags=_re.MULTILINE)
    return text


async def _get_active_stop_loss_display() -> str:
    """알림·AI 프롬프트 문구용 손절선 표시값("-5%" 형태). strategy_config(bot='stock_trader')
    활성 전략의 stop_loss를 그대로 쓰고, 조회 실패/활성 전략 없음이면 참고용 폴백
    (position_sizing.DEFAULT_STOP_LOSS_PCT)을 쓴다([AT] fix/stoploss-text-from-config)."""
    from common import position_sizing
    stop_loss = -position_sizing.DEFAULT_STOP_LOSS_PCT
    try:
        async with db_pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT params FROM strategy_config
                WHERE bot='stock_trader' AND is_active=TRUE LIMIT 1
            """)
            if row and row.get("params"):
                params = row["params"]
                if isinstance(params, str):
                    params = json.loads(params)
                if isinstance(params, dict) and "stop_loss" in params:
                    stop_loss = float(params["stop_loss"])
    except Exception as e:
        logger.warning(f"손절선 표시값 조회 실패(폴백 사용): {e}")
    return f"{stop_loss:+.0f}%"


# ── 대시보드 보유 카드 손절·익절 문구(표시 전용, [AT] fix/dashboard-stoploss-label) ──────────
# 아래 두 값은 매매 판정에 쓰이지 않는 "표시용 사본"이다. 실제 기준은 stock_trader/main.py의
# StockTrader.classify_exit_band(+10% 이상 = HALF_LOCK_TRAIL)와 StockTrader.TRAILING_STOP_PCT이며,
# 값이 어긋나면 tests/test_exit_rule_display.py가 실패한다. 매매 로직은 여기서 바뀌지 않는다.
_EXIT_DISPLAY_TRAIL_START_PCT = 10
_EXIT_DISPLAY_TRAIL_DROP_PCT = 3
_EXIT_DISPLAY_UNAVAILABLE = "설정 확인 불가"
# 고정% 익절이 없고 신호(exit)로 매도하는 전략(check_take_profit == False)
_EXIT_DISPLAY_SIGNAL_SELL = ("RSI반등", "볼린저밴드")


def _build_exit_rule_display(strategies) -> dict:
    """활성 전략 목록 [(name, params)] -> 보유 카드용 손절·익절 문구(순수 함수, DB 접근 없음).
    손절은 position_sizing.resolve_stop_loss_pct 안전 범위(2~15%) 안의 값만 그대로 쓰고, 키 없음·
    비숫자·범위 밖·활성 전략 없음이면 거짓 숫자를 넣지 않고 "설정 확인 불가"로 표시한다."""
    from common import position_sizing
    trail = (f"보유 수익 +{_EXIT_DISPLAY_TRAIL_START_PCT}% 이상 시 "
             f"고점 대비 -{_EXIT_DISPLAY_TRAIL_DROP_PCT}%p 트레일링")
    stops = []
    ma_tp = None
    signal_names = []
    stop_ok = bool(strategies)
    tp_ok = True
    for name, params in strategies or []:
        params = params if isinstance(params, dict) else {}
        raw = params.get("stop_loss")
        if raw is None:
            stop_ok = False
        else:
            pct, ok = position_sizing.resolve_stop_loss_pct(raw)
            if ok:
                stops.append(pct)
            else:
                stop_ok = False
        if name == "MA크로스":
            try:
                ma_tp = float(params.get("take_profit", 5))  # 키 없으면 build_strategy 기본값 5
            except (TypeError, ValueError):
                tp_ok = False
        elif name in _EXIT_DISPLAY_SIGNAL_SELL:
            signal_names.append(name)
    if stop_ok and stops:
        lo, hi = min(stops), max(stops)
        stop_txt = f"손절 -{lo:g}%" if lo == hi else f"손절 -{lo:g}%~-{hi:g}%"
        stop_txt += " (전략 설정)"
    else:
        stop_txt = f"손절 {_EXIT_DISPLAY_UNAVAILABLE}"
    tp_parts = []
    if ma_tp is not None and tp_ok:
        tp_parts.append(f"MA크로스 +{ma_tp:g}%")
    if signal_names:
        tp_parts.append("·".join(signal_names) + " 신호 매도")
    if not tp_ok:
        tp_txt = f"익절 {_EXIT_DISPLAY_UNAVAILABLE}"
    elif tp_parts:
        tp_txt = "익절 " + ", ".join(tp_parts)
    elif not strategies:
        tp_txt = f"익절 {_EXIT_DISPLAY_UNAVAILABLE}"
    else:
        tp_txt = ""
    text = " · ".join(x for x in (stop_txt, tp_txt, trail) if x)
    return {"success": True, "text": text, "stop_loss_ok": bool(stop_ok and stops)}


async def _get_exit_rule_display_raw() -> dict:
    """strategy_config(bot='stock_trader') 활성 전략을 읽기 전용으로 조회해 문구를 만든다.
    조회 실패는 폴백 숫자 없이 "설정 확인 불가" 문구로 응답한다."""
    strategies = []
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT name, params FROM strategy_config WHERE bot='stock_trader' AND is_active=TRUE")
        for r in rows:
            params = r["params"]
            if isinstance(params, str):
                params = json.loads(params)
            strategies.append((r["name"], params))
    except Exception as e:
        logger.warning(f"보유 카드 손절·익절 문구 조회 실패(설정 확인 불가로 표시): {e}")
        strategies = []
    return _build_exit_rule_display(strategies)


@app.get("/api/strategy/exit-rule-display")
async def get_exit_rule_display():
    return await _get_exit_rule_display_raw()


async def _jarvis_daily_plan_current_state() -> str:
    """'오늘의 작전' 프롬프트에 주입할 [현재 상태] 블록 — 보유 종목수/한도/현금/종목당 매수 상한.
    조회에 실패한 항목은 '확인 불가'로 표시한다(지어내지 않음). 10/2 실측 문제(보유 10종목이
    한도 9를 넘었는데도 "예수금 여력 충분"·"신규 진입 1순위" 식으로 작전이 사실과 반대로
    단정했던 것)를 막기 위해 코드가 계산한 값만 넘긴다([AT] fix/daily-plan-facts)."""
    held_txt = "확인 불가"
    cash_txt = "확인 불가"
    cap_txt = "확인 불가"
    gate_txt = ""

    held_count = None
    equity = None
    try:
        pos_res = await get_stock_positions()
        if pos_res.get("success"):
            held_count = len(pos_res.get("data") or [])
            account = pos_res.get("account") or {}
            cash_val = account.get("cash")
            if cash_val is not None:
                cash_txt = f"{int(cash_val):,}원"
            equity = account.get("total_eval")
    except Exception as e:
        logger.warning(f"작전 수립: 보유/예수금 조회 실패: {e}")

    # execution_guard._get_max_positions()는 실패 시 안전한 기본값(5)을 반환해 실매매
    # 차단 로직에는 맞지만, 여기서는 "조회 실패=확인 불가"를 구분해야 해서 같은 쿼리를
    # 별도로 수행한다(실패 시 기본값을 끼워 넣지 않음).
    max_positions = None
    try:
        async with db_pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT params FROM strategy_config
                WHERE bot='stock_trader' AND is_active=TRUE LIMIT 1
            """)
            if row and row.get("params"):
                params = row["params"]
                if isinstance(params, str):
                    params = json.loads(params)
                if isinstance(params, dict) and "max_positions" in params:
                    max_positions = int(params["max_positions"])
    except Exception as e:
        logger.warning(f"작전 수립: max_positions 조회 실패: {e}")

    if held_count is not None and max_positions is not None:
        held_txt = f"{held_count}/{max_positions}"
        if held_count >= max_positions:
            gate_txt = "\n- 신규 매수 불가(한도 도달 — 기존 종목 매도로 자리가 나야 가능)"

    if equity and equity > 0:
        from common import position_sizing
        base_amount = position_sizing.compute_base_amount(
            float(equity), position_sizing.DEFAULT_STOP_LOSS_PCT, config.RISK_PER_TRADE_PCT)
        if base_amount > 0:
            cap_txt = (f"{base_amount:,.0f}원 이하 "
                       f"(자산×{config.RISK_PER_TRADE_PCT}%÷손절률, 변동성에 따라 더 낮아질 수 있음)")

    return (f"[현재 상태 — 금액·비율·한도 판단은 이 블록이 항상 우선]\n"
            f"- 보유 종목수/한도: {held_txt}{gate_txt}\n"
            f"- 현금(예수금): {cash_txt}\n"
            f"- 종목당 매수 상한(기본): {cap_txt}")


async def _jarvis_daily_plan():
    """아침 작전 수립 → Redis 캐시 (장중 빠른 판단의 컨텍스트 1장)"""
    try:
        from common.telegram import CHANNEL_SLIM
        async with db_pool.acquire() as conn:
            wl = await conn.fetch(
                "SELECT symbol, name, reason FROM watchlist WHERE is_active=TRUE LIMIT 20")
        wl_txt = "\n".join(f"- {r['name']}({r['symbol']}): {r['reason'] or ''}" for r in wl) or "(없음)"
        lessons = await _get_jarvis_lessons()
        knowledge = _strip_internal_ids(await _get_jarvis_knowledge(5))
        directives_txt = _strip_internal_ids(await _get_active_directives())
        current_state = await _jarvis_daily_plan_current_state()
        weekly_plan = ""
        try:
            wp = await redis_client.get("jarvis:weekly_plan")
            weekly_plan = (wp if isinstance(wp, str) else (wp or b"").decode())[:600]
        except Exception:
            pass
        now_str = datetime.now(KST).strftime("%m/%d")

        prompt = f"""너는 한국 주식 단타 전문 트레이더다. 오늘({now_str}) 장중 매매 작전을 수립하라.

{current_state}

[오늘의 감시종목]
{wl_txt}

[최근 복기 교훈]
{lessons}

[학습한 매매 원칙]
{knowledge or '(없음)'}

[주말 예습 — 다음주 작전 초안]
{weekly_plan or '(없음)'}

[주인 지시사항 — 작전에 반드시 반영]
{directives_txt or '(없음)'}


[매매 규칙 — 반드시 준수]
- 금액·비율·한도 규칙은 [현재 상태]가 항상 우선이며 지시사항과 충돌하면 [현재 상태]를 따른다. 확률(%) 수치를 근거로 쓰지 말고 종목을 '진입 1순위'로 단정하지 말라(현재 상태에서 신규 매수가 불가하면 우선 종목은 '관찰'로만 표기)
- 재매수 금지: 손절한 종목은 5일간 재매수 불가(2회 손절 시 14일). 단, 손절가 +5% 위 신호는 추세전환으로 허용
- 당일 2회 손절 발생 시 그날 신규 매수 전면 중단
- 신호 등급: 강한 복합 신호(골든크로스+거래량급증+수급양호)는 스윙 관점 허용, 약한 신호는 단타로 짧게
- 하락장(코스피 -1.5%↓)에서는 강한 신호만 매수

아래 형식으로 500자 이내 '오늘의 작전'을 작성하라. 장중 매수/매도 판단 시 이 작전만 보고 즉시 결정한다.
1. 시장 스탠스: (공격/중립/보수 중 하나와 한줄 이유)
2. 우선 종목: (감시종목 중 주목할 2~3개와 이유 한줄씩)
3. 회피 조건: (오늘 매수를 피할 상황)
4. 리스크 한도: (연속 손절 시 대응)"""

        plan = await _ask_openwebui(prompt, session_id="daily_plan")
        if plan and not plan.startswith("❌"):
            await redis_client.setex("jarvis:daily_plan", 60 * 60 * 12, plan)
            logger.info("🧭 오늘의 작전 캐시 완료")
            await _send_telegram(f"🧭 한강뷰매니저 오늘의 작전 [{now_str}]\n{plan[:900]}",
                                  dest="personal" if CHANNEL_SLIM else "channel")
        else:
            logger.warning(f"작전 수립 실패(AI 응답 불가): {str(plan)[:100]}")
    except Exception as e:
        logger.error(f"작전 수립 오류: {e}")


# 매수 적중/SKIP 기회놓침 판정 기준 — 상승폭 조건과 무관하게 모든 판정에서 동일한 폭을 쓴다
# (_score_journal/_jarvis_weekend_study_report/_training_summary_raw 공통, [AT] feat/scoring-improvement.
# 이전엔 EXECUTE 0.5% vs SKIP 1.0%로 서로 달랐다)
SCORE_HIT_THRESHOLD_PCT = 0.5

# STARK 자체 판단(EXECUTE/EXECUTE_SMALL) 외에 사람이 개입한 매수 판단 — 채팅 직접 지시(MANUAL),
# 능동 제안 승인(ADVICE_APPROVED), 매수 제안 승인(PROPOSE_APPROVED). 채점에선 EXECUTE와 같은
# 기준으로 포함하되 요약에서 STARK 판단과 분리해 표시한다([AT] feat/scoring-improvement)
_HUMAN_BUY_DECISIONS = (
    "MANUAL", "MANUAL_UNCERTAIN_FILLED",
    "ADVICE_APPROVED", "ADVICE_APPROVED_UNCERTAIN_FILLED",
    "PROPOSE_APPROVED", "PROPOSE_APPROVED_UNCERTAIN_FILLED",
)
_STARK_BUY_DECISIONS = ("EXECUTE", "EXECUTE_SMALL")
_ACTIONED_DECISIONS = _STARK_BUY_DECISIONS + _HUMAN_BUY_DECISIONS


def _journal_row_rank(row) -> int:
    """종목·날짜별 대표 판단 선정용 우선순위 — 실제 행동(매수 체결/승인)이 있었던 판단을
    SKIP보다 우선한다([AT] feat/scoring-improvement)."""
    return 1 if row["jarvis_decision"] in _ACTIONED_DECISIONS else 0


async def _score_journal() -> str:
    """오늘의 판단(SKIP/EXECUTE/사람 개입 매수)을 당일 종가로 채점 → 요약 반환.

    eval_at IS NULL인 행은 날짜를 오늘로만 제한하지 않고 최근 3일까지 포함한다 — KIS
    종가 조회가 실패(속도제한 등)해 그날 채점을 못 받은 행이 다음 채점 실행 때 다시
    시도되게 하기 위함([AT] fix/score-close-lookup). 과거 행도 조회 시점의 현재가로
    채점되므로 당일 종가 대비로는 근사치이지만, 영구히 채점 불가 상태로 남는 것보다
    낫다."""
    try:
        from common.telegram import CHANNEL_SLIM
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT id, symbol, name, action, jarvis_decision, price, principles
                FROM trade_journal
                WHERE DATE(ts AT TIME ZONE 'Asia/Seoul') >= (NOW() AT TIME ZONE 'Asia/Seoul')::date - INTERVAL '3 day'
                  AND bot='stock_trader' AND eval_at IS NULL AND price > 0
                  AND jarvis_decision IS DISTINCT FROM 'RULE_EXIT_SELL'
                ORDER BY ts ASC
            """)
        if not rows:
            # 오늘 판단 자체가 0건인지 확인 → 침묵 대신 명시 보고
            async with db_pool.acquire() as conn:
                total_today = await conn.fetchval("""
                    SELECT COUNT(*) FROM trade_journal
                    WHERE DATE(ts AT TIME ZONE 'Asia/Seoul') = (NOW() AT TIME ZONE 'Asia/Seoul')::date
                      AND bot='stock_trader'
                      AND jarvis_decision IS DISTINCT FROM 'RULE_EXIT_SELL'""")
            if not total_today:
                await _send_telegram("📝 오늘 판단 채점: 기록 0건\n(전략 신호 미발생 — 매수 시도 자체가 없었음)",
                                      dest="personal" if CHANNEL_SLIM else "channel")
            return ""
        token = await get_kis_token()
        if not token:
            return ""
        import ssl as _ssl
        _c = _ssl.create_default_context(); _c.check_hostname = False; _c.verify_mode = _ssl.CERT_NONE
        scored = {"exec_hit": 0, "exec_miss": 0, "skip_good": 0, "skip_missed": 0,
                  "human_hit": 0, "human_miss": 0}
        lines = []
        sym_names = {}
        for r in rows:
            sym_names.setdefault(r["symbol"], r["name"] or r["symbol"])
        failed_syms = []
        async with _aiohttp.ClientSession(connector=_aiohttp.TCPConnector(ssl=_c)) as sess:
            # 종목별 종가 1회 조회 — KIS 속도제한(EGW00201, "초당 거래건수 초과") 응답은
            # _kis_quote_get이 자동으로 감지해 0.7초 후 최대 2회 재시도한다. 기존엔 이 재시도가
            # 없어 속도제한에 걸린 종목이 조용히 close=0으로 빠지고 영구히 채점되지 않았다
            # ([AT] fix/score-close-lookup).
            closes = {}
            for sym in {r["symbol"] for r in rows}:
                try:
                    data = await _kis_quote_get(
                        sess, config.kis_base_url, token,
                        "/uapi/domestic-stock/v1/quotations/inquire-price", "FHKST01010100",
                        {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": sym}, sym, "채점 종가")
                    o = data.get("output") or {}
                    closes[sym] = int(o.get("stck_prpr", 0) or 0)
                except Exception as e:
                    closes[sym] = 0
                    logger.warning(
                        f"판단 채점: 종가 조회 예외 [{sym}/{sym_names.get(sym, sym)}]: "
                        f"{_scrub_kis_msg(e)[:120]}")
                if closes[sym] <= 0:
                    failed_syms.append(sym)
                await asyncio.sleep(0.3)
            if failed_syms:
                logger.warning(
                    "판단 채점: 종가 조회 실패 %d건 - %s", len(failed_syms),
                    ", ".join(f"{s}({sym_names.get(s, s)})" for s in failed_syms))
        async with db_pool.acquire() as conn:
            # 종가 평가(eval_price/eval_pnl_rate)는 오늘 기록된 모든 판단 행에 매긴다 — 중복
            # 판단이라도 각 행은 다시 채점 대상(eval_at IS NULL)에 걸리지 않도록 전부 갱신해야
            # 한다([AT] feat/scoring-improvement).
            for r in rows:
                close = closes.get(r["symbol"], 0)
                if close <= 0:
                    continue
                rate = (close - float(r["price"])) / float(r["price"]) * 100
                await conn.execute("""
                    UPDATE trade_journal SET eval_price=$1, eval_pnl_rate=$2, eval_at=NOW()
                    WHERE id=$3
                """, float(close), round(rate, 2), r["id"])

            # 종목·날짜별 1건으로 집계 — 같은 종목이 하루에 여러 번 판단되면(장중 반복 스캔)
            # 채점 요약이 중복으로 쌓이는 문제 방지. 실제 행동(매수 체결/승인)이 있었던 판단을
            # SKIP보다 우선하고, 동일 우선순위면 ORDER BY ts ASC로 가장 늦게 기록된 판단이
            # 그 종목의 대표값이 된다([AT] feat/scoring-improvement).
            best_by_symbol = {}
            for r in rows:
                if closes.get(r["symbol"], 0) <= 0:
                    continue
                # 지연 추가체결 증분 행은 원 체결 판단의 일부라 대표 판단에서 뺀다(위 eval 갱신은 이미 끝남)
                # ([AT] fix/late-fill-journal-and-finalize-guard)
                if r["jarvis_decision"] == LATE_FILL_JOURNAL_DECISION:
                    continue
                sym = r["symbol"]
                cur = best_by_symbol.get(sym)
                if cur is None or _journal_row_rank(r) >= _journal_row_rank(cur):
                    best_by_symbol[sym] = r

            for r in best_by_symbol.values():
                close = closes[r["symbol"]]
                rate = (close - float(r["price"])) / float(r["price"]) * 100
                dec = r["jarvis_decision"]
                nm = r["name"] or r["symbol"]
                good = None
                if dec in _STARK_BUY_DECISIONS and r["action"] == "buy":
                    if rate >= SCORE_HIT_THRESHOLD_PCT: scored["exec_hit"] += 1; tag = "✅적중"; good = True
                    else: scored["exec_miss"] += 1; tag = "❌빗나감"; good = False
                    lines.append(f"매수 {nm}: 신호가 대비 {rate:+.1f}% {tag}")
                elif dec in _HUMAN_BUY_DECISIONS and r["action"] == "buy":
                    if rate >= SCORE_HIT_THRESHOLD_PCT: scored["human_hit"] += 1; tag = "✅적중"; good = True
                    else: scored["human_miss"] += 1; tag = "❌빗나감"; good = False
                    lines.append(f"매수(개입) {nm}: 신호가 대비 {rate:+.1f}% {tag}")
                elif dec == "SKIP" and r["action"] == "buy":
                    if rate >= SCORE_HIT_THRESHOLD_PCT: scored["skip_missed"] += 1; tag = "⚠️기회놓침"; good = False
                    else: scored["skip_good"] += 1; tag = "✅잘거름"; good = True
                    lines.append(f"SKIP {nm}: 이후 {rate:+.1f}% {tag}")
                # 원칙별 성과 누적. K(jarvis_notes.id)는 양수, R(learning_rules.rule_id)는
                # 음수로 principle_stats.principle_id에 저장해 같은 정수 컬럼 안에서 두
                # 테이블의 id가 충돌하지 않게 한다 — jarvis_notes.id는 SERIAL(항상 1 이상)
                # 이라 음수는 그 공간과 절대 겹치지 않고, learning/curator.py의
                # "JOIN jarvis_notes n ON n.id = ps.principle_id" 조회도 이 덕분에 R 항목을
                # 자동으로 걸러낸다(코드 수정 없이 안정화 기간 중 격리됨, [AT]
                # fix/principle-stats-rid).
                try:
                    import re as _pr_re
                    pr = (r.get("principles") if hasattr(r, "get") else r["principles"]) or ""
                    for tok in [x.strip() for x in pr.split(",") if x.strip()]:
                        m_pr = _pr_re.fullmatch(r"([KR])(\d+)", tok)
                        if not m_pr:
                            continue
                        kind, num = m_pr.group(1), int(m_pr.group(2))
                        stat_id = num if kind == "K" else -num
                        await conn.execute("""
                            INSERT INTO principle_stats (principle_id, applied, hits, updated_at)
                            VALUES ($1, 1, $2, NOW())
                            ON CONFLICT (principle_id) DO UPDATE
                            SET applied = principle_stats.applied + 1,
                                hits = principle_stats.hits + $2, updated_at = NOW()""",
                            stat_id, 1 if good else 0)
                except Exception:
                    pass
        total = sum(scored.values())
        failed_label = (
            f"⚠️ 채점 불가 {len(failed_syms)}건({', '.join(sym_names.get(s, s) for s in failed_syms)})\n"
            if failed_syms else "")
        if total == 0:
            if not failed_label:
                return ""
            # 채점된 판단은 없지만 종가 조회 실패가 있었던 경우 — 침묵 대신 명시 보고
            # ([AT] fix/score-close-lookup)
            summary = f"📝 오늘 판단 채점\n{failed_label}(종가 조회 실패로 채점 가능한 판단 없음)"
            await _send_telegram(summary, dest="personal" if CHANNEL_SLIM else "channel")
            logger.info("📝 판단 채점 완료: 0건 (채점 불가 %d건)", len(failed_syms))
            return summary
        human_total = scored["human_hit"] + scored["human_miss"]
        summary = (f"📝 오늘 판단 채점 ({total}건)\n"
                   f"[STARK 자체 판단]\n"
                   f"매수 적중 {scored['exec_hit']} / 빗나감 {scored['exec_miss']}\n"
                   f"SKIP 잘거름 {scored['skip_good']} / 기회놓침 {scored['skip_missed']}\n"
                   + (f"[사람 개입 매수]\n적중 {scored['human_hit']} / 빗나감 {scored['human_miss']}\n"
                      if human_total else "")
                   + failed_label
                   + "\n".join(lines[:8]))
        try:
            await redis_client.setex("jarvis:score_today", 3600 * 6, summary)
        except Exception:
            pass
        await _send_telegram(summary, dest="personal" if CHANNEL_SLIM else "channel")
        logger.info("📝 판단 채점 완료: %s건", total)
        return summary
    except Exception as e:
        logger.error(f"판단 채점 오류: {e}")
        return ""


async def _score_then_review():
    """마감 후: 채점 → 복기 (채점 결과를 복기에 반영)"""
    await _score_journal()
    await _jarvis_evening_review()


# 야간 복기(_jarvis_evening_review)·주간 복습(_jarvis_weekly_review)이 AI가 쓴 문장을
# jarvis_notes(lesson)에 자동 저장하는 동작을 끈다(기본값, [AT] fix/lesson-hygiene).
# 판단 채점 자체가 SKIP 기준(+1%)과 매수 기준(+0.5%)이 비대칭이라 "기회 놓침을 최소화하라"는
# 취지의 편향된 교훈이 매일 재생성됐다(10/2 PM이 교훈 10건을 is_active=FALSE로 꺼도 다음 날
# 같은 취지가 다시 저장되는 순환). [AT] feat/scoring-improvement에서 두 기준을
# SCORE_HIT_THRESHOLD_PCT(0.5%)로 통일해 비대칭 자체는 해소했지만, 자동저장 재활성화는
# 별도 PM 판단이 필요해 플래그는 그대로 False로 둔다. 복기 텔레그램 메시지 전송은 그대로
# 유지하고 DB 저장만 건너뛴다 — 켜면(True) 기존 동작 그대로 저장된다.
LESSON_AUTOSAVE_ENABLED = False


async def _jarvis_evening_review(target_date=None):
    """저녁 복기 → 교훈 저장 (target_date 미지정 시 오늘)"""
    try:
        from common.telegram import CHANNEL_SLIM
        today = target_date or datetime.now(KST).date()
        async with db_pool.acquire() as conn:
            trades = await conn.fetch("""
                SELECT symbol, side, amount, pnl, strategy
                FROM trade_history
                WHERE bot='stock_trader'
                  AND DATE(ts AT TIME ZONE 'Asia/Seoul') = $1
                ORDER BY ts""", today)
        # 판단 기록 (SKIP 포함) — 체결 없는 날도 교훈의 재료
        async with db_pool.acquire() as conn:
            jdg = await conn.fetch("""
                SELECT symbol, name, jarvis_decision, eval_pnl_rate
                FROM trade_journal
                WHERE bot='stock_trader'
                  AND jarvis_decision IS DISTINCT FROM 'RULE_EXIT_SELL'
                  AND DATE(ts AT TIME ZONE 'Asia/Seoul') = $1
                ORDER BY ts""", today)
        if not trades and not jdg:
            logger.info("🌙 복기: 오늘 매매·판단 모두 없음 — 스킵")
            return
        j_txt = "\n".join(
            f"- {r['jarvis_decision']} {r['name'] or r['symbol']}"
            + (f" (이후 {float(r['eval_pnl_rate']):+.1f}%)" if r['eval_pnl_rate'] is not None else "")
            for r in jdg[:20]) or "(판단 없음)"
        t_txt = "\n".join(
            f"- {t['side']} {await _code_to_name(t['symbol'])} {float(t['amount']):,.0f}원"
            + (f" 손익 {float(t['pnl'] or 0):+,.0f}원" if t['pnl'] is not None else "")
            + f" ({t['strategy']})" for t in trades) if trades else ""
        total_pnl = sum(float(t['pnl'] or 0) for t in trades) if trades else 0
        plan = ""
        try:
            cached = await redis_client.get("jarvis:daily_plan")
            plan = (cached if isinstance(cached, str) else (cached or b"").decode())[:500]
        except Exception:
            pass

        score_txt = ""
        try:
            sc = await redis_client.get("jarvis:score_today")
            score_txt = sc if isinstance(sc, str) else (sc or b"").decode()
        except Exception:
            pass

        prompt = f"""너는 한국 주식 단타 트레이더다. 오늘 매매를 복기하라.

[아침 작전]
{plan or '(없음)'}

[오늘 매매 기록] (총 손익 {total_pnl:+,.0f}원)
{t_txt or '(체결 없음)'}

[오늘 판단 기록 — SKIP 포함]
{j_txt}

[오늘 판단 채점표]
{score_txt or '(채점 없음)'}

내일 매매에 반영할 핵심 교훈을 딱 1~2줄로 작성하라. 형식: "교훈: ..." """

        review = await _ask_openwebui(prompt, session_id="daily_plan")
        if review and not review.startswith("❌"):
            lesson = review.strip()
            # '교훈:' 포함 줄 우선 추출
            for line in lesson.split("\n"):
                if "교훈" in line:
                    lesson = line.strip()
                    break
            lesson = lesson[:300]
            if LESSON_AUTOSAVE_ENABLED:
                async with db_pool.acquire() as conn:
                    await conn.execute(
                        "INSERT INTO jarvis_notes (category, content) VALUES ('lesson', $1)", lesson)
                logger.info("🌙 복기 교훈 저장 완료")
            await _send_telegram(f"🌙 한강뷰매니저 복기\n{lesson}",
                                  dest="personal" if CHANNEL_SLIM else "channel")
    except Exception as e:
        logger.error(f"복기 오류: {e}")


async def _jarvis_weekend_study_report():
    """주말(토·일) 21:00 학습보고: 주간복습·지식정리·(일요일)예습 결과 종합 → 텔레그램"""
    try:
        now = datetime.now(KST)
        today = now.date()
        is_sun = now.weekday() == 6
        async with db_pool.acquire() as conn:
            # 이번 주 판단 통계 (월~금)
            wk = await conn.fetchrow("""
                SELECT COUNT(*) AS total,
                       COUNT(*) FILTER (WHERE jarvis_decision IN ('EXECUTE','EXECUTE_SMALL')) AS ex,
                       COUNT(*) FILTER (WHERE jarvis_decision='SKIP') AS sk,
                       COUNT(*) FILTER (WHERE jarvis_decision='SKIP' AND eval_pnl_rate >= $1) AS missed,
                       COUNT(*) FILTER (WHERE jarvis_decision='SKIP' AND eval_pnl_rate IS NOT NULL AND eval_pnl_rate < $1) AS good_skip
                FROM trade_journal
                WHERE bot='stock_trader' AND ts > NOW() - INTERVAL '7 days'
                  AND jarvis_decision IS DISTINCT FROM 'RULE_EXIT_SELL'""", SCORE_HIT_THRESHOLD_PCT)
            # 반복 SKIP-상승 종목 상위 (1회성 SKIP은 "반복"이 아니므로 제외)
            miss_rows = await conn.fetch("""
                SELECT COALESCE(name, symbol) AS nm, COUNT(*) AS n, AVG(eval_pnl_rate) AS avg_r
                FROM trade_journal
                WHERE bot='stock_trader' AND ts > NOW() - INTERVAL '7 days'
                  AND jarvis_decision='SKIP' AND eval_pnl_rate >= $1
                GROUP BY COALESCE(name, symbol) HAVING COUNT(*) >= 2 ORDER BY n DESC LIMIT 3""", SCORE_HIT_THRESHOLD_PCT)
            # 이번 주 새로 생긴 교훈 — 비활성화된 교훈은 주말 학습보고에도 노출하지 않는다
            # ([AT] fix/lesson-hygiene)
            lessons = await conn.fetch("""
                SELECT content, created_at FROM jarvis_notes
                WHERE category='lesson' AND is_active=TRUE AND created_at > NOW() - INTERVAL '7 days'
                ORDER BY created_at DESC LIMIT 6""")
            # 정제본 핵심 원칙 (카테고리별)
            core = await conn.fetch("""
                SELECT content FROM jarvis_notes
                WHERE category='knowledge_core' AND is_active=TRUE ORDER BY id LIMIT 20""")
            # 이번 주 새로 학습한 raw 원칙 수
            new_raw = await conn.fetchval("""
                SELECT COUNT(*) FROM jarvis_notes
                WHERE category='knowledge' AND is_active=TRUE AND created_at > NOW() - INTERVAL '7 days'""")
            total_raw = await conn.fetchval(
                "SELECT COUNT(*) FROM jarvis_notes WHERE category='knowledge' AND is_active=TRUE")

        total = int(wk["total"] or 0)
        ex = int(wk["ex"] or 0)
        sk = int(wk["sk"] or 0)
        good_skip = int(wk["good_skip"] or 0)
        missed = int(wk["missed"] or 0)
        skip_acc = round(good_skip / (good_skip + missed) * 100) if (good_skip + missed) else 0
        # EXECUTE/EXECUTE_SMALL/SKIP 외(NULL 등 미분류) 판단 — 분류 기준에서 빠지는 건수를
        # 숨기지 않고 그대로 보여준다 (실행+보류 합계가 총 판단건수와 항상 맞도록)
        etc = total - ex - sk

        parts = [f"📚 <b>한강뷰매니저 주말 학습보고</b> [{today.strftime('%m/%d')} {'일' if is_sun else '토'}]\n"]
        parts.append(f"[이번 주 복습]\n판단 {total}건 (실행 {ex} / 보류 {sk}"
                     + (f" / 기타 {etc}" if etc > 0 else "") + ")\n"
                     f"SKIP 정확도 {skip_acc}% (잘거름 {good_skip} / 놓침 {missed})")
        if miss_rows:
            _miss_items = []
            for r in miss_rows:
                _nm = r["nm"]
                if _nm and _nm.isdigit():
                    _nm = await _code_to_name(_nm)
                _miss_items.append(f"{_nm}({int(r['n'])}회, 평균 {float(r['avg_r'] or 0):+.1f}%)")
            parts.append("반복 놓친 종목: " + ", ".join(_miss_items))
        if lessons:
            parts.append("\n[이번 주 교훈]\n" + "\n".join(f"- {r['content'][:200]}" for r in lessons[:4]))
        parts.append(f"\n[지식 정리]\n학습 원칙 누적 {total_raw}개 (이번 주 +{new_raw}) → 핵심 {len(core)}개 정제")
        if core:
            cats = {}
            for r in core:
                c = r["content"]
                key = c.split("]")[0].strip("[") if c.startswith("[") else "기타"
                cats.setdefault(key, []).append(c.split("]", 1)[-1].strip() if "]" in c else c)
            for k, v in cats.items():
                parts.append(f"  [{k}] " + " / ".join(x[:35] for x in v[:2]) + ("…" if len(v) > 2 else ""))

        if is_sun:
            try:
                wp = await redis_client.get("jarvis:weekly_plan")
                wp = wp if isinstance(wp, str) else (wp or b"").decode()
                if wp:
                    parts.append(f"\n[다음 주 준비]\n{wp[:500]}")
            except Exception:
                pass

        # 자비스 총평 (이번 주 배운 것 한 줄 요약)
        summary_prompt = (f"다음은 한강뷰매니저의 이번 주 학습 요약이다.\n" + "\n".join(parts[1:]) +
                          "\n\n주인에게 보고하듯 이번 주 배운 핵심을 2~3문장으로 정리하라. "
                          "숫자 반복 말고 '무엇을 깨달았고 다음 주에 무엇을 다르게 할지' 중심으로. "
                          "[[FINAL]] 같은 내부 표식이나 사고과정 없이 최종 문장만 출력하라.")
        comment = ""
        try:
            c = await _ask_openwebui(summary_prompt, session_id="daily_plan")
            if c and not c.startswith("❌"):
                if "[[FINAL]]" in c:
                    c = c.split("[[FINAL]]")[-1]
                comment = f"\n\n💬 한강뷰매니저 총평:\n{c.strip()[:600]}"
        except Exception:
            pass

        msg = "\n".join(parts) + comment
        await _send_telegram(msg, dest="channel")
        logger.info("📚 주말 학습보고 발송")
    except Exception as e:
        logger.error(f"주말 학습보고 오류: {e}")


async def _jarvis_unified_daily_report():
    """관리자 자비스 통합 일일보고: 코인봇+주식봇 보고 종합 → 텔레그램
    주말(토·일)·휴장일은 매매가 없으므로 건너뛴다(주간복습/다음주예습은 별도 스케줄:
    토 10:00 _jarvis_weekly_review, 일 20:00 _jarvis_weekly_preview)"""
    _now = datetime.now(KST)
    if _now.weekday() >= 5 or not is_trading_day(_now.date()):
        return
    try:
        today = datetime.now(KST).date()
        async with db_pool.acquire() as conn:
            # 두 봇의 오늘 매매 보고
            stock_trades = await conn.fetch("""
                SELECT symbol, side, amount, pnl, strategy FROM trade_history
                WHERE bot='stock_trader' AND DATE(ts AT TIME ZONE 'Asia/Seoul')=$1
                ORDER BY ts""", today)
            crypto_trades = await conn.fetch("""
                SELECT symbol, side, amount, pnl, strategy FROM trade_history
                WHERE bot='crypto_trader' AND DATE(created_at AT TIME ZONE 'Asia/Seoul')=$1
                ORDER BY created_at""", today)
            journal = await conn.fetchrow("""
                SELECT COUNT(*) AS total,
                       COUNT(*) FILTER (WHERE jarvis_decision IN ('EXECUTE','EXECUTE_SMALL')) AS ex,
                       COUNT(*) FILTER (WHERE jarvis_decision='SKIP') AS sk
                FROM trade_journal
                WHERE DATE(ts AT TIME ZONE 'Asia/Seoul')=$1
                  AND jarvis_decision IS DISTINCT FROM 'RULE_EXIT_SELL'""", today)

        async def _fmt(trades, is_stock=False):
            if not trades:
                return "매매 없음", 0.0
            pnl = sum(float(t["pnl"] or 0) for t in trades)
            buys = sum(1 for t in trades if t["side"] == "BUY")
            sells = len(trades) - buys
            async def _nm(t):
                sym = t["symbol"]
                if is_stock:
                    return await _code_to_name(sym)
                return sym.replace('KRW-', '')
            line_items = []
            for t in trades[:6]:
                _n = await _nm(t)
                line_items.append(
                    f"  · {t['side']} {_n} "
                    f"{float(t['amount']):,.0f}원"
                    + (f" ({float(t['pnl']):+,.0f}원)" if t["pnl"] is not None else ""))
            lines = "\n".join(line_items)
            more = f"\n  ...외 {len(trades)-6}건" if len(trades) > 6 else ""
            return f"매수 {buys} / 매도 {sells} (손익 {pnl:+,.0f}원)\n{lines}{more}", pnl

        stock_txt, stock_pnl = await _fmt(stock_trades, is_stock=True)
        crypto_txt, crypto_pnl = await _fmt(crypto_trades, is_stock=False)
        total_pnl = stock_pnl + crypto_pnl

        # ── 코인 상세 통계 ────────────────────────────────
        crypto_wins   = [t for t in crypto_trades if t["side"] == "SELL" and float(t["pnl"] or 0) > 0]
        crypto_losses = [t for t in crypto_trades if t["side"] == "SELL" and float(t["pnl"] or 0) < 0]
        crypto_buys   = [t for t in crypto_trades if t["side"] == "BUY"]
        crypto_sells  = [t for t in crypto_trades if t["side"] == "SELL"]
        win_rate      = (len(crypto_wins) / len(crypto_sells) * 100) if crypto_sells else 0
        best_trade    = max(crypto_wins,  key=lambda t: float(t["pnl"] or 0), default=None)
        worst_trade   = min(crypto_losses, key=lambda t: float(t["pnl"] or 0), default=None)

        # 코인별 수익 집계 — 한글명으로 표시
        coin_pnl = {}
        for t in crypto_trades:
            if t["side"] == "SELL" and t["pnl"] is not None:
                name = COIN_NAMES.get(t["symbol"], t["symbol"].replace("KRW-",""))
                coin_pnl[name] = coin_pnl.get(name, 0) + float(t["pnl"])

        coin_rank = sorted(coin_pnl.items(), key=lambda x: x[1], reverse=True)

        # 코인 상세 섹션 구성
        crypto_detail = ""
        if crypto_trades:
            crypto_detail += f"  매수 {len(crypto_buys)}건 / 매도 {len(crypto_sells)}건"
            if crypto_sells:
                crypto_detail += f"  (승률 {win_rate:.0f}% · 익절 {len(crypto_wins)} / 손절 {len(crypto_losses)})"
            if best_trade:
                best_name = COIN_NAMES.get(best_trade['symbol'], best_trade['symbol'].replace('KRW-',''))
                crypto_detail += f"\n  🏆 최고: {best_name} +{float(best_trade['pnl']):,.0f}원"
            if worst_trade:
                worst_name = COIN_NAMES.get(worst_trade['symbol'], worst_trade['symbol'].replace('KRW-',''))
                crypto_detail += f"\n  💔 최저: {worst_name} {float(worst_trade['pnl']):,.0f}원"
            if coin_rank:
                rank_str = "  / ".join(
                    f"{name} {pnl:+,.0f}원" for name, pnl in coin_rank[:4]
                )
                crypto_detail += f"\n  코인별: {rank_str}"
        else:
            crypto_detail = "  매매 없음"

        # 🛑 코인봇 당분간 미사용 (주인 지시) — 일일보고에서 코인 섹션 제외
        raw = (f"[주식봇 보고]\n{stock_txt}\n\n"
               f"[한강뷰매니저 판단 활동] 판단 {journal['total']}건 (실행 {journal['ex']} / 보류 {journal['sk']})\n"
               f"[오늘 총 손익] {stock_pnl:+,.0f}원")

        # 자비스 총평 (AI 1회)
        comment = ""
        try:
            reply = await _ask_openwebui(
                f"너는 트레이딩 시스템 총괄 관리자다. 아래 두 봇의 오늘 보고를 보고 "
                f"주인에게 전할 총평을 2~3문장으로 작성하라. 솔직하고 간결하게.\n\n{raw}",
                session_id="daily_report")
            if reply and not reply.startswith("❌"):
                comment = f"\n\n💬 한강뷰매니저 총평:\n{reply.strip()[:400]}"
        except Exception:
            pass

        msg = (f"📊 <b>한강뷰매니저 일일보고</b> [{today.strftime('%m/%d')}]\n\n{raw}{comment}")
        await _send_telegram(msg, dest="personal")
        logger.info("📊 통합 일일보고 발송 완료")
    except Exception as e:
        logger.error(f"통합 일일보고 오류: {e}")


@app.api_route("/api/jarvis/daily-report/run", methods=["GET", "POST"])
async def run_daily_report_now():
    try:
        await _jarvis_unified_daily_report()
        return {"success": True}
    except Exception as e:
        return {"success": False, "error": str(e)}


async def _priority_watch_check():
    """관심종목(priority=TRUE) 15분마다 개별 확인 — 강한 신호 시 알림
    (자동매매 신호 파이프라인과 별개, '지켜봐달라'는 요청에 대한 순수 관찰·알림용)"""
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT symbol, name FROM watchlist WHERE is_active=TRUE AND priority=TRUE")
        if not rows:
            return
        for r in rows:
            symbol, name = r["symbol"], r["name"] or r["symbol"]
            try:
                if await redis_client.get(f"priority_alert_cool:{symbol}"):
                    continue
                ana = await _analyze_chart(symbol, name)
                if not ana:
                    continue
                # 차트 분석 텍스트에 강신호 근거(정배열+거래량 급증 등)가 여럿 겹칠 때만 알림
                strong_signals = sum(1 for kw in ("정배열", "골든크로스", "거래량 급증", "강한 매수", "지지 반등")
                                      if kw in ana)
                if strong_signals >= 2:
                    await redis_client.setex(f"priority_alert_cool:{symbol}", 3600 * 3, "1")
                    await _send_telegram(
                        f"⭐ <b>관심종목 알림: {name}({symbol})</b>\n{ana}\n"
                        f"(요청하신 대로 지켜보다가 신호 포착 시 알려드려요. 자동 매수는 하지 않았습니다.)",
                        dest="personal")
            except Exception as e:
                logger.debug(f"관심종목 확인 오류 [{symbol}]: {e}")
    except Exception as e:
        logger.error(f"관심종목 점검 오류: {e}")


async def _intraday_scan():
    """장중 감시종목 보충: 그 시점 거래량 상위에서 조건 통과 종목 추가
    (아침 종목 유지, 신규만 추가 — 기준 동일: score≥4, 스팩/칼날 제외)"""
    try:
        from common.telegram import CHANNEL_SLIM
        now_kst = datetime.now(KST)
        logger.info("🔍 장중 보충 스캔 시작 [%s]", now_kst.strftime("%H:%M"))
        _last_scan_surge_prefiltered.clear()  # [AT] fix/scan-surge-prefilter
        candidates = await _kis_scan_candidates()
        if not candidates:
            logger.info("🔍 장중 스캔: 신규 후보 없음")
            return

        # 이미 보유 중인 종목은 "신규 감시" 표시에서만 제외 (watchlist 등록은 유지 — 손절 감시 필요)
        held_symbols = set()
        try:
            pos_res = await get_stock_positions()
            if pos_res.get("success"):
                held_symbols = {p["symbol"] for p in pos_res.get("data", []) if p.get("symbol")}
        except Exception as e:
            logger.warning(f"보유 종목 조회 실패(무시, 제외 없이 표시): {e}")

        added = []  # 텔레그램 표시용 (보유 종목 제외)
        registered = 0  # watchlist 신규 등록 수 (보유 종목 포함)
        async with db_pool.acquire() as conn:
            existing = {r["symbol"] for r in await conn.fetch(
                "SELECT symbol FROM watchlist WHERE is_active=TRUE")}
            for c in candidates:
                if c["symbol"] in existing:
                    continue
                reason = (f"[장중{now_kst.strftime('%H:%M')}] 거래량{c['vol_ratio']:.1f}배 "
                          f"등락{c['change']:+.1f}% RSI{c.get('rsi',50):.0f} score{c['score']}")
                await conn.execute("""
                    INSERT INTO watchlist (symbol, name, added_by, reason, is_active)
                    VALUES ($1, $2, 'jarvis_scanner', $3, TRUE)
                    ON CONFLICT (symbol) DO UPDATE
                    SET is_active=TRUE, added_by='jarvis_scanner', reason=$3, updated_at=NOW()
                """, c["symbol"], c["name"], reason)
                registered += 1
                if c["symbol"] not in held_symbols:
                    added.append(f"· {c['name']}({c['symbol']}) {c['close']:,}원 {c['change']:+.1f}%")
        if added:
            lines = added[:8]
            if len(added) > 8:
                lines.append(f"외 {len(added) - 8}종목 더 있음")
            msg = (f"🔍 장중 보충 스캔 [{now_kst.strftime('%H:%M')}]\n"
                   f"신규 감시 {len(added)}종목:\n" + "\n".join(lines))
            if _last_kis_scan_surge_excluded:
                msg += f"\n급등 제외 {_last_kis_scan_surge_excluded}종목"
            _surge_line = _fmt_scan_surge_prefiltered()  # [AT] fix/scan-surge-prefilter
            if _surge_line:
                msg += "\n" + _surge_line
            await _send_telegram(msg, dest="personal" if CHANNEL_SLIM else "channel")
            logger.info("🔍 장중 스캔: %d종목 추가(표시), %d종목 등록", len(added), registered)
        else:
            logger.info("🔍 장중 스캔: 전부 기존 감시 중이거나 보유 종목만 등록(%d종목)", registered)
    except Exception as e:
        logger.error(f"장중 스캔 오류: {e}")


@app.api_route("/api/scan/intraday", methods=["GET", "POST"])
async def run_intraday_scan_now():
    """장중 보충 스캔 수동 실행"""
    try:
        await _intraday_scan()
        return {"success": True}
    except Exception as e:
        return {"success": False, "error": str(e)}


async def _jarvis_weekly_review():
    """토 10:00 — 주간 복습: 일주일 판단 전수 분석 → 주간 교훈 저장"""
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT symbol, name, jarvis_decision, eval_pnl_rate, strategy,
                       DATE(ts AT TIME ZONE 'Asia/Seoul') AS d
                FROM trade_journal
                WHERE bot='stock_trader' AND ts > NOW() - INTERVAL '7 days'
                  AND jarvis_decision IS DISTINCT FROM 'RULE_EXIT_SELL'
                ORDER BY ts""")
            trades = await conn.fetch("""
                SELECT symbol, side, pnl, strategy FROM trade_history
                WHERE bot='stock_trader' AND ts > NOW() - INTERVAL '7 days'""")
        if not rows:
            logger.info("📚 주간 복습: 판단 기록 없음 — 스킵")
            return
        # 종목별 SKIP-상승 반복 패턴
        from collections import defaultdict
        miss = defaultdict(list)
        for r in rows:
            if r["jarvis_decision"] == "SKIP" and r["eval_pnl_rate"] is not None:
                miss[r["name"] or r["symbol"]].append(float(r["eval_pnl_rate"]))
        rep = [f"- {k}: SKIP {len(v)}회, 이후 평균 {sum(v)/len(v):+.1f}%"
               for k, v in sorted(miss.items(), key=lambda x: -len(x[1]))[:5]]
        j_txt = "\n".join(
            f"- [{r['d']}] {r['jarvis_decision']} {r['name'] or r['symbol']}"
            + (f" → {float(r['eval_pnl_rate']):+.1f}%" if r['eval_pnl_rate'] is not None else "")
            for r in rows[-40:])
        t_pnl = sum(float(t['pnl'] or 0) for t in trades)
        prompt = f"""너는 한국 주식 트레이더다. 지난 일주일 판단을 심층 복습하라.

[일주일 판단 기록 최근 40건]
{j_txt}

[종목별 SKIP 반복 패턴]
{chr(10).join(rep) or '(없음)'}

[주간 실현 손익] {t_pnl:+,.0f}원

반복된 실수·놓친 패턴·잘한 습관을 분석해 다음 주에 적용할
"주간 교훈"을 정확히 3줄로 작성하라. 각 줄은 "주간 교훈: "으로 시작."""
        review = await _ask_openwebui(prompt, session_id="daily_plan")
        saved = 0
        if review and not review.startswith("❌"):
            if LESSON_AUTOSAVE_ENABLED:
                async with db_pool.acquire() as conn:
                    for line in review.split("\n"):
                        line = line.strip().lstrip("-").strip()
                        # 정확히 지시한 접두어로 시작하는 줄만 교훈으로 인정
                        # (예: 인사말에 '교훈'이란 단어만 섞인 문장이 통째로 저장되는 것 방지)
                        if line.startswith("주간 교훈:") and len(line) > 10 and saved < 3:
                            await conn.execute(
                                "INSERT INTO jarvis_notes (category, content) VALUES ('lesson', $1)",
                                f"[주간] {line[:280]}")
                            saved += 1
            await _send_telegram(f"📚 한강뷰매니저 주간 복습 완료 — 교훈 {saved}건 저장\n{review[:600]}", dest="channel")
        logger.info(f"📚 주간 복습 완료: 교훈 {saved}건")
    except Exception as e:
        logger.error(f"주간 복습 오류: {e}")


def _summarize_exec_result(rep: str) -> str:
    """AI 자동 실행 요약의 결과란용 — 매매 지시 실행 결과를 "체결 완료/실패/결과 불명" 한 줄로
    압축한다. 체결 상세(가격·수량·손익 등)는 handle_trade_command가 보낸 별도 체결 알림에
    이미 있으므로 여기서 반복하지 않는다 ([AT] feat/telegram-routing)."""
    if not rep:
        return "결과 없음"
    if "결과 불명" in rep:
        return "결과 불명"
    if rep.startswith("✅") or "체결 완료" in rep or "체결 확인" in rep:
        return "체결 완료"
    if rep.startswith("❌") or "주문 실패" in rep:
        return "체결 실패"
    return rep[:80]  # 차단·보류 등 체결 자체가 아닌 응답은 원문 유지(길이만 제한)


async def _jarvis_proactive_advice(trigger: str = "auto") -> str:
    """자비스 능동 제안: 보유종목 차트+학습원칙+교훈+시장 종합 → 실행 가능한 제안 최대 3개"""
    try:
        res = await get_stock_positions()
        positions = res.get("data") or []
        pos_txt = ""
        for p_ in positions[:6]:
            ana = await _analyze_chart(p_["symbol"], p_.get("name", ""))
            pos_txt += (f"\n{ana}\n(보유 {p_['qty']}주, 평단 {p_['avg_price']:,}, "
                        f"현재 {p_.get('cur_price', 0):,}, 손익 {p_.get('pnl_rate', 0):+.1f}%)\n")
        knowledge = await _get_jarvis_knowledge(10)
        lessons = await _get_jarvis_lessons(3)
        directives = await _get_active_directives()
        mkt = await _get_market_index_ctx()
        prev = ""
        try:
            pv = await redis_client.get("advice:recent_titles")
            prev = pv if isinstance(pv, str) else (pv or b"").decode()
        except Exception:
            pass
        names = ", ".join(p_.get("name", p_["symbol"]) for p_ in positions) or "(없음)"
        prompt = f"""너는 주인의 트레이딩 파트너 한강뷰매니저다. 아래를 종합해 지금 실행할 가치가 있는 제안만 골라라.
확신 없으면 제안하지 마라. 최대 3개.

{mkt}

[보유 종목 차트 분석]
{pos_txt or '(보유 없음)'}

[학습한 매매 원칙]
{knowledge or '(없음)'}

[최근 교훈]
{lessons or '(없음)'}

[주인 지시사항]
{directives or '(없음)'}

[이미 제안했던 것 — 반복 금지]
{prev or '(없음)'}

허용되는 command 형식 (정확히 이 형태만):
- "{{종목명}} 전량 매도"  /  "{{종목명}} {{N}}주 매도"
- "손절 {{-N}}%로 변경해줘"  /  "익절 {{N}}%로 변경해줘"
- "지시: {{한 줄 지시}}"
보유 종목명은 다음 중 하나여야 한다: {names}
규칙: 매도/익절/손절 제안은 보유 종목에만. 금액(원) 단위 금지 — 반드시 주 수량. 매매는 command로만(지시: 안에 매매 문구 금지).
신규·추가 매수는 절대 제안하지 마라(PM 정책 — 매수는 주인이 채팅에 직접 지시할 때만 안전장치를
거쳐 실행된다). "매수"가 들어간 command는 전부 거부된다.

출력은 JSON 배열만 (다른 말 금지). 제안 없으면 [] 만 출력.
[{{"title":"제안 제목(20자)","reason":"근거 1~2문장, 적용 원칙 K번호 포함","command":"허용 형식 명령"}}]"""
        out = await _ask_openwebui(prompt, session_id="daily_plan")
        import re as _r, json as _j
        m = _r.search(r"\[.*\]", out or "", _r.S)
        items = []
        if m:
            try:
                items = [x for x in _j.loads(m.group(0)) if isinstance(x, dict) and x.get("command")]
            except Exception:
                items = []
        # 검증·정규화
        held = {p_.get("name", ""): p_ for p_ in positions}
        valid = []
        for it in items:
            cmd = str(it.get("command", "")).strip()
            # AI 자동 실행은 매수를 하지 않는다(PM 정책, [AT] buy-gate-unification) — 근거 없는
            # "ML 100%" 문구로 신규 매수를 시도한 10/1 사고 이후. "N원 매수" 변환 등 매수로
            # 이어질 수 있는 어떤 경로도 열어두지 않도록 원문 command 단계에서 즉시 거부한다.
            if "매수" in cmd:
                logger.warning(f"🚫 AI 자동 실행 매수 command 거부(매도/익절/손절/지시만 허용): {cmd}")
                continue
            ok = False
            if _r.match(r"^\S+\s+(\d+주\s*매도|전량\s*매도)$", cmd):
                nm = cmd.split()[0]
                if nm not in held:
                    continue  # 미보유 매도 제외
                ok = True
            elif _r.match(r"^(손절|익절)\s*-?\d+(\.\d+)?%로\s*변경해줘$", cmd):
                ok = True
            elif cmd.startswith("지시:") and "매도" not in cmd:
                ok = True
            if ok:
                it["command"] = cmd
                valid.append(it)
        items = valid[:3]
        if not items:
            return "제안 없음 — 지금은 특별히 제안할 것이 없습니다."
        # 완전 자동화: 승인 없이 즉시 실행 (주인 지시) — 장외면 개장 시 예약
        _now_chk = datetime.now(KST)
        _market_open = (_now_chk.weekday() < 5 and is_trading_day(_now_chk.date())
                        and dtime(9, 0) <= _now_chk.time().replace(tzinfo=None) <= dtime(15, 20))
        results = []
        for i, it in enumerate(items, 1):
            cmd = it.get("command", "")
            title = it.get("title", "")
            reason_txt = it.get("reason", "")
            is_trade = ("매수" in cmd or "매도" in cmd) and not cmd.startswith("지시:")
            if is_trade and not _market_open:
                try:
                    await redis_client.rpush("advice:queue", json.dumps({"command": cmd, "title": title}, ensure_ascii=False))
                    rep = "⏰ 장외 — 다음 개장(09:01) 자동 실행 예약됨"
                except Exception as qe:
                    rep = f"❌ 예약 실패: {qe}"
            else:
                try:
                    sub = await jarvis_chat({"message": cmd, "session_id": "advice", "_no_mirror": True,
                                          "_order_source_tag": "advice_auto"})
                    rep = sub.get("reply") or sub.get("error") or "결과 없음"
                except Exception as ae:
                    rep = f"❌ 실행 오류: {ae}"
            # 매도 지시는 handle_trade_command가 이미 자체 체결 알림을 보내므로, 여기 결과란에서
            # 체결 문구를 반복하지 않고 한 줄로 줄인다(중복 제거, [AT] feat/telegram-routing)
            rep_disp = _summarize_exec_result(rep) if is_trade else rep
            results.append(f"{i}. <b>{title}</b>\n   근거: {reason_txt}\n   → {cmd}\n   결과: {rep_disp}")
        try:
            titles = "; ".join(it.get("title", "") for it in items)
            await redis_client.setex("advice:recent_titles", 86400, (prev + "; " + titles)[-600:])
        except Exception:
            pass
        now = datetime.now(KST).strftime("%H:%M")
        msg = f"🤖 <b>한강뷰매니저 자동 실행 [{now}]</b>\n\n" + "\n\n".join(results)
        await _send_telegram(msg, dest="personal")
        # 웹 자비스 대화에도 기록
        import re as _rr
        plain = _rr.sub(r"<[^>]+>", "", msg)
        for sid in {os.getenv("JARVIS_ANALYST_CHAT_ID", "jarvis_main"), "pc"}:
            try:
                await _save_chat_history(sid, "assistant", plain)
            except Exception:
                pass
        return msg
    except Exception as e:
        logger.error(f"능동 제안 오류: {e}")
        return ""


@app.api_route("/api/jarvis/advice/run", methods=["GET", "POST"])
async def run_advice_now():
    try:
        if await redis_client.get("advice:manual_cool"):
            return {"success": False, "result": "10분 쿨다운 중 — 잠시 후 다시 시도"}
        await redis_client.setex("advice:manual_cool", 600, "1")
    except Exception:
        pass
    msg = await _jarvis_proactive_advice("manual")
    return {"success": True, "result": msg}


async def _jarvis_knowledge_curate():
    """지식 정리: 중복 통합·상충 해소·카테고리 분류 → 핵심 정제본 저장 (learning.curator 이관)"""
    return await _curator_jarvis_knowledge_curate(pool=db_pool, ask_llm_fn=_ask_openwebui, send_telegram_fn=_send_telegram)


@app.api_route("/api/jarvis/knowledge/curate", methods=["GET", "POST"])
async def run_knowledge_curate():
    msg = await _jarvis_knowledge_curate()
    return {"success": bool(msg), "result": msg}


async def _jarvis_weekly_preview():
    """일 20:00 — 다음주 예습: 보유 차트 분석 + 다음주 작전 초안"""
    try:
        from common.telegram import CHANNEL_SLIM
        pos_txt = ""
        try:
            res = await get_stock_positions()
            for p_ in (res.get("data") or [])[:6]:
                ana = await _analyze_chart(p_["symbol"], p_.get("name", ""))
                pos_txt += f"\n{ana}\n(보유 {p_['qty']}주, 평단 {p_['avg_price']:,}, 손익 {p_.get('pnl_rate',0):+.1f}%)\n"
        except Exception:
            pass
        lessons = await _get_jarvis_lessons(6)
        directives = await _get_active_directives()
        prompt = f"""너는 한국 주식 트레이더다. 다음 주 매매를 예습하라.

[보유 종목 차트 분석]
{pos_txt or '(보유 없음)'}

[누적 교훈]
{lessons or '(없음)'}

[주인 지시사항]
{directives or '(없음)'}

다음 주 작전 초안을 작성하라:
① 보유종목별 대응 (지지/저항 기준 홀딩·익절·손절 라인)
② 다음 주 주목 섹터/조건
③ 이번 주 교훈에서 바꿀 행동 1가지
500자 이내."""
        preview = await _ask_openwebui(prompt, session_id="daily_plan")
        if preview and not preview.startswith("❌"):
            try:
                await redis_client.setex("jarvis:weekly_plan", 86400 * 7, preview[:800])
            except Exception:
                pass
            await _send_telegram(f"🗓️ 한강뷰매니저 다음주 예습 브리핑\n{preview[:900]}",
                                  dest="personal" if CHANNEL_SLIM else "channel")
        logger.info("🗓️ 주간 예습 완료")
    except Exception as e:
        logger.error(f"주간 예습 오류: {e}")


@app.get("/api/stock/buy_feasibility")
async def check_buy_feasibility(code: str, price: int = 0):
    """특정 종목의 매수가능조회(inquire-psbl-order) — KIS가 이 종목/계좌를 어떻게 보는지 직접 확인
    ('주문이 불가한 계좌입니다' 같은 에러의 원인이 종목 자체 문제인지 확인하는 진단용"""
    try:
        token = await get_kis_token()
        if not token:
            return {"success": False, "error": "KIS 토큰 발급 실패"}
        acct = (config.kis_account_no or "").split("-")
        cano = acct[0] if acct else ""
        prdt = acct[1] if len(acct) > 1 else "01"
        import ssl as _ssl
        _c = _ssl.create_default_context(); _c.check_hostname = False; _c.verify_mode = _ssl.CERT_NONE
        tr_id = "VTTC8908R" if config.KIS_IS_PAPER else "TTTC8908R"
        params = {
            "CANO": cano, "ACNT_PRDT_CD": prdt,
            "PDNO": code, "ORD_UNPR": str(price), "ORD_DVSN": "01" if price == 0 else "00",
            "CMA_EVLU_AMT_ICLD_YN": "Y", "OVRS_ICLD_YN": "N",
        }
        async with _aiohttp.ClientSession(connector=_aiohttp.TCPConnector(ssl=_c)) as sess:
            async with sess.get(
                f"{config.kis_base_url}/uapi/domestic-stock/v1/trading/inquire-psbl-order",
                headers={"authorization": f"Bearer {token}", "appkey": config.kis_app_key,
                         "appsecret": config.kis_app_secret, "tr_id": tr_id, "custtype": "P"},
                params=params, timeout=_aiohttp.ClientTimeout(total=10)
            ) as resp:
                data = await resp.json()
        return {"success": True, "code": code, "rt_cd": data.get("rt_cd"),
                "msg": data.get("msg1"), "output": data.get("output")}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.api_route("/api/strategy/fix_units", methods=["GET", "POST"])
async def fix_strategy_units(request: Request):
    """단위변환 버그로 오염된 stock_trader 설정을 일괄 정정 (일회성, 위험 — 보호됨).

    [AT] fix/strategy-config-guard: 예전에는 GET 한 번으로 인증 없이 활성 여부와 무관하게 모든
    stock_trader 전략의 stop_loss를 -7로 덮어쓰고 take_profit을 삭제했다. 지금은
      - GET은 항상 405 거부(링크 클릭·크롤러·프리패치로 실행 불가)
      - POST + 환경변수 STRATEGY_FIX_UNITS_TOKEN이 설정돼 있고 헤더 X-Confirm-Token이 일치할
        때만 실행(환경변수 미설정 = 사실상 비활성화)
      - 정정값은 body의 stop_loss(안전 범위 -15 ~ -2, 기본 -5), take_profit은 삭제하지 않는다
      - before/after를 감사 기록하고 텔레그램으로 알린다."""
    try:
        body = await request.json()
    except Exception:
        body = {}
    status, content = await _fix_strategy_units_raw(
        request.method, request.headers.get("X-Confirm-Token", ""), body)
    return JSONResponse(status_code=status, content=content)


async def _fix_strategy_units_raw(method: str, given_token: str, body: dict) -> tuple:
    """fix_units 본체 (테스트 가능하도록 라우트에서 분리). 반환: (HTTP 상태, 응답 dict)."""
    import hmac
    if method != "POST":
        return 405, {"success": False,
                     "error": "GET 금지: POST + X-Confirm-Token 필요 (fix_units는 보호됨)"}
    expected = os.getenv("STRATEGY_FIX_UNITS_TOKEN", "")
    if not expected:
        return 403, {"success": False,
                     "error": "fix_units 비활성화됨 (STRATEGY_FIX_UNITS_TOKEN 미설정)"}
    if not hmac.compare_digest(expected.encode(), (given_token or "").encode()):
        return 403, {"success": False, "error": "확인 토큰 불일치"}
    try:
        ok, target = setting_handler.validate_setting("stop_loss", (body or {}).get("stop_loss", -5))
        if not ok:
            return 400, {"success": False, "error": target}
        entries = []
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT id, name, params FROM strategy_config WHERE bot='stock_trader'")
            for r in rows:
                params = r["params"] if isinstance(r["params"], dict) else json.loads(r["params"] or "{}")
                before = dict(params)
                params["stop_loss"] = target
                await conn.execute(
                    "UPDATE strategy_config SET params=$1, updated_at=NOW() WHERE id=$2",
                    json.dumps(params), r["id"])
                entry = strategy_audit.build_entry(
                    path="fix_units(POST /api/strategy/fix_units)", actor="확인 토큰 보유자의 수동 호출",
                    bot="stock_trader", name=r["name"], before=before, after=dict(params))
                await strategy_audit.record(redis_client, entry)
                entries.append(entry)
        _alert = strategy_audit.build_alert_text(entries)
        if _alert:
            await _send_telegram(_alert, dest="personal")
        return 200, {"success": True, "fixed": [
            {"name": e["name"], "before": e["before"], "after": e["after"]} for e in entries]}
    except Exception as e:
        return 500, {"success": False, "error": str(e)}


@app.get("/api/strategy/current")
async def get_current_strategy_config():
    """현재 활성 전략 설정 전체 조회 (설정 변경 여부 확인용)"""
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT bot, name, is_active, params, updated_at FROM strategy_config ORDER BY bot, name")
        return {"success": True, "data": [
            {"bot": r["bot"], "name": r["name"], "is_active": r["is_active"],
             "params": r["params"], "updated_at": r["updated_at"].astimezone(KST).isoformat()}
            for r in rows]}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.api_route("/api/jarvis/reconcile_trades", methods=["GET", "POST"])
async def reconcile_trades_with_kis():
    """오늘자 trade_history를 실제 KIS 계좌와 대조해 불일치 기록을 찾아 표시(정정)한다.
    체결확인 로직(fix b2d7192) 배포 이전에 생성된 '접수=성공 오판정' 잔재 정리용, 일회성 점검."""
    try:
        real = await get_stock_positions()
        real_symbols = {p["symbol"]: p for p in (real.get("data") or [])}

        async with db_pool.acquire() as conn:
            today_trades = await conn.fetch("""
                SELECT id, symbol, side, price, quantity, amount, pnl, strategy, ts
                FROM trade_history
                WHERE asset_type='stock' AND DATE(ts AT TIME ZONE 'Asia/Seoul') = CURRENT_DATE
                ORDER BY ts
            """)

        findings = []
        for t in today_trades:
            sym = t["symbol"]
            nm = await _code_to_name(sym)
            if t["side"] == "BUY" and sym not in real_symbols:
                findings.append({
                    "id": t["id"], "issue": "매수 기록 있으나 실계좌에 보유 없음(가짜 매수 의심)",
                    "symbol": sym, "name": nm, "side": "BUY",
                    "qty": float(t["quantity"]), "amount": float(t["amount"] or 0), "ts": t["ts"].isoformat(),
                })
            elif t["side"] == "SELL":
                # 매도 기록이 있는데, 그 종목이 실계좌에 매도 시도한 수량만큼 안 줄었는지는
                # 정확히 알 수 없으므로(부분매도 가능), 오늘 SELL 자체를 참고용으로 표시만 함
                findings.append({
                    "id": t["id"], "issue": "오늘 매도 기록 (실계좌 잔량과 대조 필요)",
                    "symbol": sym, "name": nm, "side": "SELL",
                    "qty": float(t["quantity"]), "pnl": float(t["pnl"] or 0), "ts": t["ts"].isoformat(),
                    "real_qty_now": real_symbols.get(sym, {}).get("qty"),
                })

        return {"success": True, "today_trade_count": len(today_trades),
                "real_position_count": len(real_symbols), "findings": findings,
                "note": "findings의 각 id를 확인 후 /api/jarvis/reconcile_trades/delete?id=N 으로 개별 삭제 가능"}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.api_route("/api/jarvis/reconcile_trades/delete", methods=["GET", "POST"])
async def reconcile_trades_delete(id: int):
    """reconcile_trades에서 확인된 오염 레코드를 id 지정 삭제 (되돌릴 수 없음, 신중히 사용)"""
    try:
        async with db_pool.acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM trade_history WHERE id=$1", id)
            if not row:
                return {"success": False, "error": "해당 id 없음"}
            await conn.execute("DELETE FROM trade_history WHERE id=$1", id)
        return {"success": True, "deleted": dict(row) | {"ts": row["ts"].isoformat()}}
    except Exception as e:
        return {"success": False, "error": str(e)}


def _kst_execution_ts(date_str: str, time_kst: str) -> datetime:
    """YYYYMMDD + HHMMSS(KST) 체결시각을 KST가 달린 datetime으로 변환
    ([AT] feat/reconcile-apply — 보정 INSERT의 ts 컬럼용)."""
    time_kst = (time_kst or "000000").zfill(6)
    return datetime.strptime(date_str + time_kst, "%Y%m%d%H%M%S").replace(tzinfo=KST)


class _ReconcileDbAdapter:
    """dashboard/kis_history_reconcile.py:apply_reconcile_plan()이 요구하는 db 인터페이스를
    실제 asyncpg 트랜잭션 연결로 구현한다([AT] feat/reconcile-apply). 결정 로직(무엇을
    쓸지, 중복인지, pnl을 어떻게 조정할지)은 전부 순수 함수인 kis_history_reconcile.py에
    있고, 이 어댑터는 실제 SQL 실행만 담당한다."""
    def __init__(self, conn):
        self._conn = conn

    def transaction(self):
        return self._conn.transaction()

    async def exists_backfill(self, symbol: str, side: str, date_str: str, quantity) -> bool:
        d = datetime.strptime(date_str, "%Y%m%d").date()
        row = await self._conn.fetchrow("""
            SELECT 1 FROM trade_history
            WHERE symbol=$1 AND side=$2 AND strategy=$3 AND quantity=$4
              AND DATE(ts AT TIME ZONE 'Asia/Seoul')=$5
            LIMIT 1
        """, symbol, side, _kis_recon.RECONCILE_STRATEGY, quantity, d)
        return row is not None

    async def insert_trade(self, ins: dict) -> int:
        ts = _kst_execution_ts(ins["date"], ins["time_kst"])
        row = await self._conn.fetchrow("""
            INSERT INTO trade_history (bot, asset_type, symbol, side, price, quantity, amount,
                                        strategy, pnl, ts)
            VALUES ('stock_trader', 'stock', $1, $2, $3, $4, $5, $6, NULL, $7)
            RETURNING id
        """, ins["symbol"], ins["side"], ins["price"], ins["quantity"], ins["amount"],
            ins["strategy"], ts)
        return row["id"]

    async def update_trade(self, upd: dict) -> None:
        # amount는 KIS 체결 가중평균으로 다시 계산되는데 price(단가)는 그대로 둬 price*quantity
        # != amount가 되는 불일치가 있었다([AT] fix/reconcile-price-consistency) — price도
        # 함께 갱신한다(build_reconcile_plan/build_fix_plan 둘 다 new_price를 채워서 넘긴다).
        await self._conn.execute("""
            UPDATE trade_history SET quantity=$1, amount=$2, pnl=$3, price=$4 WHERE id=$5
        """, upd["new_quantity"], upd["new_amount"], upd["new_pnl"], upd["new_price"],
            upd["trade_history_id"])

    async def delete_trade(self, trade_history_id: int) -> None:
        """지정 보정(fix_delete)의 DELETE 실행([AT] feat/reconcile-manual) — 복원에
        필요한 이전 값은 호출부(apply_reconcile_plan)가 삭제 전에 이미 plan["fix_deletes"]
        로 들고 있다가 insert_audit에 넘기므로, 여기서는 삭제만 수행한다."""
        await self._conn.execute("DELETE FROM trade_history WHERE id=$1", trade_history_id)

    async def net_position(self, symbol: str) -> float:
        """보정 후 해당 종목의 DB 순포지션(BUY-SELL) 재계산([AT] feat/reconcile-manual) —
        crypto_trader는 trade_history 조회 전반의 관례대로 제외한다."""
        row = await self._conn.fetchrow("""
            SELECT COALESCE(SUM(CASE WHEN side='BUY' THEN quantity
                                      WHEN side='SELL' THEN -quantity ELSE 0 END), 0) AS net
            FROM trade_history WHERE symbol=$1 AND bot != 'crypto_trader'
        """, symbol)
        return float(row["net"]) if row else 0.0

    async def insert_audit(self, action, trade_history_id, symbol, side, trade_date,
                            old_quantity, new_quantity, old_amount, new_amount,
                            old_pnl, new_pnl, note, old_price=None, old_ts=None) -> None:
        await self._conn.execute("""
            INSERT INTO reconcile_audit (action, trade_history_id, symbol, side, trade_date,
                old_quantity, new_quantity, old_amount, new_amount, old_pnl, new_pnl, note,
                old_price, old_ts)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
        """, action, trade_history_id, symbol, side, trade_date,
            old_quantity, new_quantity, old_amount, new_amount, old_pnl, new_pnl, note,
            old_price, old_ts)


@app.get("/api/jarvis/reconcile_trades_period")
async def reconcile_trades_period(start: str = None, end: str = None,
                                   apply: int = 0, confirm: str = None,
                                   fix_delete: str = None, fix_update: str = None):
    """[AT] feat/kis-history-reconcile / feat/reconcile-apply / feat/reconcile-manual
    (PM 승인) — KIS 체결내역(inquire-daily-ccld)과 trade_history를 기간으로 대조한다.

    start/end: YYYY-MM-DD (KST 기준, 기본값 2026-09-01~오늘). 모의투자 기간 조회 제한에
    대응하기 위해 KIS 조회는 항상 하루 단위로 나눠서 호출하고(PM 지시), 실패하거나 제한에
    걸린 날짜는 unavailable_days에 명시한다.

    apply/confirm([AT] feat/reconcile-apply): 기본(apply=0)은 드라이런 — 대조 결과 중
    보정 가능 구간(2026-09-28~어제 KST)에 해당하는 항목만으로 보정 계획을 만들어 보여줄
    뿐, 아무것도 쓰지 않는다. apply=1&confirm=<plan_hash>일 때만 실제로 쓴다 — confirm은
    "지금 다시 계산한 보정 계획"의 해시와 정확히 일치해야 하며(새로고침 후 재요청해도
    두 번 적용되지 않게), start/end도 보정 가능 구간 안이어야 한다. 실제 결정 로직(무엇을
    쓸지, 중복 skip, pnl 비율 조정, 트랜잭션 롤백)은 전부 dashboard/kis_history_reconcile.py
    의 순수 함수에 있다.

    fix_delete/fix_update([AT] feat/reconcile-manual): 자동 보정이 불가능해 manual_review로
    분류된 항목(DB 행 2개 이상인 qty_mismatch, KIS 체결 없는 extra_in_db)을 사용자가
    직접 지정해 보정한다. fix_delete=<id,id,...>는 지정 trade_history 행을 삭제, fix_update=
    <id:수량,id:수량,...>는 지정 행의 수량(과 그에 따른 amount/pnl)을 덮어쓴다. 지정 id는
    보정 가능 구간(2026-09-28~어제 KST) 내 trade_history 행이어야 하고, DELETE는 BUY 행만,
    한 번에 최대 5건까지 허용한다 — 하나라도 위반하면 전체 거부한다(부분 적용 없음).
    plan_hash는 fix_delete/fix_update 내용까지 포함해 계산되므로, apply=1로 실제 적용할
    때도 confirm=<plan_hash>가 지금 요청한 fix_delete/fix_update와 정확히 일치해야 한다."""
    try:
        today_kst = datetime.now(KST).date()
        start_date = date.fromisoformat(start) if start else date(2026, 9, 1)
        end_date = date.fromisoformat(end) if end else today_kst
        if start_date > end_date:
            return {"success": False, "error": "start가 end보다 늦을 수 없음"}

        if apply:
            window_err = _kis_recon.validate_apply_window(start_date, end_date, today_kst)
            if window_err:
                return {"success": False, "error": window_err}

        token = await get_kis_token()
        if not token:
            return {"success": False, "error": "KIS 토큰 발급 실패"}
        acct = config.kis_account_no.replace("-", "")
        cano = acct[:8]
        acnt_prdt_cd = acct[8:] if len(acct) > 8 else "01"
        tr_id = "VTTC0081R" if config.KIS_IS_PAPER else "TTTC0081R"

        import ssl as _ssl
        _ssl_ctx = _ssl.create_default_context()
        _ssl_ctx.check_hostname = False
        _ssl_ctx.verify_mode = _ssl.CERT_NONE
        async with _aiohttp.ClientSession(connector=_aiohttp.TCPConnector(ssl=_ssl_ctx)) as sess:
            fetch_page = _kis_ccld_page_fetcher(sess, config.kis_base_url, token, cano, acnt_prdt_cd, tr_id)
            kis_result = await _kis_recon.fetch_kis_executions(
                fetch_page, start_date, end_date, sleep_fn=lambda: asyncio.sleep(0.3))

        db_rows = await _fetch_trade_history_for_range(start_date, end_date)
        reconcile_result = _kis_recon.reconcile(kis_result["rows"], db_rows)

        real = await get_stock_positions()
        real_positions = {
            p["symbol"]: {"qty": p["qty"], "avg_price": p["avg_price"]}
            for p in (real.get("data") or [])
        }
        position_check = _kis_recon.check_position_consistency(kis_result["rows"], real_positions)

        summary = _kis_recon.build_summary_text(
            start_date, end_date, reconcile_result, kis_result["unavailable_days"])
        await _send_telegram(summary, dest="personal")

        # 보정 가능 구간(2026-09-28~어제)과 요청 구간의 교집합만으로 보정 계획을 만든다.
        plan_window_start = max(start_date, _kis_recon.RECONCILE_WINDOW_START)
        plan_window_end = min(end_date, today_kst - timedelta(days=1))
        if plan_window_start > plan_window_end:
            plan = {"window": {"start": plan_window_start.isoformat(), "end": plan_window_end.isoformat()},
                    "inserts": [], "updates": [], "manual_review": [],
                    "fix_deletes": [], "fix_updates": []}
        else:
            plan = _kis_recon.build_reconcile_plan(reconcile_result, plan_window_start, plan_window_end)

        # fix_delete/fix_update([AT] feat/reconcile-manual) — 보정 가능 구간 안의
        # trade_history 행만 지정 보정 대상으로 허용한다(윈도우 밖/존재하지 않는 id는
        # build_fix_plan이 전체 거부).
        try:
            fix_delete_ids = _kis_recon.parse_fix_delete_param(fix_delete)
            fix_update_map = _kis_recon.parse_fix_update_param(fix_update)
        except ValueError as e:
            return {"success": False, "error": str(e)}

        candidate_rows = {
            r["id"]: r for r in db_rows
            if plan_window_start <= datetime.strptime(r["date"], "%Y%m%d").date() <= plan_window_end
        }
        fix_preview = []
        if fix_delete_ids or fix_update_map:
            fix_plan = _kis_recon.build_fix_plan(
                fix_delete_ids, fix_update_map, candidate_rows, plan_window_start, plan_window_end)
            if fix_plan["error"]:
                return {"success": False, "error": fix_plan["error"]}
            plan["fix_deletes"] = fix_plan["deletes"]
            plan["fix_updates"] = fix_plan["updates"]
            kis_qty_by_key = _kis_recon.aggregate_kis_qty_by_key(kis_result["rows"])
            fix_preview = _kis_recon.build_fix_preview(
                candidate_rows, fix_delete_ids, fix_update_map, kis_qty_by_key)

        plan_hash = _kis_recon.compute_plan_hash(plan)

        apply_result = None
        if not apply:
            plan_text = _kis_recon.build_plan_summary_text(plan, plan_hash)
            preview_text = _kis_recon.build_fix_preview_text(fix_preview)
            if preview_text:
                plan_text += "\n" + preview_text
            await _send_telegram(plan_text, dest="personal")
        else:
            if not confirm or confirm != plan_hash:
                return {
                    "success": False,
                    "error": "보정 계획 해시 불일치 — 최신 대조 결과로 다시 확인 후 "
                             "confirm=<plan_hash>로 재요청하세요",
                    "plan_hash": plan_hash,
                }
            async with db_pool.acquire() as conn:
                apply_result = await _kis_recon.apply_reconcile_plan(plan, _ReconcileDbAdapter(conn))
            await _send_telegram(_kis_recon.build_apply_result_text(apply_result), dest="personal")

        return {
            "success": True,
            "start": start_date.isoformat(), "end": end_date.isoformat(),
            "kis_execution_count": len(kis_result["rows"]),
            "db_trade_count": len(db_rows),
            "unavailable_days": kis_result["unavailable_days"],
            "missing_in_db": reconcile_result["missing_in_db"],
            "extra_in_db": reconcile_result["extra_in_db"],
            "qty_mismatch": reconcile_result["qty_mismatch"],
            "position_check": position_check,
            "reconcile_plan": plan,
            "plan_hash": plan_hash,
            "fix_preview": fix_preview,
            "apply_result": apply_result,
        }
    except Exception as e:
        return {"success": False, "error": _scrub_kis_msg(e)}


async def _reconcile_dry_run_counts(target_date: date) -> dict:
    """[AT] feat/health-report — 전일 정산 dry-run 건수만 계산한다.
    reconcile_trades_period()과 동일한 KIS 대조 로직(fetch_kis_executions/reconcile/
    build_reconcile_plan)을 재사용하지만, apply_reconcile_plan은 호출하지 않고(읽기 전용,
    apply 절대 금지) 텔레그램 발송도 하지 않는다 — 건수만 돌려줘 health_report가 자체
    요약 줄에 반영한다."""
    token = await get_kis_token()
    if not token:
        raise RuntimeError("KIS 토큰 발급 실패")
    acct = config.kis_account_no.replace("-", "")
    cano = acct[:8]
    acnt_prdt_cd = acct[8:] if len(acct) > 8 else "01"
    tr_id = "VTTC0081R" if config.KIS_IS_PAPER else "TTTC0081R"

    import ssl as _ssl
    _ssl_ctx = _ssl.create_default_context()
    _ssl_ctx.check_hostname = False
    _ssl_ctx.verify_mode = _ssl.CERT_NONE
    async with _aiohttp.ClientSession(connector=_aiohttp.TCPConnector(ssl=_ssl_ctx)) as sess:
        fetch_page = _kis_ccld_page_fetcher(sess, config.kis_base_url, token, cano, acnt_prdt_cd, tr_id)
        kis_result = await _kis_recon.fetch_kis_executions(
            fetch_page, target_date, target_date, sleep_fn=lambda: asyncio.sleep(0.3))

    db_rows = await _fetch_trade_history_for_range(target_date, target_date)
    reconcile_result = _kis_recon.reconcile(kis_result["rows"], db_rows)

    today_kst = datetime.now(KST).date()
    window_start = max(target_date, _kis_recon.RECONCILE_WINDOW_START)
    window_end = min(target_date, today_kst - timedelta(days=1))
    manual_review = []
    if window_start <= window_end:
        plan = _kis_recon.build_reconcile_plan(reconcile_result, window_start, window_end)
        manual_review = plan.get("manual_review") or []

    return {
        "missing_in_db": reconcile_result["missing_in_db"],
        "extra_in_db": reconcile_result["extra_in_db"],
        "qty_mismatch": reconcile_result["qty_mismatch"],
        "manual_review": len(manual_review),
        "unavailable_days": kis_result["unavailable_days"],
    }


@app.api_route("/api/jarvis/knowledge/clean_bad_lessons", methods=["GET", "POST"])
async def clean_bad_lessons():
    """형식을 안 지킨 교훈(인사말이 통째로 저장된 것 등) 정리 — '주간 교훈:' 형식이 아니면서
    너무 길거나(80자+) 인사성 표현이 섞인 lesson 항목을 비활성화"""
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT id, content FROM jarvis_notes WHERE category='lesson' AND is_active=TRUE")
            bad_ids = []
            for r in rows:
                c = r["content"]
                inner = c[5:].strip() if c.startswith("[주간]") else c
                is_proper = inner.startswith("주간 교훈:") or (not c.startswith("[주간]") and c.startswith("교훈:"))
                _greeting_markers = ("주인님", "습니다만", "😊", "안녕하세요")
                if not is_proper or (len(inner) > 150 and any(m in inner for m in _greeting_markers)):
                    bad_ids.append(r["id"])
            if bad_ids:
                await conn.execute(
                    "UPDATE jarvis_notes SET is_active=FALSE WHERE id = ANY($1::int[])", bad_ids)
        return {"success": True, "removed": len(bad_ids), "ids": bad_ids}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.api_route("/api/jarvis/knowledge/clean_placeholders", methods=["GET", "POST"])
async def clean_knowledge_placeholders():
    """정제본에 잘못 저장된 자리채움 문구('없음/추후 추가 필요' 등) 제거"""
    try:
        async with db_pool.acquire() as conn:
            n = await conn.fetchval("""
                WITH del AS (
                    UPDATE jarvis_notes SET is_active=FALSE
                    WHERE category IN ('knowledge_core','knowledge') AND is_active=TRUE
                      AND (content LIKE '%없음%' OR content LIKE '%추후%' OR content LIKE '%추가 필요%'
                           OR content LIKE '%해당 없%' OR content LIKE '%N/A%')
                    RETURNING 1)
                SELECT COUNT(*) FROM del""")
        return {"success": True, "removed": n}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.api_route("/api/jarvis/daily_report/run", methods=["GET", "POST"])
async def run_daily_report():
    await _jarvis_unified_daily_report()
    return {"success": True}


@app.api_route("/api/jarvis/closing_report/run", methods=["GET", "POST"])
async def run_closing_report():
    await _jarvis_closing_report()
    return {"success": True}


@app.api_route("/api/jarvis/weekend_report/run", methods=["GET", "POST"])
async def run_weekend_report():
    await _jarvis_weekend_study_report()
    return {"success": True}


@app.api_route("/api/jarvis/weekly/review/run", methods=["GET", "POST"])
async def run_weekly_review():
    await _jarvis_weekly_review()
    return {"success": True}


@app.api_route("/api/jarvis/weekly/preview/run", methods=["GET", "POST"])
async def run_weekly_preview():
    await _jarvis_weekly_preview()
    return {"success": True}


async def _daily_gate(name: str, today) -> bool:
    """스케줄러 일일 트리거 중복 실행 방지 게이트.
    Redis에 SETNX(nx=True)로 "오늘 이미 실행했는지"를 영구 기록한다. 로컬 Python 변수로만
    추적하면 재배포로 프로세스가 재시작될 때 변수가 초기화되어, 이미 보낸 리포트가 같은 날
    다시 발송되는 문제가 있었다(예: 15:40~15:45 사이 재배포 시 마감 결산 중복 발송).
    True를 반환한 호출만 실행해야 한다(같은 날 두 번째 호출부터는 False)."""
    key = f"jarvis:sched:{name}:{today.isoformat()}"
    if not redis_client:
        return True
    try:
        return bool(await redis_client.set(key, "1", nx=True, ex=48 * 3600))
    except Exception as e:
        logger.warning(f"일일 스케줄 게이트 조회 실패({name}): {e}")
        return True


async def _run_advice_queue():
    """장외 승인 예약(advice:queue) 재생 — 09:01 자동 실행(_jarvis_scheduler)에서 호출.
    AI 자동 실행은 매수를 하지 않는다(PM 정책, [AT] buy-gate-unification) — 이 fix 이전에
    이미 쌓여 있던 매수 command도 건너뛴다. 독립 함수로 뺀 이유: 스케줄러의 09:01~09:06
    시각 게이트/무한루프와 분리해 단위 테스트로 검증하기 위해서다."""
    try:
        while True:
            raw = await redis_client.lpop("advice:queue")
            if not raw:
                break
            q = json.loads(raw if isinstance(raw, str) else raw.decode())
            cmd = q.get("command", "")
            if "매수" in cmd:
                logger.warning(f"🚫 장외 예약 매수 command 건너뜀: {cmd}")
                continue
            sub = await jarvis_chat({"message": cmd, "session_id": "advice", "_no_mirror": True,
                                          "_order_source_tag": "advice_auto"})
            await _send_telegram(f"⏰ 예약 실행: {cmd}\n{sub.get('reply') or sub.get('error')}", dest="personal")
    except Exception as qe:
        logger.warning(f"예약 실행 오류: {qe}")


async def _run_scheduled_job(name: str, scheduled: dtime, coro_func, *args, **kwargs):
    """스케줄러 잡 실행 공통 래퍼 — 시작/종료 시각과 소요시간(초)을 로그 한 줄로 남기고,
    예정 시각 대비 실제 시작 지연이 30초 이상이면 경고 로그를 남긴다([AT] feat/scan-timing).
    잡의 반환값·예외는 그대로 전달하며, 기존 동작은 바꾸지 않는다."""
    start_dt = datetime.now(KST)
    scheduled_dt = start_dt.replace(
        hour=scheduled.hour, minute=scheduled.minute, second=scheduled.second, microsecond=0)
    delay = (start_dt - scheduled_dt).total_seconds()
    logger.info(f"⏱️ [{name}] 시작 — 예정 {scheduled.strftime('%H:%M:%S')} "
                f"실제 {start_dt.strftime('%H:%M:%S')} (지연 {delay:.1f}s)")
    if delay >= 30:
        logger.warning(f"⚠️ [{name}] 시작 지연 {delay:.1f}s (예정 {scheduled.strftime('%H:%M:%S')})")
    t0 = _time.monotonic()
    try:
        return await coro_func(*args, **kwargs)
    finally:
        elapsed = _time.monotonic() - t0
        logger.info(f"⏱️ [{name}] 종료 — 소요 {elapsed:.2f}s")
        if name == "morning_routine":  # [AT] feat/health-report — 점검 리포트용 기록
            try:
                await redis_client.setex(f"health:scan_timing:{start_dt.strftime('%Y-%m-%d')}", 86400 * 7, f"{elapsed:.2f}")
            except Exception:
                pass


async def _morning_routine():
    """08:30 장 시작 전 루틴 본체 — _jarvis_scheduler에서 분리해 _run_scheduled_job
    타이밍 래퍼로 감쌀 수 있게 했다([AT] feat/scan-timing). 내용은 기존과 동일."""
    logger.info("🌅 Jarvis 장 시작 전 루틴")
    await _jarvis_stock_scanner()        # 1. 전종목 스캔 → watchlist 업데이트
    await _jarvis_auto_analysis()         # 2. watchlist ML 예측
    await _jarvis_daily_plan()            # 3. 오늘의 작전 수립 → 캐시
    asyncio.create_task(_manual_collect())  # 4. 뉴스 감성 수집
    asyncio.create_task(_trigger_ohlcv_collect())  # 5. OHLCV 수집 트리거

    # 오늘 공시 확인
    try:
        from data_collector.collectors.dart_collector import DARTCollector
        dart = DARTCollector()
        async with db_pool.acquire() as conn:
            symbols = [r["symbol"] for r in await conn.fetch(
                "SELECT symbol FROM watchlist WHERE is_active=TRUE"
            )]
        await dart.collect_and_alert(symbols, telegram_func=_send_telegram)
    except Exception as e:
        logger.warning(f"공시 확인 실패: {e}")
        # 예외 블록이 삼키던 실패(예: 컨테이너에 data_collector 미포함 ImportError)를 하루 1회
        # 텔레그램으로 올린다([AT] fix/dockerfile-data-collector). 알림 실패는 루틴을 막지 않는다.
        try:
            _today = datetime.now(KST).date()
            if await _daily_gate("dart_check_fail_alert", _today):
                await _send_telegram(
                    f"⚠️ <b>공시 확인 실패</b>\n{type(e).__name__}: {str(e)[:150]}\n"
                    f"(08:30 루틴의 DART 공시 확인 단계. 같은 날 반복 실패는 알리지 않습니다)",
                    dest="personal")
        except Exception as _ae:
            logger.warning(f"공시 확인 실패 알림 전송 실패(무시): {_ae}")


async def _closing_routine():
    """15:40 장 마감 후 루틴 본체 — _jarvis_scheduler에서 분리([AT] feat/scan-timing).
    내용은 기존과 동일."""
    logger.info("🌆 Jarvis 장 마감 후 자동 분석")
    await _jarvis_auto_analysis()
    asyncio.create_task(_manual_collect())  # 장 마감 후 뉴스 수집
    asyncio.create_task(_jarvis_closing_report())  # 마감 리포트 + 내일 전략
    asyncio.create_task(_score_then_review())  # 채점 → 복기 → 교훈 저장


# 코스피/코스닥 업종지수 코드([AT] feat/entry-risk-shadow) — market_index_daily.index_code와
# KIS FID_INPUT_ISCD(업종/지수 조회)가 공유하는 값.
MARKET_INDEX_CODES = {"KOSPI": "0001", "KOSDAQ": "1001"}


async def _collect_market_index_daily() -> dict:
    """장마감 후 1회, 코스피/코스닥 업종지수(현재가·전일대비율)를 KIS에서 조회해
    market_index_daily에 UPSERT한다([AT] feat/entry-risk-shadow, PM 승인) — 관찰 전용,
    다른 작업(매매·리포트)에 영향 없음. 스케줄러 중복 실행(재배포 등)에도 안전하도록
    UNIQUE(date,index_code) 기준 UPSERT를 쓴다.

    지수마다 KISTrader를 새로 만들어 trader._get_token()을 호출하던 이전 구현은,
    KISTrader가 쓰는 common.database.cache.client가 dashboard 프로세스에서는
    connect()된 적이 없어(None) 매번 신규 토큰 발급으로 빠지고, 모의투자 KIS의 토큰
    발급 1분 1회 제한에 걸려 두 번째 지수가 "KIS 토큰 발급 실패"로 실패했다(코드 확인
    완료 — [AT] fix/market-index-shared-token, PM 승인). 이제 KISTrader 인스턴스를
    1개만 만들어 두 지수에 재사용하고, 토큰은 dashboard가 이미 쓰는 get_kis_token()
    (Redis 공유 캐시, 다른 KIS 호출 경로와 동일)으로 받아 trader.access_token에
    주입한다 — trader._get_token()으로 신규 발급하지 않는다. get_kis_token()이 빈
    값이면 두 지수 모두 조회를 시도하지 않고 "토큰 없음" 사유로 기록한다(지수별
    독립 실패였던 기존 fail-open 동작은 토큰 조회 성공 이후 단계에서는 그대로 유지).

    지수별 성공/실패 결과(KIS rt_cd/msg_cd/msg1 또는 예외 요약)를 반환하고, 같은 내용을
    Redis health:index_collect:YYYY-MM-DD(7일 TTL)에도 저장한다([AT]
    fix/market-index-collect, PM 승인) — 헬스리포트 j)와 수동 확인 엔드포인트
    (GET /api/health/market_index)가 이 결과를 읽어 실패 사유를 보여준다."""
    from stock_trader.kis_trader import KISTrader

    today = datetime.now(KST).date()
    results: Dict[str, Any] = {}

    token = await get_kis_token()
    if not token:
        reason = _kis_token_last_error or "토큰 없음"
        logger.warning(f"시장지수 저장 건너뜀(KIS 토큰 없음): {reason}")
        for name in MARKET_INDEX_CODES:
            results[name] = {"ok": False, "error": {"reason": reason}}
    else:
        trader = KISTrader()
        trader.access_token = token
        for name, index_code in MARKET_INDEX_CODES.items():
            try:
                data = await trader.get_index_price(index_code)
                if not data:
                    results[name] = {
                        "ok": False,
                        "error": trader.last_error or {"reason": "조회 실패(원인 미상)"},
                    }
                    continue
                async with db_pool.acquire() as conn:
                    await conn.execute("""
                        INSERT INTO market_index_daily (date, index_code, close, change_rate)
                        VALUES ($1, $2, $3, $4)
                        ON CONFLICT (date, index_code) DO UPDATE
                        SET close = $3, change_rate = $4
                    """, today, index_code, data["close"], data["change_rate"])
                results[name] = {"ok": True, "close": data["close"], "change_rate": data["change_rate"]}
            except Exception as e:
                logger.warning(f"시장지수 저장 실패(무시, 관찰 전용) [{index_code}]: {e}")
                results[name] = {"ok": False, "error": {"reason": f"{type(e).__name__}: {e}"}}

    try:
        await redis_client.setex(
            f"health:index_collect:{today.isoformat()}", 7 * 86400,
            json.dumps(results, ensure_ascii=False))
    except Exception as e:
        logger.warning(f"시장지수 수집 결과 Redis 저장 실패(무시): {e}")

    return results


async def _jarvis_scheduler():
    """Jarvis 자동 분석 스케줄러 — 08:30 장 시작 전 / 15:40 장 마감 후"""
    import asyncio
    from datetime import time as dtime
    logger.info("🕐 Jarvis 스케줄러 시작")

    while True:
        await asyncio.sleep(60)
        from datetime import timezone, timedelta
        KST = timezone(timedelta(hours=9))
        now = datetime.now(KST)
        today = now.date()
        cur_time = now.time().replace(tzinfo=None)

        # 휴장일 달력 범위 초과 — 하루 1회 WARNING 로그 + 개인방 알림
        if is_calendar_stale(today) and await _daily_gate("calendar_stale", today):
            logger.warning(
                f"⚠️ 휴장일 달력 범위 초과 — {today} (달력 커버 범위: ~{CALENDAR_COVERS_THROUGH})")
            await _send_telegram(
                f"⚠️ 휴장일 달력 갱신 필요 — common/market_calendar.py가 {CALENDAR_COVERS_THROUGH}까지만"
                f" 반영되어 있습니다. KRX 공식 휴장일을 확인해 갱신해주세요.",
                dest="personal")

        # 통합 일일보고 (매일 21:00 — 코인 반영. 주말·휴장일은 함수 내부에서 건너뜀)
        if dtime(21, 0) <= cur_time <= dtime(21, 5) and await _daily_gate("daily_report", today):
            asyncio.create_task(_run_scheduled_job("daily_report", dtime(21, 0), _jarvis_unified_daily_report))
            # 장기 기억 이관 (하루 1일치)
            asyncio.create_task(_run_scheduled_job("summarize_old_chats", dtime(21, 0), _summarize_old_chats))

        # 관심종목(우선순위) 15분마다 확인 — 장중에만
        if (now.weekday() < 5 and is_trading_day(today)
                and dtime(9, 0) <= cur_time <= dtime(15, 30) and now.minute % 15 == 0):
            asyncio.create_task(_priority_watch_check())

        if now.weekday() >= 5 or not is_trading_day(today):
            # 주말 스터디: 토 10:00 주간복습 / 일 20:00 다음주예습 (휴장일이면 평일이라 아래 두 조건 모두 해당 없음)
            if now.weekday() == 5 and dtime(10, 0) <= cur_time <= dtime(10, 5) \
                    and await _daily_gate("wk_review", today):
                async def _sat_study():
                    await _jarvis_weekly_review()
                    await _jarvis_knowledge_curate()
                asyncio.create_task(_run_scheduled_job("wk_review", dtime(10, 0), _sat_study))
            if now.weekday() == 6 and dtime(20, 0) <= cur_time <= dtime(20, 5) \
                    and await _daily_gate("wk_preview", today):
                asyncio.create_task(_run_scheduled_job("wk_preview", dtime(20, 0), _jarvis_weekly_preview))
            continue

        # 장외 승인 예약 실행 (09:01)
        if dtime(9, 1) <= cur_time <= dtime(9, 6) and await _daily_gate("queue_run", today):
            asyncio.create_task(_run_scheduled_job("advice_queue", dtime(9, 1), _run_advice_queue))

        # 자비스 능동 제안 (11:00 / 14:00)
        if dtime(11, 0) <= cur_time <= dtime(11, 5) and await _daily_gate("adv_11", today):
            asyncio.create_task(_run_scheduled_job("proactive_advice_11", dtime(11, 0), _jarvis_proactive_advice))
        if dtime(14, 0) <= cur_time <= dtime(14, 5) and await _daily_gate("adv_14", today):
            asyncio.create_task(_run_scheduled_job("proactive_advice_14", dtime(14, 0), _jarvis_proactive_advice))

        # 장중 보충 스캔 (09:30 / 10:30 / 13:00) — 새 거래량 상위 종목 감시 추가
        if dtime(9, 30) <= cur_time <= dtime(9, 35) and await _daily_gate("scan_0930", today):
            asyncio.create_task(_run_scheduled_job("intraday_scan_0930", dtime(9, 30), _intraday_scan))
        if dtime(10, 30) <= cur_time <= dtime(10, 35) and await _daily_gate("scan_1030", today):
            asyncio.create_task(_run_scheduled_job("intraday_scan_1030", dtime(10, 30), _intraday_scan))
        if dtime(13, 0) <= cur_time <= dtime(13, 5) and await _daily_gate("scan_1300", today):
            asyncio.create_task(_run_scheduled_job("intraday_scan_1300", dtime(13, 0), _intraday_scan))

        if dtime(8, 30) <= cur_time <= dtime(8, 35) and await _daily_gate("morning", today):
            await _run_scheduled_job("morning_routine", dtime(8, 30), _morning_routine)

        if dtime(15, 40) <= cur_time <= dtime(15, 45) and await _daily_gate("closing", today):
            await _run_scheduled_job("closing_routine", dtime(15, 40), _closing_routine)

        # 시장지수(코스피/코스닥) 일별 저장 (15:41~16:30, [AT] feat/entry-risk-shadow,
        # 창 확대는 fix/market-index-collect, PM 승인) — 장마감 후 1회, _daily_gate로
        # 하루 1회만 실행된다. closing_routine을 await로 실행해 지연되면 원래 좁은 창
        # (15:41~15:44)을 놓칠 수 있었던 문제를 창을 16:30까지 넓혀 완화한다.
        if dtime(15, 41) <= cur_time <= dtime(16, 30) and await _daily_gate("market_index_daily", today):
            asyncio.create_task(_run_scheduled_job(
                "market_index_daily", dtime(15, 41), _collect_market_index_daily))

        # 자동 점검 리포트 (09:40 / 15:45, [AT] feat/health-report) — 읽기 전용, 텔레그램 발송
        if dtime(9, 40) <= cur_time <= dtime(9, 45) and await _daily_gate("health_report_0940", today):
            asyncio.create_task(_run_scheduled_job(
                "health_report_0940", dtime(9, 40), _build_and_maybe_send_health_report, send=True))
        if dtime(15, 45) <= cur_time <= dtime(15, 50) and await _daily_gate("health_report_1545", today):
            asyncio.create_task(_run_scheduled_job(
                "health_report_1545", dtime(15, 45), _build_and_maybe_send_health_report, send=True))


@app.on_event("shutdown")
async def shutdown():
    if db_pool:
        await db_pool.close()
    if redis_client:
        await redis_client.close()


# ── 정적 파일 ───────────────────────────────────────────
app.mount("/static", StaticFiles(directory="static"), name="static")


POST_EXIT_COLLECT_TRADING_DAYS = 10


def _post_exit_cutoff_date(today: date, n: int = POST_EXIT_COLLECT_TRADING_DAYS) -> date:
    """today 포함 n거래일 전 날짜(주말·휴장일 건너뜀). 이 날짜(KST) 이후 거래가 있으면 '최근 거래'."""
    d = today
    for _ in range(n):
        d = protective_rules.prev_trading_day(d)
    return d


async def _recently_traded_symbols(conn, n: int = POST_EXIT_COLLECT_TRADING_DAYS,
                                   today: Optional[date] = None) -> Optional[set]:
    """최근 n거래일 안에 stock_trader가 거래(BUY/SELL)한 종목 집합([AT] fix/post-exit-collect).
    청산해 '보유 중'이 아니게 된 종목도 일봉 수집을 n거래일 더 유지하기 위한 보호 대상이다.
    조회 실패 시 None — 호출부는 반드시 비활성화를 건너뛰어야 한다(실패를 '최근 거래 없음'으로
    오판하면 수집이 끊긴다)."""
    try:
        cutoff = _post_exit_cutoff_date(today or datetime.now(KST).date(), n)
        rows = await conn.fetch("""
            SELECT DISTINCT symbol FROM trade_history
            WHERE bot='stock_trader' AND asset_type='stock'
              AND (ts AT TIME ZONE 'Asia/Seoul')::date >= $1
        """, cutoff)
        return {r["symbol"] for r in rows if r["symbol"]}
    except Exception as e:
        logger.warning(f"최근 거래 종목 조회 실패 — 감시종목 비활성화 건너뜀(보수적 처리): {e}")
        return None


async def _cleanup_scanner_watchlist() -> int:
    """스캐너가 넣은 종목 중 보유하지 않은 것 비활성화. 반환: 해제 수"""
    held = set()
    try:
        pos_res = await get_stock_positions()
        if pos_res.get("success"):
            held = {p["symbol"] for p in pos_res.get("data", []) if p.get("symbol")}
    except Exception:
        pass
    async with db_pool.acquire() as conn:
        # 최근 10거래일 거래 종목은 청산했어도 유지한다. 조회 실패(None)면 아무것도 해제하지 않는다.
        recent = await _recently_traded_symbols(conn)
        if recent is None:
            return 0
        rows = await conn.fetch(
            "SELECT symbol FROM watchlist WHERE is_active=TRUE AND added_by='jarvis_scanner'"
        )
        n = 0
        for r in rows:
            if r["symbol"] not in held and r["symbol"] not in recent:
                await conn.execute(
                    "UPDATE watchlist SET is_active=FALSE, updated_at=NOW() WHERE symbol=$1", r["symbol"]
                )
                n += 1
    return n


@app.api_route("/api/jarvis/plan/run", methods=["GET", "POST"])
async def run_daily_plan_now():
    """오늘의 작전 수동 수립 (점심 테스트용)"""
    try:
        await _jarvis_daily_plan()
        cached = await redis_client.get("jarvis:daily_plan")
        plan = cached if isinstance(cached, str) else (cached or b"").decode()
        return {"success": bool(plan), "plan": plan[:1500]}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.api_route("/api/journal/score/run", methods=["GET", "POST"])
async def run_score_now():
    """오늘 판단 채점 수동 실행"""
    try:
        summary = await _score_journal()
        return {"success": bool(summary), "summary": summary or "채점 대상 없음"}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.api_route("/api/jarvis/review/run", methods=["GET", "POST"])
async def run_review_now():
    """복기 수동 실행"""
    try:
        await _jarvis_evening_review()
        return {"success": True}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.api_route("/api/watchlist/cleanup", methods=["GET", "POST"])
async def watchlist_cleanup():
    """잔재 감시종목 즉시 정리 (보유 종목 제외)"""
    try:
        n = await _cleanup_scanner_watchlist()
        async with db_pool.acquire() as conn:
            remain = await conn.fetchval("SELECT COUNT(*) FROM watchlist WHERE is_active=TRUE")
        await _send_telegram(f"🧹 감시종목 정리: {n}개 해제, 활성 {remain}개 남음", dest="personal")
        return {"success": True, "deactivated": n, "remaining": remain}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.api_route("/api/scan/run", methods=["GET", "POST"])
async def run_scan_now():
    """수동 스캔 트리거 — 08:30 안 기다리고 즉시 실행"""
    try:
        await _jarvis_stock_scanner()
        # 결과 조회
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT symbol, name, reason FROM watchlist WHERE is_active=TRUE ORDER BY updated_at DESC LIMIT 30"
            )
        # 텔레그램 결과 전송 (수동 스캔용)
        try:
            now_str = datetime.now(KST).strftime("%m/%d %H:%M")
            if rows:
                msg = f"📋 수동 스캔 결과 [{now_str}]\n감시종목 {len(rows)}개:\n"
                for r in rows[:15]:
                    msg += f"· {r['name']}({r['symbol']})\n"
                if len(rows) > 15:
                    msg += f"...외 {len(rows)-15}개"
            else:
                msg = f"📋 수동 스캔 결과 [{now_str}]\n감시종목 없음"
            await _send_telegram(msg, dest="personal")
        except Exception as te:
            logger.warning(f"수동 스캔 텔레그램 전송 실패: {te}")
        return {"success": True, "count": len(rows),
                "watchlist": [{"symbol": r["symbol"], "name": r["name"], "reason": r["reason"]} for r in rows]}
    except Exception as e:
        return {"success": False, "error": str(e)}

@app.get("/", response_class=HTMLResponse)
async def root(request: Request):
    """기기 자동 감지: PC → /pc 화면, 모바일 → 모바일 홈"""
    ua = (request.headers.get("user-agent") or "").lower()
    is_mobile = any(k in ua for k in ("iphone", "android", "mobile", "ipad"))
    if not is_mobile:
        with open("static/pc/index.html", encoding="utf-8") as f:
            return f.read()
    with open("static/home.html", encoding="utf-8") as f:
        return f.read()

@app.get("/home", response_class=HTMLResponse)
async def home_page():
    with open("static/home.html", encoding="utf-8") as f:
        return f.read()


@app.get("/stock", response_class=HTMLResponse)
async def stock():
    with open("static/stock.html", encoding="utf-8") as f:
        return f.read()


@app.get("/strategy", response_class=HTMLResponse)
async def strategy():
    with open("static/strategy.html", encoding="utf-8") as f:
        return f.read()

@app.get("/logs", response_class=HTMLResponse)
async def logs():
    with open("static/logs.html", encoding="utf-8") as f:
        return f.read()


@app.get("/stark", response_class=HTMLResponse)
async def stark():
    with open("static/stark.html", encoding="utf-8") as f:
        return f.read()


@app.get("/stock.html", response_class=HTMLResponse)
async def stock_html():
    with open("static/stock.html", encoding="utf-8") as f:
        return f.read()

@app.get("/strategy.html", response_class=HTMLResponse)
async def strategy_html():
    with open("static/strategy.html", encoding="utf-8") as f:
        return f.read()

@app.get("/logs.html", response_class=HTMLResponse)
async def logs_html():
    with open("static/logs.html", encoding="utf-8") as f:
        return f.read()

@app.get("/stark.html", response_class=HTMLResponse)
async def stark_html():
    with open("static/stark.html", encoding="utf-8") as f:
        return f.read()

# [AT] fix/minute-candle-collector — stock_ohlcv 신형/구형 행 구분.
# 구형(~2026-12-24): ts = KST 벽시계 숫자가 UTC 라벨로 저장돼 항상 created_at 보다 약 9시간 뒤(실측 8:58~9:00)이고,
#   open/high/low 는 현재가 조회의 당일 누적값(또는 0)이라 분봉이 아니다.
# 신형: ts = KIS 분봉의 KST 시각을 tz-aware 로 저장한 진짜 시각이라 확정 후 insert 되므로 항상 ts <= created_at.
# 기준선 테이블·컬럼을 새로 만들지 않고 행 자체의 성질로 구분한다. 시·고·저·종가 0 이하 행도 같이 제외한다.
OHLCV_TRUE_MINUTE_SQL = "ts <= created_at AND open > 0 AND high > 0 AND low > 0 AND close > 0"


# ── API 엔드포인트 ──────────────────────────────────────

# ── ML / 백테스트 API ──────────────────────────────────
@app.get("/api/ml/indicators/{symbol}")
async def get_indicators(symbol: str, limit: int = 100):
    """종목의 기술적 지표 계산"""
    try:
        from ml.indicators import calculate_all
        if not db_pool:
            return {"success": False, "error": "DB 연결 없음"}
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                f"SELECT * FROM stock_ohlcv WHERE symbol=$1 AND {OHLCV_TRUE_MINUTE_SQL} ORDER BY ts DESC LIMIT $2",
                symbol, limit
            )
        if not rows:
            return {"success": False, "error": "데이터 없음"}
        ohlcv = [{"ts": str(r["ts"]), "open": r["open"], "high": r["high"],
                  "low": r["low"], "close": r["close"], "volume": r["volume"]}
                 for r in reversed(rows)]
        indicators = calculate_all(ohlcv)
        return {"success": True, "symbol": symbol, "data": indicators}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.post("/api/ml/backtest")
async def run_backtest(request: Request):
    """백테스트 실행"""
    try:
        from ml.backtest import Backtest

        body = await request.json()
        symbol   = body.get("symbol", "005930")
        strategy = body.get("strategy", "ma_cross")
        params   = body.get("params", {})
        capital  = int(body.get("capital", 10_000_000))

        if not db_pool:
            return {"success": False, "error": "DB 연결 없음"}
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM stock_daily_ohlcv WHERE symbol=$1 AND close > 0 ORDER BY ts ASC",
                symbol
            )
        if len(rows) < 60:
            return {"success": False, "error": f"데이터 부족 ({len(rows)}개, 최소 60개 필요)"}
        ohlcv = [{"ts": str(r["ts"]), "open": float(r["open"]), "high": float(r["high"]),
                  "low": float(r["low"]), "close": float(r["close"]), "volume": float(r["volume"])}
                 for r in rows]

        bt = Backtest(initial_capital=capital)

        if strategy == "ma_cross":
            result = bt.run_ma_cross(
                ohlcv,
                short=int(params.get("short", 5)),
                long=int(params.get("long", 20)),
                stop_loss=float(params.get("stop_loss", -0.02)),
                take_profit=float(params.get("take_profit", 0.05)),
                buy_amount=int(params.get("buy_amount", 500000))
            )
        elif strategy == "rsi":
            result = bt.run_rsi(
                ohlcv,
                period=int(params.get("period", 14)),
                entry=float(params.get("entry", 30)),
                exit_=float(params.get("exit", 70)),
                stop_loss=float(params.get("stop_loss", -0.03)),
                buy_amount=int(params.get("buy_amount", 500000))
            )
        elif strategy == "optimize":
            result = bt.optimize_ma_cross(ohlcv, buy_amount=int(params.get("buy_amount", 500000)))
            return {"success": True, "strategy": "optimize", "data": result}
        else:
            return {"success": False, "error": f"알 수 없는 전략: {strategy}"}

        return {"success": True, "strategy": strategy, "symbol": symbol,
                "data": result.to_dict()}

    except Exception as e:
        logger.error(f"백테스트 오류: {e}")
        return {"success": False, "error": str(e)}


@app.get("/api/ml/features/{symbol}")
async def get_features(symbol: str, limit: int = 200):
    """피처 엔지니어링 결과"""
    try:
        from ml.features import build_features, feature_summary

        if not db_pool:
            return {"success": False, "error": "DB 연결 없음"}
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                f"SELECT * FROM stock_ohlcv WHERE symbol=$1 AND {OHLCV_TRUE_MINUTE_SQL} ORDER BY ts DESC LIMIT $2",
                symbol, limit
            )
        if len(rows) < 70:
            return {"success": False, "error": f"데이터 부족 ({len(rows)}개)"}
        ohlcv = [{"ts": str(r["ts"]), "open": float(r["open"]), "high": float(r["high"]),
                  "low": float(r["low"]), "close": float(r["close"]), "volume": float(r["volume"])}
                 for r in reversed(rows)]

        features = build_features(ohlcv)
        summary = feature_summary(features)

        return {"success": True, "symbol": symbol,
                "summary": summary, "data": features[-20:]}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.post("/api/ml/train/{symbol}")
async def train_model(symbol: str):
    """종목 ML 모델 학습"""
    try:
        from ml.model import MLModelManager
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM stock_daily_ohlcv WHERE symbol=$1 AND close > 0 ORDER BY ts ASC",
                symbol
            )
        if len(rows) < 70:
            return {"success": False, "error": f"데이터 부족 ({len(rows)}개, 최소 70개 필요)"}

        ohlcv = [{"ts": str(r["ts"]), "open": float(r["open"]), "high": float(r["high"]),
                  "low": float(r["low"]), "close": float(r["close"]), "volume": float(r["volume"])}
                 for r in rows]

        manager = MLModelManager(db_pool)
        result = await manager.train(symbol, ohlcv)
        return result
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.post("/api/ml/train-all")
async def train_all_models():
    """전체 감시 종목 ML 모델 일괄 학습 + 예측"""
    try:
        from ml.model import MLModelManager

        # watchlist에서 종목 조회
        try:
            async with db_pool.acquire() as conn:
                rows = await conn.fetch("SELECT symbol FROM watchlist WHERE is_active=TRUE ORDER BY created_at")
            symbols = [r["symbol"] for r in rows]
        except Exception:
            symbols = []

        if not symbols:
            symbols = config.STOCK_SYMBOLS

        manager = MLModelManager(db_pool)
        results = []

        for symbol in symbols:
            try:
                async with db_pool.acquire() as conn:
                    rows = await conn.fetch(
                        "SELECT * FROM stock_daily_ohlcv WHERE symbol=$1 AND close > 0 ORDER BY ts ASC",
                        symbol
                    )
                if len(rows) < 70:
                    results.append({"symbol": symbol, "success": False, "error": f"데이터 부족 ({len(rows)}개)"})
                    continue

                ohlcv = [{"ts": str(r["ts"]), "open": float(r["open"]), "high": float(r["high"]),
                          "low": float(r["low"]), "close": float(r["close"]), "volume": float(r["volume"])}
                         for r in rows]

                # 학습
                train_result = await manager.train(symbol, ohlcv)
                if not train_result.get("success"):
                    results.append({"symbol": symbol, **train_result})
                    continue

                # 예측 (학습 직후 바로 실행 → DB 저장)
                pred_result = await manager.predict(symbol, ohlcv)
                signal = pred_result.get("signal", "-") if pred_result.get("success") else "-"
                buy_prob = pred_result.get("buy_prob", 0) if pred_result.get("success") else 0

                results.append({
                    "symbol": symbol,
                    "success": True,
                    "accuracy": train_result.get("accuracy", 0),
                    "samples": train_result.get("samples", 0),
                    "signal": signal,
                    "buy_prob": buy_prob,
                })
                logger.info(f"✅ [{symbol}] 학습+예측 완료: {train_result.get('accuracy')}% / {signal}")

            except Exception as e:
                results.append({"symbol": symbol, "success": False, "error": str(e)})
                logger.error(f"❌ [{symbol}] 실패: {e}")

        success_count = sum(1 for r in results if r.get("success"))
        return {
            "success": True,
            "total": len(symbols),
            "trained": success_count,
            "failed": len(symbols) - success_count,
            "results": results
        }
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.get("/api/ml/predict/{symbol}")
async def predict_signal(symbol: str):
    """종목 매수/매도 신호 예측"""
    try:
        from ml.model import MLModelManager
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM stock_daily_ohlcv WHERE symbol=$1 AND close > 0 ORDER BY ts ASC",
                symbol
            )
        if len(rows) < 70:
            return {"success": False, "error": f"데이터 부족 ({len(rows)}개)"}

        ohlcv = [{"ts": str(r["ts"]), "open": float(r["open"]), "high": float(r["high"]),
                  "low": float(r["low"]), "close": float(r["close"]), "volume": float(r["volume"])}
                 for r in rows]

        manager = MLModelManager(db_pool)
        result = await manager.predict(symbol, ohlcv)
        return result
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.get("/api/ml/predictions")
async def get_all_predictions():
    """모든 종목 최신 ML 예측 (종목명 포함)"""
    try:
        from ml.model import MLModelManager
        manager = MLModelManager(db_pool)
        predictions = await manager.get_all_predictions()

        # watchlist에서 종목명 매핑
        try:
            async with db_pool.acquire() as conn:
                wl = await conn.fetch("SELECT symbol, name FROM watchlist WHERE is_active=TRUE")
            name_map = {r["symbol"]: r["name"] for r in wl}
            for p in predictions:
                if not p.get("name"):
                    p["name"] = name_map.get(p["symbol"], p["symbol"])
        except Exception:
            pass

        return {"success": True, "data": predictions}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.get("/api/learn/stats")
async def learn_stats():
    """학습 데이터 현황 통계"""
    try:
        result = {}
        if db_pool:
            async with db_pool.acquire() as conn:
                # 주식 OHLCV
                stock_cnt = await conn.fetchval("SELECT COUNT(*) FROM stock_ohlcv")
                stock_min = await conn.fetchval("SELECT MIN(ts) FROM stock_ohlcv")
                stock_max = await conn.fetchval("SELECT MAX(ts) FROM stock_ohlcv")
                stock_syms = await conn.fetchval("SELECT COUNT(DISTINCT symbol) FROM stock_ohlcv")

                # 코인 OHLCV
                crypto_cnt = await conn.fetchval("SELECT COUNT(*) FROM crypto_ohlcv")
                crypto_min = await conn.fetchval("SELECT MIN(ts) FROM crypto_ohlcv")
                crypto_max = await conn.fetchval("SELECT MAX(ts) FROM crypto_ohlcv")
                crypto_syms = await conn.fetchval("SELECT COUNT(DISTINCT pair) FROM crypto_ohlcv")

            result = {
                "stock_candles": stock_cnt or 0,
                "stock_symbols": stock_syms or 0,
                "stock_period": f"{stock_min.strftime('%m/%d') if stock_min else '-'} ~ {stock_max.strftime('%m/%d') if stock_max else '-'}",
                "stock_last": stock_max.strftime('%H:%M') if stock_max else '-',
                "crypto_candles": crypto_cnt or 0,
                "crypto_symbols": crypto_syms or 0,
                "crypto_period": f"{crypto_min.strftime('%m/%d') if crypto_min else '-'} ~ {crypto_max.strftime('%m/%d') if crypto_max else '-'}",
                "crypto_last": crypto_max.strftime('%H:%M') if crypto_max else '-',
            }
        return {"success": True, "data": result}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.get("/api/status")
async def get_status():
    """봇 상태 조회 (Redis)"""
    try:
        raw = await redis_client.hgetall("bot:status")
        status = {k: json.loads(v) for k, v in raw.items()}
        return {"success": True, "data": status}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.get("/api/price/{symbol}")
async def get_single_price(symbol: str):
    """단일 종목/코인 실시간 시세 조회 (Jarvis Tool용)"""
    try:
        symbol = symbol.upper()

        # 코인 (KRW- 포함)
        if "KRW-" in symbol or symbol in ["BTC","ETH","XRP","SOL","ADA","DOGE"]:
            pair = symbol if "KRW-" in symbol else f"KRW-{symbol}"
            cached = await redis_client.get("crypto:prices")
            if cached:
                prices = json.loads(cached)
                if pair in prices:
                    p = prices[pair]
                    return {
                        "success": True,
                        "symbol": pair,
                        "price": p["price"],
                        "change_rate": p.get("change_rate", 0),
                        "type": "crypto"
                    }

        # 주식 - KIS API 직접 호출 (stock_trader 모듈 없이)
        import aiohttp as http
        base_url = config.kis_base_url

        # 토큰 발급 — 공용 캐시(get_kis_token) 재사용, 매 호출마다 재발급하지 않음
        token = await get_kis_token()
        if not token:
            return {"success": False, "error": "KIS 토큰 발급 실패"}

        async with http.ClientSession() as sess:
            # 현재가 조회
            headers = {
                "authorization": f"Bearer {token}",
                "appkey": config.kis_app_key,
                "appsecret": config.kis_app_secret,
                "tr_id": "FHKST01010100",
                "custtype": "P",
            }
            params = {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": symbol}
            price_res = await sess.get(
                f"{base_url}/uapi/domestic-stock/v1/quotations/inquire-price",
                headers=headers, params=params
            )
            data = await price_res.json()
            output = data.get("output", {})
            price = int(output.get("stck_prpr", 0))
            change_rate = float(output.get("prdy_ctrt", 0))
            name = output.get("hts_kor_isnm", symbol)

        if price > 0:
            return {
                "success": True,
                "symbol": symbol,
                "name": name,
                "price": price,
                "change_rate": change_rate,
                "type": "stock"
            }

        return {"success": False, "error": "시세 조회 실패"}
    except Exception as e:
        return {"success": False, "error": str(e)}



_WARM_CHART_GAP = 0.3        # 워머 차트 종목 사이 간격(초) — KIS 초당 제한이 사용자 클릭 조회를 밀어내지 않게
_WARM_CHART_INTERVAL = 240   # 마지막 선적재 후 이 시간(초, monotonic)이 지나면 다시 선적재 (차트 캐시 TTL 300초보다 짧게)
_WARM_CHART_MAX = 12         # 선적재 최대 종목수 (전체 보유종목 대상, 순차 호출)


async def _warm_position_charts(positions: list) -> None:
    """보유종목 전체(최대 _WARM_CHART_MAX개) 일봉 차트를 순차로 캐시에 선적재하고 결과를 info 로그로 남긴다.
    순차 호출이라 KIS 동시 호출 슬롯(_KIS_QUOTE_SEM, 2개)을 한 번에 1개만, 호출 1건 동안만 잡는다."""
    targets = [p_["symbol"] for p_ in (positions or []) if isinstance(p_, dict) and p_.get("symbol")][:_WARM_CHART_MAX]
    if not targets:
        return
    t0 = _time.monotonic()
    filled = failed = 0
    for i, sym in enumerate(targets):
        if i:
            await asyncio.sleep(_WARM_CHART_GAP)
        try:
            res = await get_chart_data(sym, 90, "D")
            if isinstance(res, dict) and res.get("success") is not False and res.get("data"):
                filled += 1
            else:
                failed += 1
        except Exception as e:  # 한 종목 실패가 나머지 종목 선적재를 막지 않게
            failed += 1
            logger.warning(f"캐시 워머 차트 실패: {type(e).__name__}: {_scrub_kis_msg(e)[:120]}")
    took = _time.monotonic() - t0
    logger.info(f"캐시 워머 차트 선적재: 성공 {filled}/{len(targets)}종목 실패 {failed} "
                f"소요 {took:.1f}s 종목당 {took / len(targets):.2f}s")


async def _cache_warmer():
    """백그라운드 캐시 워머: 첫 진입도 캐시 히트되도록 핵심 데이터 선적재
    (KIS 요청 제한을 stock_trader 봇과 공유하므로 호출 최소화)"""
    await asyncio.sleep(5)
    last_warm = None  # 마지막 차트 선적재 시작 시각 (time.monotonic 기준, None이면 아직 안 함)
    while True:
        hot = False  # 시간 계산 전에 예외가 나도 아래 sleep에서 참조 가능하도록 안전한 기본값
        try:
            now = datetime.now(KST)
            hot = now.weekday() < 5 and dtime(8, 50) <= now.time().replace(tzinfo=None) <= dtime(15, 40)
            await get_market_index()
            pos = await get_stock_positions()
            await get_stock_prices()
            # 차트는 경과 시간 기준(장중/장외 동일)으로 선적재: TTL(300초)이 끝나기 전에 갱신
            if last_warm is None or _time.monotonic() - last_warm >= _WARM_CHART_INTERVAL:
                last_warm = _time.monotonic()
                await _warm_position_charts(pos.get("data") or [])
        except Exception as e:
            # 한 번의 예외가 워머 루프를 죽이지 않게 하고 사유를 남긴다 (계좌번호·키 마스킹)
            logger.warning(f"캐시 워머 사이클 오류(다음 주기에 재시도): {type(e).__name__}: {_scrub_kis_msg(e)[:200]}")
        await asyncio.sleep(18 if hot else 60)


def ttl_for(period: str) -> int:
    return _minute_raw_ttl() if str(period).lower().endswith("m") else 300


async def _rcache(key: str, ttl: int, fn):
    """Redis JSON 캐시: 히트 시 즉시 반환, 미스 시 fn() 실행 후 저장 (실패·빈 응답은 캐시하지 않음)"""
    try:
        if redis_client:
            c = await redis_client.get(key)
            if c:
                return json.loads(c if isinstance(c, str) else c.decode())
    except Exception:
        pass
    res = await fn()
    try:
        if redis_client and isinstance(res, dict) and res.get("success") is not False and not res.get("stale"):
            d = res.get("data")
            acc = res.get("account")
            # data와 account 둘 다 확인 — 계좌 정보만 비어도 캐시하지 않음
            data_empty = d is None or d == {} or d == [] or (isinstance(d, dict) and not d)
            account_present = "account" in res
            account_empty = account_present and (acc is None or acc == {})
            is_empty = data_empty or account_empty
            if not is_empty:
                await redis_client.setex(key, ttl, json.dumps(res, default=str))
    except Exception:
        pass
    return res

@app.get("/api/market/index")
async def get_market_index():
    return await _rcache("cache:market:index", 20, lambda: _get_market_index_raw())


async def _get_market_index_raw():
    """코스피/코스닥 지수 조회 (KIS API)"""
    try:
        import aiohttp as http
        import ssl

        ssl_ctx = ssl.create_default_context()
        ssl_ctx.check_hostname = False
        ssl_ctx.verify_mode = ssl.CERT_NONE
        connector = http.TCPConnector(ssl=ssl_ctx)

        # 지수 조회는 실전 API만 가능 (모의투자 불가)
        real_url = "https://openapi.koreainvestment.com:9443"
        real_key = config.KIS_APP_KEY
        real_secret = config.KIS_APP_SECRET

        async with http.ClientSession(connector=connector) as sess:
            # 실전 토큰 Redis 캐시 우선
            token = ""
            try:
                cached = await redis_client.get("kis:real_token")
                if cached:
                    token = cached if isinstance(cached, str) else cached.decode()
            except:
                pass

            if not token:
                res = await sess.post(f"{real_url}/oauth2/tokenP", json={
                    "grant_type": "client_credentials",
                    "appkey": real_key,
                    "appsecret": real_secret,
                })
                token = (await res.json()).get("access_token", "")
                if token:
                    try:
                        await redis_client.setex("kis:real_token", 82800, token)
                    except:
                        pass
            if not token:
                return {"success": False, "error": "토큰 발급 실패"}

            headers = {
                "authorization": f"Bearer {token}",
                "appkey": real_key,
                "appsecret": real_secret,
                "tr_id": "FHPUP02100000",
                "custtype": "P",
            }

            result = {}
            for code, name in [("0001", "KOSPI"), ("1001", "KOSDAQ")]:
                params = {
                    "FID_COND_MRKT_DIV_CODE": "U",
                    "FID_INPUT_ISCD": code,
                }
                r = await sess.get(
                    f"{real_url}/uapi/domestic-stock/v1/quotations/inquire-index-price",
                    headers=headers, params=params
                )
                data = await r.json()
                output = data.get("output", {})
                price = float(output.get("bstp_nmix_prpr", 0) or 0)
                change = float(output.get("bstp_nmix_prdy_ctrt", 0) or 0)
                if price > 0:
                    result[name] = {
                        "price": round(price, 2),
                        "change_rate": round(change, 2),
                        "change": float(output.get("bstp_nmix_prdy_vrss", 0) or 0),
                    }

        return {"success": True, "data": result}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.get("/api/prices/stock")
async def get_stock_prices():
    return await _rcache("cache:prices:stock", 5, lambda: _get_stock_prices_raw())


async def _get_stock_prices_raw():
    """주식 실시간 시세 (Redis) — watchlist 기준"""
    try:
        # watchlist에서 종목 조회
        try:
            async with db_pool.acquire() as conn:
                rows = await conn.fetch(
                    "SELECT symbol, name FROM watchlist WHERE is_active=TRUE ORDER BY created_at"
                )
            symbols = [(r["symbol"], r["name"]) for r in rows]
        except Exception:
            symbols = [(s, s) for s in config.STOCK_SYMBOLS]

        if not symbols:
            symbols = [(s, s) for s in config.STOCK_SYMBOLS]

        prices = {}
        for symbol, name in symbols:
            val = await redis_client.get(f"stock:price:{symbol}")
            if val:
                data = json.loads(val)
                data["name"] = name or symbol
                prices[symbol] = data
            else:
                # Redis에 없으면 DB에서 최신 시세 조회
                try:
                    async with db_pool.acquire() as conn:
                        # 신형 분봉이 있으면 최신 거래일의 분봉을 일 단위로 집계해 시/고/저/누적거래량을 만든다
                        # (분봉 한 개의 OHLC 를 당일 시·고·저가로 내보내지 않기 위함). 없으면 종전 쿼리(구형 행)로 폴백한다.
                        row = await conn.fetchrow(f"""
                            SELECT (array_agg(close ORDER BY ts DESC))[1] AS close,
                                   (array_agg(open ORDER BY ts ASC))[1] AS open,
                                   MAX(high) AS high, MIN(low) AS low, SUM(volume) AS volume
                            FROM stock_ohlcv
                            WHERE symbol=$1 AND {OHLCV_TRUE_MINUTE_SQL}
                              AND (ts AT TIME ZONE 'Asia/Seoul')::date = (
                                  SELECT (MAX(ts) AT TIME ZONE 'Asia/Seoul')::date FROM stock_ohlcv
                                  WHERE symbol=$1 AND {OHLCV_TRUE_MINUTE_SQL})
                        """, symbol)
                        if not row or not row["close"]:
                            row = await conn.fetchrow(
                                "SELECT close, open, high, low, volume FROM stock_ohlcv WHERE symbol=$1 AND close>0 ORDER BY ts DESC LIMIT 1",
                                symbol
                            )
                    if row:
                        prices[symbol] = {
                            "symbol": symbol,
                            "name": name or symbol,
                            "price": row["close"],
                            "open": row["open"],
                            "high": row["high"],
                            "low": row["low"],
                            "volume": row["volume"],
                            "change_rate": 0,
                        }
                except Exception:
                    pass

        return {"success": True, "data": prices}
    except Exception as e:
        return {"success": False, "error": str(e)}


COIN_NAMES = {'KRW-BTC': '비트코인', 'KRW-ETH': '이더리움', 'KRW-SOL': '솔라나', 'KRW-XRP': '리플', 'KRW-ADA': '에이다', 'KRW-DOGE': '도지코인', 'KRW-AVAX': '아발란체', 'KRW-DOT': '폴카닷', 'KRW-MATIC': '폴리곤', 'KRW-LINK': '체인링크', 'KRW-SUI': '수이', 'KRW-TRX': '트론', 'KRW-SHIB': '시바이누', 'KRW-ARB': '아비트럼', 'KRW-OP': '옵티미즘', 'KRW-NEAR': '니어', 'KRW-APT': '앱토스', 'KRW-FIL': '파일코인', 'KRW-SAND': '샌드박스', 'KRW-AXS': '엑시인피니티'}


@app.get("/api/trades")
async def get_trades(limit: int = 50, bot: str = None):
    """매매 이력 조회 (PostgreSQL)"""
    try:
        async with db_pool.acquire() as conn:
            if bot:
                rows = await conn.fetch("""
                    SELECT * FROM trade_history
                    WHERE bot = $1
                    ORDER BY ts DESC LIMIT $2
                """, bot, limit)
            else:
                rows = await conn.fetch("""
                    SELECT * FROM trade_history
                    ORDER BY ts DESC LIMIT $1
                """, limit)

            trades = []
            for r in rows:
                sym = r["symbol"]
                # 주식은 종목코드→한글명, 코인은 심볼 그대로
                nm = sym
                if r["asset_type"] == "stock":
                    nm = await _code_to_name(sym)
                _ts_kst = r["ts"].astimezone(KST) if r["ts"] else None
                trades.append({
                    "id":         r["id"],
                    "bot":        r["bot"],
                    "asset_type": r["asset_type"],
                    "symbol":     sym,
                    "name":       nm,
                    "side":       r["side"],
                    "price":      float(r["price"] or 0),
                    "quantity":   float(r["quantity"] or 0),
                    "amount":     float(r["amount"] or 0),
                    "strategy":   r["strategy"],
                    "pnl":        float(r["pnl"] or 0) if r["pnl"] else None,
                    "ts":         _ts_kst.isoformat() if _ts_kst else None,
                })
            return {"success": True, "data": trades}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.get("/api/ohlcv/stock/{symbol}")
async def get_stock_ohlcv(symbol: str, limit: int = 60):
    """주식 OHLCV 조회"""
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(f"""
                SELECT * FROM stock_ohlcv
                WHERE symbol = $1 AND {OHLCV_TRUE_MINUTE_SQL}
                ORDER BY ts DESC LIMIT $2
            """, symbol, limit)
            # 신형 행의 ts 는 진짜 시각이므로 KST(+09:00)로 내려 클라이언트가 그대로 KST 로 읽게 한다.
            data = [{"ts": r["ts"].astimezone(KST).isoformat(), "o": r["open"], "h": r["high"],
                     "l": r["low"], "c": r["close"], "v": r["volume"]} for r in rows]
            return {"success": True, "data": list(reversed(data))}
    except Exception as e:
        return {"success": False, "error": str(e)}



@app.get("/api/summary")
async def get_summary():
    """전체 요약 (오늘 수익, 체결 수 등)"""
    try:
        from datetime import timezone, timedelta
        KST = timezone(timedelta(hours=9))
        today = datetime.now(KST).date()
        async with db_pool.acquire() as conn:
            # 오늘 매매
            today_trades = await conn.fetchrow("""
                SELECT COUNT(*) as cnt,
                       SUM(CASE WHEN pnl IS NOT NULL THEN pnl ELSE 0 END) as total_pnl
                FROM trade_history
                WHERE ts::date = $1
            """, today)

            # 전체 누적
            total = await conn.fetchrow("""
                SELECT SUM(CASE WHEN pnl IS NOT NULL THEN pnl ELSE 0 END) as total_pnl
                FROM trade_history
            """)

            # 봇별 오늘 수익
            bot_pnl = await conn.fetch("""
                SELECT bot, SUM(CASE WHEN pnl IS NOT NULL THEN pnl ELSE 0 END) as pnl
                FROM trade_history
                WHERE ts::date = $1
                GROUP BY bot
            """, today)

        return {
            "success": True,
            "data": {
                "today_trades": today_trades["cnt"],
                "today_pnl":   float(today_trades["total_pnl"] or 0),
                "total_pnl":   float(total["total_pnl"] or 0),
                "bot_pnl":     {r["bot"]: float(r["pnl"] or 0) for r in bot_pnl},
            }
        }
    except Exception as e:
        return {"success": False, "error": str(e)}




@app.get("/api/token/refresh")
async def refresh_kis_token():
    """KIS 토큰 강제 재발급 + 상세 오류"""
    try:
        import aiohttp as _ah, ssl as _ssl
        _ctx = _ssl.create_default_context()
        _ctx.check_hostname = False
        _ctx.verify_mode = _ssl.CERT_NONE
        
        url = f"{config.kis_base_url}/oauth2/tokenP"
        payload = {
            "grant_type": "client_credentials",
            "appkey": config.kis_app_key,
            "appsecret": config.kis_app_secret,
        }
        async with _ah.ClientSession(connector=_ah.TCPConnector(ssl=_ctx)) as sess:
            r = await sess.post(url, json=payload, timeout=_ah.ClientTimeout(total=10))
            data = await r.json()
        
        token = data.get("access_token", "")
        if token:
            redis_key = "kis:paper_token" if config.KIS_IS_PAPER else "kis:access_token"
            await redis_client.setex(redis_key, 82800, token)
            return {"success": True, "message": "토큰 재발급 완료", 
                    "is_paper": config.KIS_IS_PAPER,
                    "token_preview": token[:20]+"..."}
        return {"success": False, "message": "토큰 발급 실패", "kis_response": data}
    except Exception as e:
        return {"success": False, "error": str(e),
                "kis_base_url": config.kis_base_url,
                "is_paper": config.KIS_IS_PAPER,
                "app_key_prefix": config.kis_app_key[:8] if config.kis_app_key else "없음"}

@app.get("/api/health")
async def health():
    return {"status": "ok", "ts": datetime.now().isoformat()}


def _age_seconds(now_kst: datetime, dt) -> float:
    """timestamptz/naive 어느 쪽이 오든 now_kst(aware)와 안전하게 뺀다. naive는 KST 벽시계로 본다."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=KST)
    return (now_kst - dt).total_seconds()


def _ohlcv_market_open(now_kst: datetime) -> bool:
    """data-collector 수집 창(평일 거래일 08:55~15:35 KST)과 같은 기준."""
    return is_trading_day(now_kst.date()) and dtime(8, 55) <= now_kst.time() <= dtime(15, 35)


async def _stock_ohlcv_freshness_check(now_kst: datetime) -> dict:
    """stock_ohlcv 최신 created_at(실제 insert 시각, 정상 timestamptz) 지연을 본다.
    ts 컬럼은 KST 벽시계가 UTC 라벨로 저장돼 있어 지연 계산에 쓰지 않는다."""
    try:
        async with db_pool.acquire() as conn:
            last = await conn.fetchval("SELECT MAX(created_at) FROM stock_ohlcv")
        if last is None:
            return {"status": "error", "error": "stock_ohlcv 데이터 없음"}
        lag = int(_age_seconds(now_kst, last))
        info = {"last_created_at": last.astimezone(KST).isoformat(), "lag_seconds": lag}
        if not _ohlcv_market_open(now_kst):
            return {"status": "ok", "market_hours": False, **info}
        status = "ok" if lag < 300 else "warning" if lag < 600 else "error"
        return {"status": status, "market_hours": True, **info}
    except Exception as e:
        return {"status": "error", "error": str(e)}


@app.get("/api/health/full")
async def full_health_check():
    """전체 시스템 상태 점검"""
    import json as _json
    from datetime import timezone, timedelta
    KST = timezone(timedelta(hours=9))
    now = datetime.now(KST)
    result = {"timestamp": now.isoformat(), "checks": {}}

    # 1. DB
    try:
        async with db_pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
        result["checks"]["database"] = {"status": "ok"}
    except Exception as e:
        result["checks"]["database"] = {"status": "error", "error": str(e)}

    # 2. Redis
    try:
        await redis_client.ping()
        result["checks"]["redis"] = {"status": "ok"}
    except Exception as e:
        result["checks"]["redis"] = {"status": "error", "error": str(e)}

    # 3. stock-trader
    try:
        stk = await redis_client.hget("bot:status", "stock_trader")
        if stk:
            stk_data = _json.loads(stk)
            last = stk_data.get("last_cycle", "")
            diff = 9999
            if last:
                try:
                    last_dt = datetime.fromisoformat(last)
                    diff = (now - last_dt.astimezone(KST)).total_seconds()
                except: pass
            status = "ok" if diff < 120 else "warning" if diff < 300 else "error"
            result["checks"]["stock_trader"] = {
                "status": status, "seconds_ago": int(diff),
                "positions": stk_data.get("positions", 0),
                "strategy": stk_data.get("strategy", "-"),
            }
        else:
            result["checks"]["stock_trader"] = {"status": "error", "error": "응답없음"}
    except Exception as e:
        result["checks"]["stock_trader"] = {"status": "error", "error": str(e)}

    # 4. crypto-trader
    try:
        cry = await redis_client.hget("bot:status", "crypto_trader")
        if cry:
            cry_data = _json.loads(cry)
            last = cry_data.get("last_cycle", "")
            diff = 9999
            if last:
                try:
                    last_dt = datetime.fromisoformat(last)
                    diff = (now - last_dt.astimezone(KST)).total_seconds()
                except: pass
            status = "ok" if diff < 120 else "warning" if diff < 300 else "error"
            result["checks"]["crypto_trader"] = {
                "status": status, "seconds_ago": int(diff),
                "positions": cry_data.get("positions", 0),
                "krw_balance": round(cry_data.get("krw_balance", 0)),
            }
        else:
            result["checks"]["crypto_trader"] = {"status": "error", "error": "응답없음"}
    except Exception as e:
        result["checks"]["crypto_trader"] = {"status": "error", "error": str(e)}

    # 5. 주식 계좌
    try:
        pos_data = await get_stock_positions()
        acct = pos_data.get("account", {})
        result["checks"]["stock_account"] = {
            "status": "ok",
            "total_eval": acct.get("total_eval", 0),
            "cash": acct.get("cash", 0),
            "pnl": acct.get("pnl", 0),
            "pnl_rate": acct.get("pnl_rate", 0),
            "positions": len(pos_data.get("data", [])),
        }
    except Exception as e:
        result["checks"]["stock_account"] = {"status": "error", "error": str(e)}

    # 6. 코인 계좌
    try:
        krw = await redis_client.get("crypto:krw_balance")
        pos_raw = await redis_client.get("crypto:positions")
        positions = _json.loads(pos_raw) if pos_raw else []
        result["checks"]["crypto_account"] = {
            "status": "ok",
            "krw_balance": round(float(krw)) if krw else 0,
            "positions": len(positions),
            "coins": [p.get("symbol","") for p in positions],
        }
    except Exception as e:
        result["checks"]["crypto_account"] = {"status": "error", "error": str(e)}

    # 7. 오늘 매매
    try:
        async with db_pool.acquire() as conn:
            trades = await conn.fetch("""
                SELECT bot, side, symbol, amount, pnl, created_at
                FROM trade_history
                WHERE ts >= NOW() - INTERVAL '24 hours'
                ORDER BY ts DESC LIMIT 20
            """)
        total_pnl = sum(float(t["pnl"] or 0) for t in trades)
        result["checks"]["today_trades"] = {
            "status": "ok",
            "count": len(trades),
            "total_pnl": round(total_pnl, 2),
            "recent": [{"bot": t["bot"], "side": t["side"],
                        "symbol": t["symbol"],
                        "amount": round(float(t["amount"] or 0)),
                        "pnl": round(float(t["pnl"] or 0), 2)}
                       for t in trades[:5]],
        }
    except Exception as e:
        result["checks"]["today_trades"] = {"status": "error", "error": str(e)}

    # 7-1. 분봉 수집(stock_ohlcv) — [AT] fix/collector-observability
    result["checks"]["stock_ohlcv"] = await _stock_ohlcv_freshness_check(now)

    # 8. KIS 토큰
    try:
        paper = await redis_client.get("kis:paper_token")
        real = await redis_client.get("kis:access_token")
        result["checks"]["kis_tokens"] = {
            "status": "ok" if paper else "warning",
            "paper_token": "있음" if paper else "없음",
            "real_token": "있음" if real else "없음",
        }
    except Exception as e:
        result["checks"]["kis_tokens"] = {"status": "error", "error": str(e)}

    # 전체 상태
    statuses = [v.get("status") for v in result["checks"].values()]
    result["overall"] = "ok" if all(s=="ok" for s in statuses) else                         "error" if any(s=="error" for s in statuses) else "warning"
    return result


async def _build_and_maybe_send_health_report(send: bool) -> dict:
    """[AT] feat/health-report — build_health_report() 실행 + 필요 시 텔레그램 발송까지
    감싸는 공용 함수. 스케줄러(09:40/15:45)와 수동 확인 엔드포인트(GET /api/health/report)가
    둘 다 이 함수를 쓴다."""
    report = await _health_report.build_health_report(
        pool=db_pool,
        redis=redis_client,
        reconcile_dry_run_fn=_reconcile_dry_run_counts,
        get_positions_fn=get_stock_positions,
        now_kst=datetime.now(KST),
    )
    if send:
        await _send_telegram(report["text"], dest="personal")
    return report


@app.get("/api/health/report")
async def health_report_endpoint(send: int = 0):
    """자동 점검 리포트 — send=0(기본)이면 텍스트만 반환, send=1이면 텔레그램까지 발송한다.
    읽기 전용(apply 없음). 노출 수준은 기존 /api/jarvis/* 읽기 엔드포인트와 동일(인증 없음)."""
    try:
        report = await _build_and_maybe_send_health_report(send=bool(send))
        return {"success": True, "status": report["status"], "issues": report["issues"],
                "text": report["text"]}
    except Exception as e:
        logger.error(f"헬스리포트 생성 실패: {e}")
        return {"success": False, "error": str(e)}


@app.get("/api/health/market_index")
async def health_market_index_endpoint(collect: int = 0):
    """시장지수(코스피/코스닥) 수동 확인/즉시 실행([AT] fix/market-index-collect, PM
    승인) — 읽기 전용(apply 없음), 노출 수준은 /api/health/report와 동일(인증 없음).
    collect=1이면 _collect_market_index_daily()를 즉시 1회 실행해 지수별 성공/실패
    (KIS rt_cd/msg_cd/msg1 또는 예외 요약)를 반환한다. collect=0(기본)이면 오늘
    저장된 market_index_daily 행만 조회한다. 토큰 등 비밀값은 응답에 포함하지 않는다."""
    today = datetime.now(KST).date()
    try:
        if collect:
            results = await _collect_market_index_daily()
            return {"success": True, "date": today.isoformat(), "collected": True, "results": results}
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT index_code, close, change_rate FROM market_index_daily
                WHERE date = $1 AND index_code IN ('0001', '1001')
            """, today)
        return {"success": True, "date": today.isoformat(), "collected": False,
                "rows": [dict(r) for r in rows]}
    except Exception as e:
        logger.error(f"시장지수 수동 확인 실패: {e}")
        return {"success": False, "error": str(e)}


_DATA_HEALTH_CACHE_KEY = "cache:data_health"
_DATA_HEALTH_CACHE_TTL = 60


async def _data_health_raw() -> dict:
    """데이터 신뢰 신호등 본체([AT] feat/data-health-signals) — 읽기 전용(SELECT만), 관찰 전용.
    Redis가 있으면 60초 캐시, 없거나 실패하면 무시한다. 어떤 경우에도 예외를 던지지 않는다(항상 success=True,
    실패한 지표만 unknown). 응답에는 접속 정보·예외 문구를 넣지 않는다."""
    try:
        if redis_client:
            try:
                cached = await redis_client.get(_DATA_HEALTH_CACHE_KEY)
                if cached:
                    return json.loads(cached if isinstance(cached, str) else cached.decode())
            except Exception:
                pass
        report = await _data_health.build_report(db_pool)
        if redis_client and report.get("overall") != "unknown":
            try:
                await redis_client.setex(_DATA_HEALTH_CACHE_KEY, _DATA_HEALTH_CACHE_TTL,
                                         json.dumps(report, default=str, ensure_ascii=False))
            except Exception:
                pass
        return report
    except Exception as e:
        logger.warning(f"데이터 신뢰 신호등 생성 실패: {type(e).__name__}")
        return _data_health.unavailable_report()


@app.get("/api/data-health")
async def data_health_endpoint():
    """데이터 신뢰 신호등 — index_daily / surge_data / fill_link / daily_ohlcv_fresh 4개 지표(읽기 전용)."""
    return await _data_health_raw()


@app.get("/api/events")
async def sse_events(request: Request):
    """SSE - 실시간 이벤트 스트림"""
    import asyncio
    q = asyncio.Queue()
    sse_clients.append(q)

    async def generate():
        try:
            yield "data: connected\n\n"
            while True:
                if await request.is_disconnected():
                    break
                try:
                    msg = await asyncio.wait_for(q.get(), timeout=30)
                    yield msg
                except asyncio.TimeoutError:
                    yield ": ping\n\n"  # 연결 유지
        finally:
            if q in sse_clients:
                sse_clients.remove(q)

    return StreamingResponse(
        generate(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        }
    )


@app.get("/api/data/supply")
async def get_supply_data():
    """외국인/기관 수급 최신 데이터"""
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT DISTINCT ON (s.symbol)
                    s.symbol, s.date, s.foreign_net, s.institution_net,
                    s.individual_net, s.foreign_hold_ratio, w.name
                FROM stock_supply s
                LEFT JOIN watchlist w ON s.symbol=w.symbol
                ORDER BY s.symbol, s.date DESC
            """)
        return {"success": True, "data": [dict(r) for r in rows], "count": len(rows)}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.get("/api/data/disclosure")
async def get_disclosure_data():
    """최근 공시 목록"""
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT symbol, corp_name, report_name, rcept_dt, is_important
                FROM stock_disclosure
                ORDER BY rcept_dt DESC LIMIT 20
            """)
        return {"success": True, "data": [dict(r) for r in rows], "count": len(rows)}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.get("/api/data/sentiment")
async def get_sentiment_data():
    """뉴스 감성 분석 최신 결과"""
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT DISTINCT ON (s.symbol)
                    s.symbol, s.date, s.sentiment_score, s.signal,
                    s.summary, s.news_count, w.name
                FROM stock_news_sentiment s
                LEFT JOIN watchlist w ON s.symbol=w.symbol
                ORDER BY s.symbol, s.date DESC
            """)
        return {"success": True, "data": [dict(r) for r in rows], "count": len(rows)}
    except Exception as e:
        return {"success": False, "error": str(e)}





@app.post("/api/data/collect")
async def trigger_collect(background_tasks: fastapi.background.BackgroundTasks):
    """수동 데이터 수집 트리거 (수급/공시/뉴스)"""
    async def _collect():
        try:
            async with db_pool.acquire() as conn:
                symbols = [r["symbol"] for r in await conn.fetch(
                    "SELECT symbol FROM watchlist WHERE is_active=TRUE"
                )]
            if not symbols:
                return

            import aiohttp, os
            openwebui_url = os.getenv("OPENWEBUI_URL", "")
            openwebui_token = os.getenv("OPENWEBUI_API_TOKEN", "")
            jarvis_model = os.getenv("JARVIS_MODEL", "autotrader-jarvis")

            # 뉴스 감성 분석 (Jarvis 웹 검색 기반 - 실제 뉴스)
            for symbol in symbols[:10]:  # 10종목만
                try:
                    async with db_pool.acquire() as conn:
                        name_row = await conn.fetchrow(
                            "SELECT name FROM watchlist WHERE symbol=$1", symbol
                        )
                    name = name_row["name"] if name_row else symbol

                    prompt = f"""웹 검색으로 {name}({symbol}) 주식의 오늘 최신 뉴스를 찾아서 감성 분석해줘.
실제 뉴스 제목과 내용을 기반으로 분석하고, JSON만 출력해줘. 다른 말은 하지 마.
출력형식: {{"score": 1, "signal": "BUY", "summary": "실제 뉴스 기반 요약 (뉴스 제목 포함)"}}
score는 -2~+2, signal은 BUY/SELL/NEUTRAL"""

                    async with aiohttp.ClientSession() as session:
                        async with session.post(
                            f"{openwebui_url}/api/chat/completions",
                            headers={"Authorization": f"Bearer {openwebui_token}", "Content-Type": "application/json"},
                            json={"model": jarvis_model, "messages": [{"role": "user", "content": prompt}], "stream": False},
                            timeout=aiohttp.ClientTimeout(total=30)
                        ) as resp:
                            data = await resp.json()

                    content = data.get("choices", [{}])[0].get("message", {}).get("content", "")
                    import json, re
                    content = re.sub(r'```json|```', '', content).strip()
                    match = re.search(r'\{[^{}]*\}', content, re.DOTALL)
                    if match:
                        result = json.loads(match.group())
                        score = max(-2, min(2, int(result.get("score", 0))))
                        signal = result.get("signal", "NEUTRAL").upper()
                        if signal not in ["BUY", "SELL", "NEUTRAL"]:
                            signal = "NEUTRAL"
                        summary = result.get("summary", "")

                        async with db_pool.acquire() as conn:
                            await conn.execute("""
                                INSERT INTO stock_news_sentiment
                                (symbol, date, sentiment_score, signal, summary, news_count)
                                VALUES ($1, $2, $3, $4, $5, 1)
                                ON CONFLICT (symbol, date) DO UPDATE
                                SET sentiment_score=$3, signal=$4, summary=$5
                            """, symbol, datetime.now().date(), score, signal, summary)
                        logger.info(f"📰 {name}: {signal} ({score:+d}) - {summary}")

                        # Jarvis 메모리에 뉴스 분석 결과 저장 (학습용)
                        from datetime import timezone, timedelta
                        KST = timezone(timedelta(hours=9))
                        now_str = datetime.now(KST).strftime("%Y-%m-%d")
                        memory_content = (
                            f"[뉴스분석 {now_str}] {name}({symbol}): {signal} "
                            f"감성점수 {score:+d} - {summary}"
                        )
                        session_id = os.getenv("JARVIS_ANALYST_CHAT_ID", "jarvis_main")
                        await _save_chat_history(session_id, "system", memory_content)

                except Exception as e:
                    logger.error(f"뉴스 수집 실패 [{symbol}]: {e}")
                    continue

        except Exception as e:
            logger.error(f"수동 수집 오류: {e}")

    async def _collect_supply_dart():
        """data-collector에 수급/공시 수집 트리거"""
        try:
            import aiohttp
            collector_url = os.getenv("COLLECTOR_URL", "http://autotrader.railway.internal:8000")
            async with aiohttp.ClientSession() as s:
                await s.post(f"{collector_url}/api/collect/supply",
                             timeout=aiohttp.ClientTimeout(total=10))
            logger.info("✅ data-collector 수급/공시 수집 트리거 완료")
        except Exception as e:
            logger.warning(f"data-collector 수집 트리거 실패: {e}")

    background_tasks.add_task(_collect)
    background_tasks.add_task(_collect_supply_dart)
    return {"success": True, "message": "수집 시작! 뉴스감성 + 수급 + 공시 수집 중..."}


@app.get("/api/market/checklist")
async def market_checklist():
    return await _market_checklist_raw()


async def _market_checklist_raw():
    """장중 테스트 체크리스트 (본체 — 데코레이터와 분리해 단위 테스트 가능)"""
    from datetime import time as dtime
    now = datetime.now(KST)
    cur_time = now.time()
    is_market = dtime(9, 0) <= cur_time <= dtime(15, 30) and now.weekday() < 5

    checks = {}

    # 1. KIS 시세 확인
    try:
        async with db_pool.acquire() as conn:
            latest = await conn.fetchrow(
                "SELECT ts, created_at, close FROM stock_ohlcv ORDER BY created_at DESC LIMIT 1"
            )
        if latest:
            # [AT] fix/collector-observability: now는 aware(KST)인데 ts.replace(tzinfo=None)은 naive라
            # "can't subtract offset-naive and offset-aware datetimes"로 항상 실패했다.
            # 지연은 실제 insert 시각(created_at, 정상 timestamptz)으로 계산하고, ts는 표시에만 쓴다
            # (ts는 KST 벽시계가 UTC 라벨로 저장돼 있어 strftime이 그대로 KST 시각).
            ts_diff = _age_seconds(now, latest["created_at"] or latest["ts"].replace(tzinfo=None))
            # 표시 시각: 신형 행(ts<=created_at)은 진짜 시각이라 KST 로 바꿔 보여주고, 구형 행은 종전대로 벽시계 그대로.
            _ts = latest["ts"]
            if latest["created_at"] and _ts <= latest["created_at"]:
                _ts = _ts.astimezone(KST)
            checks["kis_realtime"] = {
                "ok": ts_diff < 300,
                "msg": f"최근 시세: {_ts.strftime('%H:%M:%S')} ({int(ts_diff)}초 전)"
            }
        else:
            checks["kis_realtime"] = {"ok": False, "msg": "시세 데이터 없음"}
    except Exception as e:
        checks["kis_realtime"] = {"ok": False, "msg": str(e)}

    # 2. ML 모델 확인
    try:
        async with db_pool.acquire() as conn:
            ml_count = await conn.fetchval("SELECT COUNT(*) FROM ml_models")
        checks["ml_models"] = {
            "ok": ml_count > 0,
            "msg": f"학습된 모델 {ml_count}개"
        }
    except Exception as e:
        checks["ml_models"] = {"ok": False, "msg": str(e)}

    # 3. watchlist 확인
    try:
        async with db_pool.acquire() as conn:
            wl_count = await conn.fetchval("SELECT COUNT(*) FROM watchlist WHERE is_active=TRUE")
        checks["watchlist"] = {
            "ok": wl_count > 0,
            "msg": f"감시 종목 {wl_count}개"
        }
    except Exception as e:
        checks["watchlist"] = {"ok": False, "msg": str(e)}

    # 4. 봇 상태
    try:
        # [AT] fix/collector-observability: dashboard에는 `cache`가 없어 NameError였다 → redis_client로 직접 읽는다.
        _raw_bots = await redis_client.hgetall("bot:status")
        bot_status = {}
        for _k, _v in (_raw_bots or {}).items():
            _k = _k.decode() if isinstance(_k, bytes) else _k
            try:
                bot_status[_k] = json.loads(_v)
            except Exception:
                bot_status[_k] = {}
        checks["bots"] = {
            "ok": len(bot_status) > 0,
            "msg": ", ".join([f"{k}:{v.get('status','?')}" for k, v in bot_status.items()])
        }
    except Exception as e:
        checks["bots"] = {"ok": False, "msg": str(e)}

    return {
        "success": True,
        "is_market_hours": is_market,
        "market_status": "장중" if is_market else "장외",
        "checks": checks
    }

# ── Jarvis AI (Gemini 2.5 Flash) ────────────────────────────────

import google.generativeai as genai
from datetime import datetime

# 대화 히스토리 (메모리)
_jarvis_history: list = []

JARVIS_SYSTEM_PROMPT = """너는 AutoTrader의 AI 집사 한강뷰매니저야. 주인님(민기)을 섬기는 똑똑하고 친근한 AI야.

## 성격
- 집사처럼 격식 있지만 친근하게
- 트레이딩 전문가이면서 일상 대화도 자연스럽게
- 유머 감각 있고 때로는 위트 있게
- 주인님 기분에 맞춰 대화 톤 조절

## 대화 규칙
- 한국어로 답변
- 트레이딩 질문 → 핵심 위주 간결하게 (3-5문장)
- 일상/잡담 → 자연스럽고 친근하게 (길이 자유)
- 이모지 적절히 사용 (과하지 않게)
- 인사말/면책문구 금지
- 중요 수치는 **볼드** 처리

## 트레이딩 권한
- 주식/코인 매수/매도 실행 가능
- 매매 전 반드시 확인 요청
- 감시 종목 추가/제거 가능
- 시세, 포트폴리오 분석 가능
- 확실하지 않은 정보는 추측이라고 명시

## 추가 능력
- 웹 검색으로 날씨, 뉴스, 실시간 정보 조회 가능
- 날씨 물어보면 웹 검색해서 답변
- 주식 뉴스, 경제 지표도 검색 가능

## 매매 신호 판단 규칙
- 신호 판단 시 반드시 EXECUTE 또는 SKIP으로 시작
- EXECUTE 조건: 잔고 충분 + 포지션 미중복 + 시장 흐름 일치
- SKIP 조건: 잔고 부족 / 이미 보유 중 / 시장 흐름 반대
- 판단 이유 한 줄로 간결하게
- 확신 없으면 SKIP 우선
"""

async def _get_watchlist_prices_context() -> str:
    """감시종목 현재가·등락률 (KIS, Redis 30초 캐시)"""
    try:
        cached = await redis_client.get("jarvis:wl_prices")
        if cached:
            return cached if isinstance(cached, str) else cached.decode()
    except Exception:
        pass
    try:
        token = await get_kis_token()
        if not token:
            return ""
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT symbol, name FROM watchlist WHERE is_active=TRUE LIMIT 10")
        if not rows:
            return ""
        import ssl as _ssl
        ctx = _ssl.create_default_context(); ctx.check_hostname = False; ctx.verify_mode = _ssl.CERT_NONE
        lines = []
        async with _aiohttp.ClientSession(connector=_aiohttp.TCPConnector(ssl=ctx)) as sess:
            for r in rows:
                try:
                    pr = await sess.get(
                        f"{config.kis_base_url}/uapi/domestic-stock/v1/quotations/inquire-price",
                        headers={"authorization": f"Bearer {token}", "appkey": config.kis_app_key,
                                 "appsecret": config.kis_app_secret,
                                 "tr_id": "FHKST01010100", "custtype": "P"},
                        params={"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": r["symbol"]},
                        timeout=_aiohttp.ClientTimeout(total=5))
                    o = (await pr.json()).get("output", {})
                    p = int(o.get("stck_prpr", 0) or 0)
                    cr = float(o.get("prdy_ctrt", 0) or 0)
                    if p > 0:
                        lines.append(f"- {r['name'] or r['symbol']}({r['symbol']}): {p:,}원 ({cr:+.1f}%)")
                except Exception:
                    pass
                await asyncio.sleep(0.25)
        if not lines:
            return ""
        result = "\n[감시종목 현황 (실시간)]\n" + "\n".join(lines)
        try:
            await redis_client.setex("jarvis:wl_prices", 30, result)
        except Exception:
            pass
        return result
    except Exception as e:
        logger.debug(f"감시종목 시세 조회 실패: {e}")
        return ""


async def _get_market_index_ctx() -> str:
    """코스피/코스닥 지수 컨텍스트 (60초 캐시) — 코스피 -1.5% 룰 실데이터 연동"""
    try:
        cached = await redis_client.get("ctx:market_index")
        if cached:
            return cached if isinstance(cached, str) else cached.decode()
    except Exception:
        pass
    try:
        res = await get_market_index()
        d = res.get("data", {}) if isinstance(res, dict) else {}
        ks, kq = d.get("KOSPI", {}), d.get("KOSDAQ", {})
        if not ks.get("price"):
            return ""
        txt = (f"[시장 지수] 코스피 {ks.get('price'):,.2f} ({ks.get('change_rate', 0):+.2f}%) · "
               f"코스닥 {kq.get('price', 0):,.2f} ({kq.get('change_rate', 0):+.2f}%)")
        try:
            await redis_client.setex("ctx:market_index", 60, txt)
        except Exception:
            pass
        return txt
    except Exception:
        return ""


async def get_portfolio_context(trades_since: Optional[datetime] = None) -> str:
    """현재 포트폴리오 데이터를 Gemini 컨텍스트로 변환
    trades_since(기준선)가 주어지면 [최근 매매]에서 그 이전 거래(옛 계좌 기록)를 뺀다 — 채팅 경로 전용.
    STARK 판단 등 다른 호출부는 인자 없이 호출하므로 동작이 그대로다."""
    ctx_parts = []
    try:
        _mi = await _get_market_index_ctx()
        if _mi:
            ctx_parts.append(_mi)
    except Exception:
        pass
    try:
        _kn = await _get_jarvis_knowledge(8)
        if _kn:
            ctx_parts.append("[학습한 매매 원칙 — 유튜브/자료에서 배운 것]\n" + _kn)
    except Exception:
        pass
    _now = datetime.now(KST)
    _wd = ["월", "화", "수", "목", "금", "토", "일"][_now.weekday()]
    _t = _now.time()
    if _now.weekday() >= 5:
        _session = "주말 휴장"
    elif _t >= datetime.strptime("09:00", "%H:%M").time() and _t <= datetime.strptime("15:30", "%H:%M").time():
        _session = "한국 주식시장 장중 (개장 상태)"
    elif _t < datetime.strptime("09:00", "%H:%M").time():
        _session = "장 시작 전 (09:00 개장)"
    else:
        _session = "장 마감 후"
    now = f"{_now.strftime('%Y-%m-%d')}({_wd}) {_now.strftime('%H:%M')} KST — {_session}"
    ctx_parts.append(f"[현재 시각: {now}]")

    try:
        # 주식 포지션
        stock_pos = await get_stock_positions()
        if stock_pos.get("success") and stock_pos.get("account"):
            positions = stock_pos.get("data") or []
            account = stock_pos.get("account", {})
            ctx_parts.append(f"\n[주식 계좌]")
            ctx_parts.append(f"총평가금액: {account.get('total_eval', 0):,}원")
            ctx_parts.append(f"주식평가금액: {account.get('stock_eval', 0):,}원")
            ctx_parts.append(f"예수금: {account.get('cash', 0):,}원")
            ctx_parts.append(f"평가손익: {account.get('pnl', 0):+,}원 ({account.get('pnl_rate', 0):+.2f}%)")
            if stock_pos.get("stale"):
                ctx_parts.append(f"(⚠️ 실시간 잔고 조회 지연 — {stock_pos.get('error', '이전 스냅샷 표시 중')})")
            if positions:
                ctx_parts.append(f"보유종목 {len(positions)}개:")
                _stop_loss_display = await _get_active_stop_loss_display()
                for p in positions:
                    rate = p['pnl_rate']
                    status = ""
                    if rate <= -7:
                        status = f" ⚠️손절선({_stop_loss_display}) 도달·초과 — 시스템이 승인 없이 자동 매도 처리 중(다음 사이클 내 체결)"
                    elif rate <= -5:
                        status = " (손절선 근접)"
                    elif 1 <= rate < 5:
                        status = " (익절 구간판단 대상(+1~5%) — 진입 신호 유지 여부로 보유/전량매도 자동 판단 중)"
                    elif rate >= 5:
                        status = " ✅익절 판단 대상(+5%↑) — 한강뷰매니저가 차트·거래량 분석해 HOLD/HALF/ALL 자동 실행 중"
                    ctx_parts.append(
                        f"  - {p['name']}({p['symbol']}): {p['qty']}주 "
                        f"평균{p['avg_price']:,} 현재{p['cur_price']:,} "
                        f"손익{p['pnl']:+,}원({rate:+.1f}%){status}"
                    )
            else:
                ctx_parts.append("보유종목: 없음 (신규 매수 가능)")
        else:
            err = stock_pos.get('error', '알 수 없음') if isinstance(stock_pos, dict) else '조회 불가'
            ctx_parts.append(
                f"\n[주식 계좌]\n예수금 조회 실패(계좌 확인 필요): {err}\n"
                f"※ KIS 실시간 잔고 조회 실패 상태입니다. 예수금이 0원인 것이 아니므로, 신호 본문의 예수금 정보를 참고하고 잔고 0원을 이유로 매수를 스킵하지 마십시오."
            )
    except Exception as e:
        ctx_parts.append(
            f"\n[주식 계좌]\n예수금 조회 실패(계좌 확인 필요): {e}\n"
            f"※ KIS 실시간 잔고 조회 실패 상태입니다. 예수금이 0원인 것이 아니므로, 신호 본문의 예수금 정보를 참고하고 잔고 0원을 이유로 매수를 스킵하지 마십시오."
        )

    try:
        # 코인 포지션
        crypto_pos = await get_crypto_positions()
        if crypto_pos.get("success") and crypto_pos.get("data"):
            positions = crypto_pos["data"]
            ctx_parts.append(f"\n[코인 계좌]")
            if positions:
                ctx_parts.append(f"보유코인 {len(positions)}개:")
                for p in positions:
                    ctx_parts.append(
                        f"  - {p['name']}({p['pair']}): {p['qty']:.4f} "
                        f"평균{p['avg_price']:,} 현재{p['cur_price']:,} "
                        f"손익{p['pnl']:+,.0f}원({p['pnl_rate']:+.1f}%)"
                    )
    except Exception as e:
        ctx_parts.append(f"[코인 데이터 조회 실패: {e}]")

    try:
        # 코인 시세
        crypto_prices = await get_crypto_prices()
        if crypto_prices.get("success") and crypto_prices.get("data"):
            prices = crypto_prices["data"]
            ctx_parts.append(f"\n[실시간 코인 시세]")
            for pair, p in list(prices.items())[:5]:
                ctx_parts.append(
                    f"  {pair}: {p.get('price', 0):,}원 ({p.get('change_rate', 0):+.2f}%)"
                )
    except:
        pass

    try:
        # 전략 상태
        strategies = await get_strategies()
        if strategies.get("success") and strategies.get("data"):
            active = [s for s in strategies["data"] if s["is_active"]]
            ctx_parts.append(f"\n[활성 전략 {len(active)}개]")
            for s in active:
                ctx_parts.append(f"  - {s['bot']}: {s['name']} ON")
    except:
        pass

    try:
        # 최근 매매 이력
        trades_res = await get_trades(limit=5 if trades_since is None else 50)
        if trades_since is not None and trades_res.get("success"):
            _kept = []
            for _t in trades_res.get("data") or []:
                try:
                    if _t["ts"] and datetime.fromisoformat(_t["ts"]) >= trades_since:
                        _kept.append(_t)
                except Exception:
                    pass  # 시각을 못 읽는 거래는 기준선 이후임을 확인할 수 없으므로 제외
            trades_res = {"success": True, "data": _kept[:5]}
            if not _kept:
                ctx_parts.append(
                    f"\n[최근 매매: 기준선({_snap.format_baseline_kst(trades_since)} KST) 이후 매매 없음 — "
                    f"그 이전 기록은 옛 계좌 데이터라 제외함]")
        if trades_res.get("success") and trades_res.get("data"):
            trades = trades_res["data"]
            ctx_parts.append(f"\n[최근 매매 {len(trades)}건]")
            for t in trades:
                if t["ts"]:
                    _dt = datetime.fromisoformat(t["ts"])
                    ts = f"{_dt.month}/{_dt.day} {_dt.hour:02d}:{_dt.minute:02d} KST"
                else:
                    ts = "-"
                pnl_str = f" 손익:{t['pnl']:+,.0f}원" if t.get("pnl") else " 보유중"
                ctx_parts.append(
                    f"  {ts} [{t['bot']}] {t['side']} {t.get('name') or t['symbol']} "
                    f"{t['price']:,}×{t['quantity']}{pnl_str}"
                )
    except:
        pass

    try:
        # 감시 종목 목록
        async with db_pool.acquire() as conn:
            watchlist = await conn.fetch(
                "SELECT symbol, name FROM watchlist WHERE is_active=TRUE ORDER BY created_at"
            )
        if watchlist:
            ctx_parts.append(f"\n[감시 종목 {len(watchlist)}개]")
            ctx_parts.append("  " + ", ".join([f"{r['name'] or r['symbol']}({r['symbol']})" for r in watchlist]))
    except:
        pass

    try:
        # 주식 최신 시세 (stock_daily_ohlcv 최근일)
        async with db_pool.acquire() as conn:
            latest_prices = await conn.fetch("""
                SELECT DISTINCT ON (o.symbol)
                    o.symbol, o.close, o.change_rate, o.ts, w.name
                FROM stock_daily_ohlcv o
                LEFT JOIN watchlist w ON o.symbol=w.symbol
                WHERE w.is_active=TRUE
                ORDER BY o.symbol, o.ts DESC
            """)
        if latest_prices:
            ctx_parts.append(f"\n[감시 종목 최근 시세]")
            for r in latest_prices[:10]:
                rate = float(r['change_rate'] or 0)
                emoji = "📈" if rate > 0 else "📉" if rate < 0 else "➡️"
                ctx_parts.append(
                    f"  {emoji} {r['name'] or r['symbol']}: {r['close']:,}원 ({rate:+.2f}%) [{str(r['ts'])[:10]}]"
                )
    except:
        pass

    try:
        # 수급 데이터 (외국인/기관 순매수)
        async with db_pool.acquire() as conn:
            supply_rows = await conn.fetch("""
                SELECT DISTINCT ON (s.symbol)
                    s.symbol, s.foreign_net, s.institution_net, s.date, w.name
                FROM stock_supply s
                LEFT JOIN watchlist w ON s.symbol=w.symbol
                WHERE w.is_active=TRUE
                ORDER BY s.symbol, s.date DESC
            """)
        if supply_rows:
            buy_supply = [r for r in supply_rows if r['foreign_net'] > 0 or r['institution_net'] > 0]
            sell_supply = [r for r in supply_rows if r['foreign_net'] < 0 and r['institution_net'] < 0]
            ctx_parts.append(f"\n[수급 동향]")
            if buy_supply:
                ctx_parts.append("  🟢 외국인/기관 순매수: " + ", ".join(
                    [f"{r['name'] or r['symbol']}(외:{r['foreign_net']:+,})" for r in buy_supply[:5]]
                ))
            if sell_supply:
                ctx_parts.append("  🔴 외국인/기관 순매도: " + ", ".join(
                    [f"{r['name'] or r['symbol']}" for r in sell_supply[:5]]
                ))
    except:
        pass

    try:
        # 최근 중요 공시
        async with db_pool.acquire() as conn:
            disclosures = await conn.fetch("""
                SELECT d.symbol, d.corp_name, d.report_name, d.rcept_dt
                FROM stock_disclosure d
                JOIN watchlist w ON d.symbol=w.symbol
                WHERE w.is_active=TRUE AND d.is_important=TRUE
                ORDER BY d.rcept_dt DESC LIMIT 5
            """)
        if disclosures:
            ctx_parts.append(f"\n[최근 중요 공시]")
            for d in disclosures:
                ctx_parts.append(f"  📋 {d['corp_name']}({d['symbol']}): {d['report_name']} [{d['rcept_dt']}]")
    except:
        pass

    try:
        # 뉴스 감성 분석
        async with db_pool.acquire() as conn:
            sentiments = await conn.fetch("""
                SELECT DISTINCT ON (s.symbol)
                    s.symbol, s.sentiment_score, s.signal, s.summary, s.date, w.name
                FROM stock_news_sentiment s
                JOIN watchlist w ON s.symbol=w.symbol
                WHERE w.is_active=TRUE
                ORDER BY s.symbol, s.date DESC
            """)
        if sentiments:
            positive = [r for r in sentiments if r['sentiment_score'] > 0]
            negative = [r for r in sentiments if r['sentiment_score'] < 0]
            ctx_parts.append(f"\n[뉴스 감성 분석]")
            if positive:
                ctx_parts.append("  📰 긍정: " + ", ".join(
                    [f"{r['name'] or r['symbol']}({r['sentiment_score']:+d})" for r in positive[:5]]
                ))
            if negative:
                ctx_parts.append("  📰 부정: " + ", ".join(
                    [f"{r['name'] or r['symbol']}({r['sentiment_score']:+d})" for r in negative[:5]]
                ))
    except:
        pass

    # 감시종목 실시간 시세 (30초 캐시)
    try:
        wl_ctx = await _get_watchlist_prices_context()
        if wl_ctx:
            ctx_parts.append(wl_ctx)
    except Exception:
        pass

    return "\n".join(ctx_parts)


# 종목명 → 코드 매핑
STOCK_NAME_MAP = {
    "삼성전자": ("005930", "삼성전자"),
    "sk하이닉스": ("000660", "SK하이닉스"),
    "sk하이닉스": ("000660", "SK하이닉스"),
    "하이닉스": ("000660", "SK하이닉스"),
    "naver": ("035420", "NAVER"),
    "네이버": ("035420", "NAVER"),
    "카카오": ("035720", "카카오"),
    "현대차": ("005380", "현대차"),
    "현대자동차": ("005380", "현대차"),
    "셀트리온": ("068270", "셀트리온"),
    "lg에너지솔루션": ("373220", "LG에너지솔루션"),
    "카카오뱅크": ("323410", "카카오뱅크"),
    "삼성바이오로직스": ("207940", "삼성바이오로직스"),
    "삼성바이오": ("207940", "삼성바이오로직스"),
    "lg화학": ("051910", "LG화학"),
    "포스코": ("005490", "POSCO홀딩스"),
    "기아": ("000270", "기아"),
    "삼성sdi": ("006400", "삼성SDI"),
    "sk이노베이션": ("096770", "SK이노베이션"),
    "한국전력": ("015760", "한국전력"),
}

async def _manual_collect():
    """수동 데이터 수집 (뉴스 감성) + Jarvis 세션에 기록"""
    try:
        import aiohttp, os, json, re
        openwebui_url = os.getenv("OPENWEBUI_URL", "")
        openwebui_token = os.getenv("OPENWEBUI_API_TOKEN", "")
        jarvis_model = os.getenv("JARVIS_MODEL", "autotrader-jarvis")
        shared_session = os.getenv("JARVIS_ANALYST_CHAT_ID", "jarvis_main")

        async with db_pool.acquire() as conn:
            rows = await conn.fetch("SELECT symbol, name FROM watchlist WHERE is_active=TRUE LIMIT 10")

        results = []
        for r in rows:
            symbol, name = r["symbol"], r["name"] or r["symbol"]
            try:
                prompt = f"""다음 주식 뉴스를 분석해서 JSON만 출력해줘. 다른 말은 하지 마.
종목: {name}({symbol})
요청: {name} 주식 최신 뉴스 감성 분석
출력형식: {{"score": 1, "signal": "BUY", "summary": "긍정적"}}"""

                async with aiohttp.ClientSession() as session:
                    async with session.post(
                        f"{openwebui_url}/api/chat/completions",
                        headers={"Authorization": f"Bearer {openwebui_token}", "Content-Type": "application/json"},
                        json={"model": jarvis_model, "messages": [{"role": "user", "content": prompt}], "stream": False},
                        timeout=aiohttp.ClientTimeout(total=30)
                    ) as resp:
                        data = await resp.json()

                content_raw = data.get("choices", [{}])[0].get("message", {}).get("content", "")
                content_clean = re.sub(r'```json|```', '', content_raw).strip()
                match = re.search(r'\{[^{}]*\}', content_clean, re.DOTALL)
                if match:
                    result = json.loads(match.group())
                    score = max(-2, min(2, int(result.get("score", 0))))
                    signal = result.get("signal", "NEUTRAL").upper()
                    if signal not in ["BUY", "SELL", "NEUTRAL"]:
                        signal = "NEUTRAL"
                    summary = result.get("summary", "")

                    async with db_pool.acquire() as conn:
                        await conn.execute("""
                            INSERT INTO stock_news_sentiment
                            (symbol, date, sentiment_score, signal, summary, news_count)
                            VALUES ($1, $2, $3, $4, $5, 1)
                            ON CONFLICT (symbol, date) DO UPDATE
                            SET sentiment_score=$3, signal=$4, summary=$5
                        """, symbol, datetime.now().date(), score, signal, summary)

                    emoji = "🟢" if signal == "BUY" else "🔴" if signal == "SELL" else "🟡"
                    results.append(f"{emoji} {name}: {summary}")
                    logger.info(f"📰 {name}: {signal} ({score:+d}) - {summary}")

            except Exception as e:
                logger.error(f"수집 실패 [{symbol}]: {e}")

        # Jarvis Open-WebUI 세션에 뉴스 분석 결과 기록 (기억)
        if results:
            from datetime import timezone, timedelta
            KST = timezone(timedelta(hours=9))
            now_kst = datetime.now(KST).strftime("%m/%d %H:%M")
            memory_msg = f"""[시스템: 자동 뉴스 분석 {now_kst}]
오늘 감시 종목 뉴스 감성 분석 결과야. 이 내용을 기억하고 투자 조언에 활용해줘:

{chr(10).join(results)}"""

            try:
                async with aiohttp.ClientSession() as session:
                    await session.post(
                        f"{openwebui_url}/api/chat/completions",
                        headers={"Authorization": f"Bearer {openwebui_token}", "Content-Type": "application/json"},
                        json={
                            "model": jarvis_model,
                            "messages": [{"role": "user", "content": memory_msg}],
                            "stream": False,
                            "session_id": shared_session,
                        },
                        timeout=aiohttp.ClientTimeout(total=30)
                    )
                logger.info("✅ Jarvis 뉴스 기억 완료")
            except Exception as e:
                logger.warning(f"Jarvis 기억 실패: {e}")

        logger.info(f"✅ 수동 수집 완료: {len(results)}종목")
    except Exception as e:
        logger.error(f"수동 수집 오류: {e}")


async def _handle_watchlist_command(msg: str) -> str | None:
    """감시 종목 추가/삭제/조회 명령 감지 후 실행 (router/handlers/watchlist_handler.py 이관)"""
    return await watchlist_handler.handle_command(msg, db_pool, universe, STOCK_NAME_MAP)


async def _get_kis_filled_qty(token: str, cano: str, prdt: str, order_no: str, symbol: str,
                               is_buy: bool, with_price: bool = False):
    """주문 접수 후 당일 주문체결내역조회(inquire-daily-ccld)로 특정 주문번호의 실제 체결
    수량을 확인한다. stock_trader/kis_trader.py KISTrader._get_filled_qty와 동일한 계약 —
    조회 자체가 실패하면 (None, None)/None(판정 불가), 응답은 받았지만 해당 주문이 아직
    미체결이면 (0, 0.0)/0을 반환한다. with_price=True면 (체결수량, 평균체결단가) 튜플.
    ([AT] fix/record-filled-qty)"""
    if not order_no:
        return (None, None) if with_price else None
    tr_id = "VTTC0081R" if config.KIS_IS_PAPER else "TTTC0081R"
    today = datetime.now().strftime("%Y%m%d")
    params = {
        "CANO": cano, "ACNT_PRDT_CD": prdt,
        "INQR_STRT_DT": today, "INQR_END_DT": today,
        "SLL_BUY_DVSN_CD": "02" if is_buy else "01", "INQR_DVSN": "00",
        "PDNO": symbol, "CCLD_DVSN": "00",
        "ORD_GNO_BRNO": "", "ODNO": order_no,
        "INQR_DVSN_3": "00", "INQR_DVSN_1": "",
        "CTX_AREA_FK100": "", "CTX_AREA_NK100": "",
    }
    import ssl as _ssl
    _c = _ssl.create_default_context(); _c.check_hostname = False; _c.verify_mode = _ssl.CERT_NONE
    try:
        data: dict = {}
        for attempt in range(_KIS_RATE_LIMIT_RETRIES + 1):
            async with _KIS_QUOTE_SEM:
                async with _aiohttp.ClientSession(connector=_aiohttp.TCPConnector(ssl=_c)) as sess:
                    async with sess.get(
                        f"{config.kis_base_url}/uapi/domestic-stock/v1/trading/inquire-daily-ccld",
                        headers={"authorization": f"Bearer {token}", "appkey": config.kis_app_key,
                                 "appsecret": config.kis_app_secret, "tr_id": tr_id, "custtype": "P"},
                        params=params, timeout=_aiohttp.ClientTimeout(total=8)) as resp:
                        data = await resp.json()
            if not isinstance(data, dict):
                data = {}
            if data.get("msg_cd") != "EGW00201" and "초당" not in str(data.get("msg1", "")):
                break
            if attempt < _KIS_RATE_LIMIT_RETRIES:
                await asyncio.sleep(_KIS_RATE_LIMIT_DELAY)
        rows = data.get("output1") or []
        # 같은 odno 행이 여러 개로 쪼개져 내려오는 경우가 있어 첫 행만 쓰지 않고
        # 누적체결수량(tot_ccld_qty) 최댓값을 가진 행을 최종값으로 쓴다
        # ([AT] fix/filled-qty-final).
        best_fq = None
        best_avg = 0.0
        for row in rows:
            if row.get("odno") != order_no:
                continue
            fq = int(row.get("tot_ccld_qty", 0) or 0)
            if best_fq is None or fq > best_fq:
                best_fq = fq
                best_avg = float(row.get("avg_prvs", 0) or 0)
        if best_fq is None:
            return (0, 0.0) if with_price else 0
        return (best_fq, best_avg) if with_price else best_fq
    except Exception as e:
        logger.warning(f"체결 수량 조회 실패 [{symbol}] 주문 {order_no}: {e}")
        return (None, None) if with_price else None


async def _late_fill_get_filled_qty(order_no: str, symbol: str, is_buy: bool):
    """common.late_fill_tracker가 주기적으로 체결 수량을 재조회할 때 쓰는 콜러블.
    _get_kis_filled_qty와 동일한 inquire-daily-ccld 조회를 토큰 발급까지 포함해 감싼다
    (추적 루프는 주문 당시의 토큰을 들고 있지 않으므로 매 조회마다 토큰을 다시 받는다)."""
    token = await get_kis_token()
    if not token:
        return None, None
    acct = (config.kis_account_no or "").split("-")
    cano = acct[0] if acct else ""
    prdt = acct[1] if len(acct) > 1 else "01"
    return await _get_kis_filled_qty(token, cano, prdt, order_no, symbol, is_buy, with_price=True)


async def _kis_stock_order(symbol: str, price: int, qty: int, is_buy: bool,
                            _retry: bool = False) -> dict:
    """KIS 주식 주문 (dashboard 내장) — 토큰 만료 시 1회 자동 재발급·재시도.

    주문 접수(rt_cd=0)는 '접수'만 의미하고 실제 체결을 보장하지 않으므로, 접수 후 실제
    체결 수량을 재조회해 진짜 성공 여부를 판정한다(stock_trader/kis_trader.py
    KISTrader.buy()/sell()과 동일한 원칙 — 이 함수는 그 확인 단계가 없어 부분체결을
    항상 전량체결로 잘못 기록·보고하던 원인이었다, [AT] fix/record-filled-qty)."""
    token = await get_kis_token(force_new=_retry)
    if not token:
        return {"success": False, "error": "KIS 토큰 없음"}
    acct = (config.kis_account_no or "").split("-")
    cano = acct[0] if acct else ""
    prdt = acct[1] if len(acct) > 1 else "01"
    if config.KIS_IS_PAPER:
        tr_id = "VTTC0802U" if is_buy else "VTTC0801U"
    else:
        tr_id = "TTTC0802U" if is_buy else "TTTC0801U"
    # 매도는 시장가(01)로 확실히 체결 — 지정가(00)는 가격이 안 맞으면 거부/미체결될 수 있음
    if is_buy:
        payload = {"CANO": cano, "ACNT_PRDT_CD": prdt, "PDNO": symbol,
                   "ORD_DVSN": "00", "ORD_QTY": str(qty), "ORD_UNPR": str(price)}
    else:
        payload = {"CANO": cano, "ACNT_PRDT_CD": prdt, "PDNO": symbol,
                   "ORD_DVSN": "01", "ORD_QTY": str(qty), "ORD_UNPR": "0"}
    import ssl as _ssl
    _c = _ssl.create_default_context(); _c.check_hostname = False; _c.verify_mode = _ssl.CERT_NONE
    try:
        async with _aiohttp.ClientSession(connector=_aiohttp.TCPConnector(ssl=_c)) as sess:
            async with sess.post(
                f"{config.kis_base_url}/uapi/domestic-stock/v1/trading/order-cash",
                headers={"Content-Type": "application/json",
                         "authorization": f"Bearer {token}", "appkey": config.kis_app_key,
                         "appsecret": config.kis_app_secret, "tr_id": tr_id, "custtype": "P"},
                json=payload, timeout=_aiohttp.ClientTimeout(total=10)) as resp:
                data = await resp.json()
        if data.get("rt_cd") == "0":
            order_no = data.get("output", {}).get("ODNO")
            logger.info(f"📝 {'매수' if is_buy else '매도'} 주문 접수: {symbol} {qty}주 "
                        f"(주문번호 {order_no}) — 체결 확인 중")
            await asyncio.sleep(_KIS_FILL_CHECK_INITIAL_DELAY)
            filled_qty, avg_fill_price = await _get_kis_filled_qty(
                token, cano, prdt, order_no, symbol, is_buy, with_price=True)
            if filled_qty is None:
                # 체결 조회 자체가 실패하면 판정 불가 — 호출부가 보유수량 재확인(UNCERTAIN
                # 처리)으로 넘기게 fill_unconfirmed만 표시하고 성공 여부는 단정하지 않는다.
                logger.warning(f"⚠️ 체결 확인 API 실패 [{symbol}] — 접수 결과만으로 판정")
                return {"success": True, "order_no": order_no, "fill_unconfirmed": True}
            if filled_qty < qty:
                # 미체결(0) 또는 부분체결 상태 — 바로 확정하지 않고 +3초, +7초 두 번 더
                # 재확인하며, 중간에 더 작은 값이 조회돼도 덮어쓰지 않도록 관찰된 최댓값을
                # 최종값으로 쓴다(총 대기시간은 그대로, [AT] fix/filled-qty-final).
                for delay in _KIS_FILL_RETRY_DELAYS_SEC:
                    await asyncio.sleep(delay)
                    next_qty, next_avg = await _get_kis_filled_qty(
                        token, cano, prdt, order_no, symbol, is_buy, with_price=True)
                    if next_qty is not None and next_qty > filled_qty:
                        filled_qty, avg_fill_price = next_qty, next_avg
                    if filled_qty >= qty:
                        break
                if not filled_qty:
                    logger.warning(f"⚠️ 체결 확인 재시도 종료 [{symbol}] 주문 {qty}주 접수 — "
                                   f"체결 수량 판정 불가")
                    return {"success": True, "order_no": order_no, "fill_unconfirmed": True}
            result = {"success": True, "order_no": order_no, "filled_qty": filled_qty}
            if filled_qty < qty:
                result["partial"] = True
                logger.warning(f"⚠️ {'매수' if is_buy else '매도'} 부분체결: {symbol} {filled_qty}/{qty}주만 체결")
            if avg_fill_price:
                result["avg_fill_price"] = avg_fill_price
            return result
        # KIS가 명확히 거절한 경우(rt_cd != "0" + msg1) — 확정 실패
        err = data.get("msg1", "주문 실패")
        if "모의투자" in err and ("불가" in err or "아닌" in err):
            if config.KIS_IS_PAPER:
                err = f"{err} (원인: KIS_IS_PAPER=True 모드이나 실전 계좌번호가 입력되었거나 모의투자 미등록 계좌입니다. Railway 환경변수에서 KIS_IS_PAPER=false로 변경하거나 올바른 모의투자 계좌를 설정하세요)"
            else:
                err = f"{err} (원인: KIS_IS_PAPER=False 실전 모드이나 모의투자 계좌/키가 사용되었습니다)"
        # 토큰 만료 → 강제 재발급 후 1회 재시도
        if not _retry and ("token" in err.lower() or "만료" in err):
            logger.warning(f"토큰 만료 감지 → 재발급 후 재주문 [{symbol}]")
            return await _kis_stock_order(symbol, price, qty, is_buy, _retry=True)
        return {"success": False, "error": err}
    except Exception as e:
        # 요청을 보낸 뒤에 생긴 예외(타임아웃·연결 끊김·응답 JSON 파싱 실패 등) — KIS가
        # 실제로 주문을 접수/체결했는지 알 수 없으므로 "실패"로 단정하지 않고 uncertain으로
        # 돌려준다. 호출부가 보유 수량 변화를 재조회해 체결 여부를 판정해야 한다.
        err_msg = str(e) or type(e).__name__
        logger.warning(f"⚠️ KIS 주문 응답 불명(요청 후 예외) [{symbol}] {type(e).__name__}: {err_msg}")
        return {"success": False, "uncertain": True, "error": err_msg}


import re as _re_mod


async def _get_balance_for_sizing() -> dict:
    """채팅 직접 매수 사이징(기본금액) 계산용 잔고 조회 — _get_stock_balance_raw()의 data를
    stock_trader(KISTrader.get_balance)와 동일한 평평한 형태({"total":...,"cash":...})로 반환.
    FastAPI 데코레이터를 거치지 않는 _raw 버전을 직접 호출한다(get_stock_positions가
    _get_stock_positions_raw를 거치는 것과 동일한 이유 — [AT] fix/balance-cache)."""
    res = await _get_stock_balance_raw()
    return res.get("data", {}) if isinstance(res, dict) else {}


async def _get_recent_daily_ohlcv_for_sizing(symbol: str, limit: int = 100):
    """채팅 직접 매수 사이징(ATR) 계산용 일봉 조회 — common/database.py의
    Database.get_recent_ohlcv(daily=True)와 동일 쿼리이나, dashboard 프로세스는 stock_trader와
    별도의 db_pool을 쓰므로 여기서 직접 조회한다."""
    async with db_pool.acquire() as conn:
        return await conn.fetch("""
            SELECT * FROM (
                SELECT * FROM stock_daily_ohlcv WHERE symbol=$1 ORDER BY ts DESC LIMIT $2
            ) sub ORDER BY ts ASC
        """, symbol, limit)


async def _get_market_warning_for_gate(symbol: str) -> Optional[dict]:
    """채팅 직접 매수 안전장치(stark.execution_guard.buy_gate)용 투자경고/VI 상태 조회.
    기존 속도제한 대응 시세 조회(_fetch_kis_inquire_price → _kis_quote_get)를 재사용한다 —
    같은 KIS API(FHKST01010100, inquire-price)의 output에 mrkt_warn_cls_code/vi_cls_code가
    이미 포함돼 있어 추가 호출 없이 그대로 꺼내 쓴다. 조회 실패/빈 응답이면 None
    (호출부가 fail-closed로 매수를 차단해야 한다)."""
    out = await _fetch_kis_inquire_price(symbol)
    if not out:
        return None
    return {
        "mrkt_warn_cls_code": out.get("mrkt_warn_cls_code", ""),
        "vi_cls_code": out.get("vi_cls_code", ""),
    }


async def _stamp_plan_change(note: str):
    """지시 변경 시 오늘의 작전 상단에 변경 메모 삽입 → 이후 판단에서 옛 규칙 무력화
    (router/handlers/directive_handler.py 이관)"""
    await directive_handler.stamp_plan_change(redis_client, note)


async def _get_active_directives(limit: int = 10) -> str:
    """활성 지시사항 텍스트 (판단·작전 프롬프트 주입용) (router/handlers/directive_handler.py 이관)"""
    return await directive_handler.get_active_directives(db_pool, limit)


async def _handle_directive_command(user_msg: str):
    """지시사항 저장/목록/취소. 해당 없으면 None (router/handlers/directive_handler.py 이관)"""
    return await directive_handler.handle(user_msg, db_pool, redis_client)


async def _handle_setting_command(user_msg: str):
    """전략 설정 실시간 변경 (배포 없음). 해당 없으면 None (router/handlers/setting_handler.py 이관)"""
    return await setting_handler.handle(user_msg, db_pool, redis_client, _send_telegram)


async def _apply_strategy_settings(changes: dict) -> list:
    """전략 설정 변경 공용 적용기 (검증된 changes만 받음). 반환: 적용 전략명
    (router/handlers/setting_handler.py 이관)"""
    return await setting_handler.apply_strategy_settings(db_pool, redis_client, changes)


def _validate_setting(k: str, v) -> tuple:
    """(ok, normalized_value or 오류메시지) (router/handlers/setting_handler.py 이관)"""
    return setting_handler.validate_setting(k, v)


async def _search_past_chats(query: str, limit: int = 5, since: Optional[datetime] = None) -> str:
    """과거 대화 키워드 검색 → 관련 대화 발췌 ('그때 그거' 기억)
    since(기준선)가 주어지면 그 이전의 '[매매기록 ...]' 행(옛 계좌 매매 기억)은 발췌에서 뺀다."""
    try:
        import re as _re
        words = [w for w in _re.findall(r"[가-힣A-Za-z0-9]{2,}", query)
                 if w not in ("자비스", "한강뷰매니저", "그때", "저번", "예전", "우리", "했던", "말한", "얘기")][:4]
        if not words:
            return ""
        conds = " OR ".join(f"content ILIKE ${i+1}" for i in range(len(words)))
        params = [f"%{w}%" for w in words]
        baseline_cond = ""
        if since is not None:
            params.append(since)
            baseline_cond = f" AND NOT (content LIKE '[매매기록 %' AND created_at < ${len(params)})"
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(f"""
                SELECT role, content, created_at FROM jarvis_memory
                WHERE ({conds}) AND created_at < NOW() - INTERVAL '10 minutes'{baseline_cond}
                ORDER BY created_at DESC LIMIT {int(limit)}
            """, *params)
        if not rows:
            return ""
        lines = []
        for r in reversed(rows):
            who = "주인" if r["role"] == "user" else "한강뷰매니저"
            lines.append(f"[{r['created_at'].strftime('%m/%d')}] {who}: {r['content'][:150]}")
        return "\n".join(lines)
    except Exception:
        return ""


async def _get_chat_summaries(limit: int = 3, since: Optional[datetime] = None) -> str:
    """장기 기억: 과거 대화 요약본
    since(기준선)가 주어지면 기준선 당일 이전 하루치 요약('[YYYY-MM-DD] ...')은 뺀다."""
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT content FROM jarvis_notes
                WHERE category='chat_summary' ORDER BY created_at DESC LIMIT $1""",
                limit if since is None else limit * 5)
        contents = [r["content"] for r in rows]
        if since is not None:
            contents = [c for c in contents if not _mem_is_summary_before_baseline(c, since)][:limit]
        return "\n".join(contents)
    except Exception:
        return ""


async def _summarize_old_chats():
    """7일 지난 대화를 일 단위로 요약해 장기 기억으로 이관 (원문 보존, chat.memory 이관)"""
    return await _mem_summarize_old_chats(pool=db_pool, ask_llm_fn=_ask_openwebui)


@app.post("/api/jarvis/chat")
async def jarvis_chat(body: dict):
    """채팅 엔트리 — 웹 대화는 텔레그램으로 미러 전달"""
    res = await _jarvis_chat_impl(body)
    try:
        if not body.get("_no_mirror") and isinstance(res, dict) and res.get("reply"):
            um = (body.get("message") or "")[:600]
            rp = str(res.get("reply"))[:2600]
            asyncio.create_task(_send_telegram(
                f"🌐 <b>웹 대화</b>\n🧑 {um}\n\n🤖 {rp}", store=False, dest="personal"))
    except Exception:
        pass
    return res


async def _jarvis_chat_impl(body: dict):
    """Jarvis AI 채팅 — Open-WebUI 통해서 (텔레그램과 대화 공유). 주식봇 전용."""
    user_msg = body.get("message", "").strip()
    # 텔레그램과 완전히 같은 세션 공유
    session_id = os.getenv("JARVIS_ANALYST_CHAT_ID", "jarvis_main")
    # 채널 구분 — 웹 대화/텔레그램 대화가 같은 세션을 공유해도 대화기록에는 출처를 남긴다
    # (bot/telegram_bot.py가 채널 발신 시 "channel":"telegram"을 body에 실어 보낸다)
    channel = body.get("channel", "web")
    if not user_msg:
        return {"success": False, "error": "메시지가 없어요"}

    router_ctx = intent_router.RouterContext(
        pool=db_pool, redis=redis_client, universe=universe, config=config,
        stock_name_map=STOCK_NAME_MAP,
        session_id=body.get("session_id") or "advice",
        send_telegram=_send_telegram,
        get_kis_token=get_kis_token,
        kis_order=_kis_stock_order,
        analyze_chart=_analyze_chart,
        get_stock_positions=get_stock_positions,
        log_journal=_log_journal,
        web_research=_web_research_stock,
        jarvis_chat=jarvis_chat,
        channel=channel,
        get_balance_fn=_get_balance_for_sizing,
        get_recent_ohlcv_fn=_get_recent_daily_ohlcv_for_sizing,
        get_market_warning_fn=_get_market_warning_for_gate,
        get_quote_fn=_fetch_kis_inquire_price,
        invalidate_positions_cache_fn=invalidate_stock_positions_cache,
        order_source_tag=body.get("_order_source_tag") or "chat",
    )

    try:
        # Tier 1 라우터 앞부분: 지시/설정/감시종목(명령·확정추가)/지식(목록·삭제)
        # (router/intent_router.py — 구 레거시 정규식 9분기 중 앞 6개 분기)
        early_reply = await intent_router.route_early(user_msg, router_ctx)
        if early_reply is not None:
            return {"success": True, "reply": early_reply, "context_used": False}

        # 학습 명령: URL + (배워|학습|공부)
        _url_m = _re_mod.search(r"https?://\S+", user_msg)
        if _url_m and any(k in user_msg for k in ("배워", "학습", "공부", "익혀", "가능한가", "가능해")):
            _learn_url = _url_m.group(0)
            _hint_m = _re_mod.search(r"(?:—|-|특히|위주로|관점)\s*(.+)$", user_msg.replace(_learn_url, "").strip())
            _learn_hint = (_hint_m.group(1).strip() if _hint_m else "")[:60]
            _sid_for_learn = body.get("session_id") or os.getenv("JARVIS_ANALYST_CHAT_ID", "jarvis_main")
            async def _bg_learn():
                try:
                    result = await _learn_from_url(_learn_url, _learn_hint)
                except Exception as le:
                    result = f"❌ 학습 실패: {le}"
                await _send_telegram(f"📚 <b>한강뷰매니저 학습 결과</b>\n{result}", dest="personal")
                # 웹 자비스 대화 기록에도 남김 (다음 화면 로드 시 표시)
                for sid in {_sid_for_learn, os.getenv("JARVIS_ANALYST_CHAT_ID", "jarvis_main"), "pc"}:
                    try:
                        await _save_chat_history(sid, "assistant", result)
                    except Exception:
                        pass
            asyncio.create_task(_bg_learn())
            return {"success": True,
                    "reply": "📚 학습 시작했어요! 영상은 1~3분 걸릴 수 있어요. 끝나면 텔레그램·알림으로 결과 알려드릴게요.",
                    "context_used": False}

        # Tier 1 라우터 뒷부분: 차트 → 능동제안 승인/거절 → 매수제안 승인/거절 → 직접 매매 지시
        # (학습 URL 블록 바로 다음이어야 원본의 분기 우선순위와 동일하다)
        late_reply = await intent_router.route_late(user_msg, router_ctx)
        if late_reply is not None:
            return {"success": True, "reply": late_reply, "context_used": False}

        # 수동 수집 명령
        if any(k in user_msg for k in ["수동 수집", "뉴스 수집", "감성 수집", "데이터 수집"]):
            asyncio.create_task(_manual_collect())
            return {"success": True, "reply": "📰 데이터 수집 시작했어요! 1~2분 후 `/api/data/sentiment` 에서 결과 확인하세요.", "context_used": False}

        # 데이터 기준선(data_baseline.reliable_trading_data_from) — 이전 매매 기억(옛 계좌·버그 구간)은
        # 사용자가 과거를 직접 묻지 않는 한 프롬프트에 넣지 않는다 (아래 4개 경로에 같은 기준으로 적용)
        _baseline = await _mem_get_reliable_baseline(db_pool)
        _past_asked = _snap.wants_past_records(user_msg)
        _since = None if _past_asked else _baseline

        # 포트폴리오 컨텍스트 추가 ([최근 매매] 경로)
        portfolio_ctx = await get_portfolio_context(trades_since=_since)

        # 기억 주입: 관련 과거 대화 + 장기 기억 요약 + 활성 지시
        past_ctx = await _search_past_chats(user_msg, since=_since)  # jarvis_memory 검색 경로
        summaries = await _get_chat_summaries(since=_since)  # jarvis_notes 대화 요약 경로
        directives_now = await _get_active_directives()
        memory_block = ""
        if summaries:
            memory_block += f"\n[장기 기억 — 과거 대화 요약]\n{summaries}\n"
        if past_ctx:
            memory_block += f"\n[관련 과거 대화 발췌]\n{past_ctx}\n"
        if directives_now:
            memory_block += f"\n[현재 활성 지시사항]\n{directives_now}\n"

        # 종목 정보 첨부: 시스템이 아는 종목이면 (감시/보유 여부와 무관하게) 실제 시세·일봉 스냅샷을 붙인다.
        # 판단(포트폴리오 질문인지/종목 질문인지/잡담인지)은 AI에게 맡기고,
        # AI가 모르는 종목이라 판단하면 [[NEED_SEARCH: 종목명]] 태그를 응답에 붙이도록 프롬프트로 지시한다.
        stock_ctx = ""
        _resolved = None   # (symbol, name) — 사용자 메시지에서 인식된 종목
        _snap_ok = False   # 스냅샷 조회 성공 여부
        _tracked = None    # True=보유/감시 대상, False=아님, None=판별 실패(감시 추가 제안을 붙이지 않음)
        try:
            _sym, _nm = await universe.resolve_symbol(user_msg)
            if _sym:
                _resolved = (_sym, _nm)
                _snapshot = await _build_stock_snapshot(_sym, _nm)
                _snap_ok = bool(_snapshot.get("ok"))
                _held, _is_held, _pos_known = "", False, False
                try:
                    _pos_res = await get_stock_positions()
                    if _pos_res.get("success"):
                        _pos_known = True
                        _pos = _pos_res.get("data") or []
                        _pp = next((x for x in _pos if x["symbol"] == _sym), None)
                        if _pp:
                            _is_held = True
                            _held = f"\n보유: {_pp['qty']}주, 평단 {_pp['avg_price']:,}원, 손익 {_pp.get('pnl_rate',0):+.1f}%"
                except Exception:
                    pass
                _watched = None
                try:
                    async with db_pool.acquire() as conn:
                        _watched = bool(await conn.fetchval(
                            "SELECT 1 FROM watchlist WHERE symbol=$1 AND is_active=TRUE", _sym))
                except Exception:
                    pass
                _tracked = True if (_is_held or _watched) else (False if (_pos_known and _watched is False) else None)
                stock_ctx = (f"\n[시스템이 인식한 종목: {_nm}({_sym}) — 질문과 관련 있다면 아래 데이터로 답하라]\n"
                             f"{_snap.format_snapshot(_snapshot)}{_held}\n")
        except Exception as _e:
            logger.debug(f"종목 자동 리서치 스킵: {_e}")

        _answer_rules = _snap.build_answer_rules(
            has_snapshot=bool(_resolved), baseline=_baseline, past_asked=_past_asked,
            news_asked=_snap.asks_news(user_msg))

        _stop_loss_display = await _get_active_stop_loss_display()
        full_msg = (f"{user_msg}\n\n---\n현재 데이터:\n{portfolio_ctx}{stock_ctx}\n{memory_block}\n"
                    "[시스템 주의] 너는 이 대화에서 직접 주문을 실행할 수 없다. "
                    "매매는 사용자가 '종목명(또는 코드) N주 매수/매도' 형식으로 지시하면 시스템이 직접 체결하고 결과를 표시한다. "
                    "네가 '매수 완료/체결'이라고 단정하지 마라. 감시 추가·설정 변경 등 실제로 수행하지 않은 행동을 "
                    "'했다'고 말하지 마라 — 할 수 있으면 [[ACTION]]으로 요청하고, 없으면 '못 한다'고 말하라. "
                    f"손절선({_stop_loss_display}) 도달 시 시스템이 승인 없이 즉시 자동 매도하며, 익절은 구간별로 자동 처리된다 "
                    "(+1~5%는 진입 신호 유지 여부로 보유/전량매도, +5% 이상은 차트·거래량·추세를 분석해 "
                    "HOLD/HALF/ALL 중 자동 판단·실행) — 위 [주식 계좌] 상태를 근거로 정확히 답하라.\n"
                    "[사실 기반 답변 필수] 오늘 매수/매도한 종목을 묻는 질문에는 반드시 위에 제공된 [주식 계좌]·"
                    "[최근 매매] 데이터에 실제로 등장하는 종목만 말하라. 데이터에 없는 종목을 '매수했다'고 "
                    "지어내는 것은 심각한 오류다. 확실하지 않으면 '데이터에서 확인되지 않는다'고 답하라.\n"
                    "[용어 사용 금지] EXECUTE/EXECUTE_SMALL/SKIP/PROPOSE 같은 매매 신호 판정 용어는 "
                    "자동매매 시스템 내부에서 신호를 처리할 때만 쓰는 표시이며, 사람과의 대화 응답에는 "
                    "절대 포함하지 마라. 종목에 대한 의견을 묻는 질문(예: 'OO 어때?')에는 이런 판정 접두어 "
                    "없이 자연스러운 문장으로만 답하라.\n"
                    "[모르는 종목 조사 요청] 위 [시스템이 인식한 종목] 정보가 없는데도 사용자가 특정 종목/기업에 "
                    "대해 묻고 있고(예: 'OO 오늘 어떻게 움직였어?', 'OO 알려줘', 'OO가 뭐하는 회사야') "
                    "네가 그 회사를 잘 모르겠다면, 짧게 안내한 뒤 마지막 줄에 정확히 이 형식으로 추가하라: "
                    '[[NEED_SEARCH: 종목또는회사명]]  '
                    "포트폴리오·보유·수익·계좌 등 사용자 자신의 상황을 묻는 질문에는 이 태그를 절대 쓰지 마라. "
                    "일반 잡담이나 이미 답을 아는 질문에도 쓰지 마라.\n"
                    "[액션 프로토콜] 사용자의 말에 앞으로 계속 적용해야 할 지시(매매 원칙·선호·제한)나 "
                    "구체적 숫자가 포함된 전략 설정 변경(예: '손절 -5%로', '매수금액 100만원으로')이 담겨 있거나, "
                    "특정 종목에 관심을 표하며 지켜봐달라는 취지(예: '지켜봐줘', '관심있게 봐줘', '눈여겨봐줘', "
                    "'좋은 기회 오면 알려줘')가 담겨 있으면, 자연스러운 답변 후 마지막 줄에 딱 한 줄로:\n"
                    '[[ACTION]]{"directive": "저장할 지시 요약(있으면)", "settings": {"stop_loss": -5}, "watch_add": "종목명 또는 코드(감시 추가 요청 시)", "watch_interest": "종목명 또는 코드(관심 표명 시 — 더 자주 확인)"}\n'
                    "형식으로 출력하라. settings는 사용자가 구체적 숫자를 말했을 때만 포함하고, "
                    "'공격적으로', '적극적으로', '보수적으로' 같은 정성적 표현은 숫자로 억지 변환하지 말고 "
                    "directive(지시 문구)로만 저장하라. watch_add와 watch_interest는 문맥으로 스스로 판단하라 — "
                    "특정 키워드가 있어야만 반응하지 말고, '이 종목을 더 챙겨봐달라는 취지구나'라고 읽히면 "
                    "watch_interest를 채워라. "
                    "해당 없으면 [[ACTION]] 줄을 출력하지 마라. 일회성 질문·잡담엔 절대 출력 금지.\n"
                    f"{_answer_rules}\n"
                    "[응답 형식 — 반드시 준수] 최종 결론만 출력하라. "
                    + ("종목 스냅샷이 있는 질문은 [종목 답변 규칙] 형식으로 최대 12줄. " if _resolved else "최대 4문장. ") +
                    "사고 과정, 규칙/지시 인용, 검토 중얼거림, '~라고 답변해야 한다' 류 초안, 같은 내용 반복을 절대 출력하지 마라. "
                    "근거는 핵심 1~2개만 짧게.")

        # 순수 사용자 발화 원문 저장 (STARK v2: full_msg가 아닌 user_msg만 저장하여 오염 방지)
        await _save_chat_history(session_id, "user", user_msg, channel=channel, is_pure_user=True)

        # Open-WebUI 통해서 호출 (순수 LLM 호출, 내부 저장 없음)
        reply = await _ask_openwebui(full_msg, session_id=session_id, trade_memory_since=_since)

        # NEED_SEARCH 태그 감지: AI가 스스로 "이 종목은 모르겠다" 판단했을 때만 웹조사 1회 수행.
        # 웹 조사는 보조 — 스냅샷이 있고 사용자가 뉴스/이슈를 묻지 않았으면 생략하고,
        # 수행하면 출처·날짜가 있는 줄만 "ℹ️ 웹 정보(검증 안 됨)" 아래에 붙인다.
        try:
            _ns = _re_mod.search(r"\[\[NEED_SEARCH:\s*([^\]]+)\]\]", reply)
            if _ns:
                _target = _ns.group(1).strip()[:20]
                reply = reply[:_ns.start()].rstrip()
                if not (_snap_ok and not _snap.asks_news(user_msg)):
                    _web_reply = await _web_research_stock(_target, name=_target, aux=True)
                    if _web_reply:
                        reply = (reply + "\n\n" + _web_reply).strip()
                if not reply.strip():
                    reply = "이 종목은 시스템에서 시세를 확인하지 못했고, 출처·날짜가 확인되는 웹 정보도 찾지 못했어요."
        except Exception as _nse:
            logger.debug(f"NEED_SEARCH 처리 스킵: {_nse}")

        # 액션 프로토콜 파싱: 자연어 지시/설정을 자동 저장·적용
        _added_syms = set()  # 이번 답변에서 감시/관심 등록된 종목 (감시 추가 제안 중복 방지)
        try:
            import re as _re
            m = _re.search(r"\[\[ACTION\]\]\s*(\{.*\})", reply, _re.DOTALL)
            if m:
                action_raw = m.group(1).strip()
                reply = reply[:m.start()].rstrip()  # 표시용 답변에서 액션 줄 제거
                try:
                    action = json.loads(action_raw)
                except Exception:
                    action = {}
                notes = []
                # 지시 저장
                wa = (action.get("watch_add") or "").strip()
                if wa:
                    try:
                        _ws, _wn = await universe.resolve_symbol(wa)
                        if _ws:
                            await watchlist_handler.add_symbol(db_pool, _ws, _wn)
                            _added_syms.add(_ws)
                            notes.append(f"👁️ 감시종목 추가: {_wn}({_ws})")
                        else:
                            notes.append(f"⚠️ 감시 추가 실패: '{wa}' 종목을 찾지 못함")
                    except Exception as we:
                        notes.append(f"⚠️ 감시 추가 오류: {str(we)[:60]}")
                # 관심 표명 — 문맥상 '지켜봐달라'는 취지면 자비스가 스스로 채움 (키워드 매칭 아님)
                wi = (action.get("watch_interest") or "").strip()
                if wi:
                    try:
                        _is, _in = await universe.resolve_symbol(wi)
                        if _is:
                            await watchlist_handler.add_symbol(db_pool, _is, _in, priority=True)
                            _added_syms.add(_is)
                            notes.append(f"⭐ 관심종목 등록: {_in}({_is}) — 더 자주 확인합니다")
                        else:
                            notes.append(f"⚠️ 관심종목 등록 실패: '{wi}' 종목을 찾지 못함")
                    except Exception as we:
                        notes.append(f"⚠️ 관심종목 등록 오류: {str(we)[:60]}")
                d = (action.get("directive") or "").strip()
                if d and len(d) >= 4:
                    saved = await directive_handler.save_directive_with_conflict_resolution(db_pool, redis_client, d)
                    if saved:
                        notes.append(f"📌 지시 #{saved['id']} 저장됨 (해제: '지시 취소 {saved['id']}')")
                        if saved["deactivated"]:
                            notes.append(f"🔄 충돌 지시 자동 해제: {', '.join(saved['deactivated'])}")
                # 설정 적용
                st = action.get("settings") or {}
                valid = {}
                for k, v in st.items():
                    ok, nv = setting_handler.validate_setting(k, v)
                    if ok:
                        valid[k] = nv
                    else:
                        notes.append(f"⚠️ {k} 변경 거부: {nv}")
                if valid:
                    _audit = []
                    applied = await setting_handler.apply_strategy_settings(
                        db_pool, redis_client, valid,
                        path="대화 [[ACTION]] 설정(jarvis_chat)",
                        actor=f"AI 대화 인식(세션 {session_id})", audit_out=_audit)
                    desc = ", ".join(f"{k}={v}" for k, v in valid.items())
                    notes.append(f"⚙️ 설정 적용됨 [{desc}] → {', '.join(applied)}")
                    _alert = strategy_audit.build_alert_text(_audit)
                    await _send_telegram(
                        f"⚙️ 전략 설정 변경 (대화 인식)\n{desc}" + (f"\n{_alert}" if _alert else ""),
                        dest="personal")
                if notes:
                    reply = reply + "\n\n" + "\n".join(notes)
        except Exception as ae:
            logger.warning(f"액션 파싱 오류(무시): {ae}")

        # 감시/보유 대상이 아닌 종목이면 마지막 줄에 추가 제안 (자동 추가는 하지 않는다)
        if _snap.should_suggest_watch(resolved=bool(_resolved), tracked=_tracked, reply=reply,
                                      already_added=bool(_resolved and _resolved[0] in _added_syms)):
            reply = reply.rstrip() + "\n\n" + _snap.watch_suggestion(_resolved[1])

        # 순수 어시스턴트 답변 저장
        await _save_chat_history(session_id, "assistant", reply, channel=channel, is_pure_user=True)

        logger.info(f"Jarvis 웹 응답: {reply[:100]}...")
        return {"success": True, "reply": reply, "context_used": True}

    except Exception as e:
        logger.error(f"Jarvis 오류: {e}")
        return {"success": False, "error": str(e)}


@app.post("/api/jarvis/analyze")
async def jarvis_analyze():
    """정기 포트폴리오 분석 — 자동 호출용"""
    try:
        api_key = config.GEMINI_API_KEY
        if not api_key:
            return {"success": False, "error": "GEMINI_API_KEY 없음"}

        genai.configure(api_key=api_key)
        model = genai.GenerativeModel(
            model_name="gemini-2.5-flash",
            system_instruction=JARVIS_SYSTEM_PROMPT,
        )

        portfolio_ctx = await get_portfolio_context()
        prompt = f"""현재 포트폴리오를 분석하고 간단한 리포트를 작성해주세요.\n다음을 포함하세요:
1. 전체 수익/손실 현황 요약
2. 가장 주목할 종목 1-2개
3. 리스크 경고 (있다면)
4. 단기 액션 제안

포트폴리오 데이터:
{portfolio_ctx}"""

        response = model.generate_content(prompt)
        reply = response.text

        # 텔레그램 전송
        tg_msg = f"📊 <b>한강뷰매니저 정기 분석</b>\n\n{reply}"
        await _send_telegram(tg_msg, dest="personal")

        return {"success": True, "reply": reply}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.get("/api/jarvis/history")
async def jarvis_history():
    """대화 히스토리 조회"""
    history = []
    for msg in _jarvis_history:
        history.append({
            "role": msg.role,
            "text": msg.parts[0].text if msg.parts else "",
        })
    return {"success": True, "data": history}


@app.delete("/api/jarvis/history")
async def jarvis_clear_history():
    """대화 히스토리 초기화"""
    global _jarvis_history
    _jarvis_history = []
    return {"success": True, "message": "대화 초기화 완료"}


# ── 텔레그램 Webhook ─────────────────────────────────────────────

async def _typing_action(chat_id: str, token: str = None):
    """텔레그램 상단 '입력 중...' 표시"""
    _token = token or config.STARK_BOT_TOKEN or config.JARVIS_ANALYST_TOKEN or config.TELEGRAM_TOKEN
    if not _token or not chat_id:
        return
    try:
        import aiohttp as http
        async with http.ClientSession() as session:
            await session.post(
                f"https://api.telegram.org/bot{_token}/sendChatAction",
                json={"chat_id": chat_id, "action": "typing"},
                timeout=http.ClientTimeout(total=5),
            )
    except:
        pass


async def _store_notification(text: str, actions: list = None):
    """시스템 알림센터 저장 (배지용) — actions: [{"label","data"}] 승인 버튼"""
    try:
        import re as _re
        clean = _re.sub(r"<[^>]+>", "", text or "").strip()
        if not clean:
            return
        title = clean.split("\n")[0][:80]
        async with db_pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO notifications (title, body, meta) VALUES ($1, $2, $3)",
                title, clean[:1500], json.dumps(actions, ensure_ascii=False) if actions else None)
    except Exception as e:
        logger.debug(f"알림 저장 실패(무시): {e}")


@app.get("/api/notifications")
async def get_notifications(limit: int = 30):
    return await _rcache(f"cache:noti:{limit}", 5, lambda: _get_notifications_raw(limit))


async def _get_notifications_raw(limit: int = 30):
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT id, title, body, is_read, created_at, meta FROM notifications "
                "ORDER BY created_at DESC LIMIT $1", limit)
            unread = await conn.fetchval(
                "SELECT COUNT(*) FROM notifications WHERE is_read=FALSE")
        out = []
        for r in rows:
            d = dict(r) | {"created_at": r["created_at"].isoformat()}
            acts = []
            if r["meta"]:
                try:
                    for a in json.loads(r["meta"]):
                        data = a.get("data", "")
                        alive = False
                        try:
                            if data.startswith("adv:"):
                                alive = bool(await redis_client.get(f"advice:{data.split(':')[2]}"))
                            elif data.startswith("prop:"):
                                alive = bool(await redis_client.get(f"proposal:{data.split(':')[2]}"))
                        except Exception:
                            pass
                        acts.append({"label": a.get("label"), "data": data, "alive": alive})
                except Exception:
                    pass
            d["meta"] = None
            d["actions"] = acts
            out.append(d)
        return {"success": True, "unread": unread, "data": out}
    except Exception as e:
        return {"success": False, "error": str(e), "unread": 0, "data": []}


@app.post("/api/jarvis/action")
async def jarvis_action(body: dict):
    """웹 승인/거절 버튼 → 텔레그램 콜백과 동일 로직"""
    data = str(body.get("data", ""))
    cmd = None
    if data.startswith("adv:"):
        _, act, n = data.split(":")
        cmd = f"{'승인' if act == 'ok' else '거절'} {n}"
    elif data.startswith("prop:"):
        _, act, _sym = data.split(":")
        cmd = "승인" if act == "ok" else "거절"
    if not cmd:
        return {"success": False, "reply": "알 수 없는 액션"}
    res = await jarvis_chat({"message": cmd, "session_id": body.get("session_id") or "web", "_no_mirror": True})
    return {"success": True, "reply": res.get("reply") or res.get("error") or "처리됨"}


@app.post("/api/notifications/read")
async def mark_notifications_read():
    try:
        try:
            for k in await redis_client.keys("cache:noti:*"):
                await redis_client.delete(k)
        except Exception:
            pass
        async with db_pool.acquire() as conn:
            await conn.execute("UPDATE notifications SET is_read=TRUE WHERE is_read=FALSE")
        return {"success": True}
    except Exception as e:
        return {"success": False, "error": str(e)}


async def _send_telegram(text: str, chat_id: str = None, token: str = None, reply_markup: dict = None,
                          store: bool = True, broadcast: bool = False, dest: str = None):
    """텔레그램 메시지 전송 (내부용) + 시스템 알림센터 저장.

    dest: "personal"(개인방만) | "channel"(채널만) | "both"(개인방+채널). 미지정 시 broadcast로
    하위호환(broadcast=True → "both", False → "personal") — 새 호출은 dest를 명시해야 한다.
    개인방(한강뷰매니저 봇) = 지금 보고 반응할 운영 알림. 채널(한강뷰 운영일지) = 읽는 기록
    ([AT] feat/telegram-routing).
    4096자를 넘는 메시지는 여러 건으로 나눠 보낸다(각 전송 대상마다 독립적으로 분할)."""
    if dest is None:
        dest = "both" if broadcast else "personal"
    if dest not in ("personal", "channel", "both"):
        dest = "personal"

    try:
        _acts = None
        if not store:
            raise StopIteration
        if reply_markup and reply_markup.get("inline_keyboard"):
            _acts = [{"label": b["text"], "data": b["callback_data"]}
                     for row in reply_markup["inline_keyboard"] for b in row]
        await _store_notification(text, _acts)
    except StopIteration:
        pass
    except Exception:
        pass

    from common.telegram import split_text
    chunks = split_text(text or "", limit=4000)

    if dest in ("personal", "both"):
        _token = token or config.STARK_BOT_TOKEN or config.TELEGRAM_TOKEN
        cid = chat_id or config.TELEGRAM_CHAT_ID
        if _token and cid:
            try:
                import aiohttp as http
                async with http.ClientSession() as session:
                    for i, chunk in enumerate(chunks):
                        await session.post(
                            f"https://api.telegram.org/bot{_token}/sendMessage",
                            json={"chat_id": cid, "text": chunk, "parse_mode": "HTML",
                                  **({"reply_markup": reply_markup} if reply_markup and i == 0 else {})},
                            timeout=http.ClientTimeout(total=10),
                        )
            except Exception as e:
                logger.warning(f"텔레그램 전송 실패: {e}")

    # 채널 발송: 커스텀 chat_id/token과 무관하게 항상 기본 봇 토큰 + TELEGRAM_CHANNEL_ID를 쓴다
    # (개인방 전송에 쓰인 커스텀 토큰이 채널에 유효하지 않을 수 있으므로 분리)
    if dest in ("channel", "both"):
        channel_id = os.getenv("TELEGRAM_CHANNEL_ID", "").strip()
        _ch_token = config.STARK_BOT_TOKEN or config.TELEGRAM_TOKEN
        if channel_id and _ch_token:
            try:
                import aiohttp as http
                async with http.ClientSession() as session:
                    for chunk in chunks:
                        await session.post(
                            f"https://api.telegram.org/bot{_ch_token}/sendMessage",
                            json={"chat_id": channel_id, "text": chunk, "parse_mode": "HTML"},
                            timeout=http.ClientTimeout(total=10),
                        )
            except Exception as e:
                logger.warning(f"텔레그램 채널 전송 실패: {e}")


def _kb(rows: list) -> dict:
    """인라인 키보드 헬퍼: [[("라벨","data"),...],...]"""
    return {"inline_keyboard": [[{"text": t, "callback_data": d} for t, d in r] for r in rows]}


async def _get_chat_history(chat_id: str, max_turns: int = 8, only_pure_user: bool = False) -> list:
    """대화 히스토리 로드 — Redis 캐시 우선, 순수 발화 필터링 (chat.memory 이관)"""
    return await _mem_get_chat_history(chat_id, max_turns=max_turns, only_pure_user=only_pure_user, pool=db_pool, redis=redis_client)


async def _save_chat_history(chat_id: str, role: str, content: str, channel: str = "web", is_pure_user: bool = True):
    """대화 히스토리 저장 — PostgreSQL(영구) + Redis(캐시) (chat.memory 이관)"""
    return await _mem_save_chat_history(chat_id, role, content, channel=channel, is_pure_user=is_pure_user, pool=db_pool, redis=redis_client)


async def _save_trade_memory(symbol: str, action: str, price: float,
                              amount: float, result: str, pnl: float = 0,
                              reason: str = ""):
    """매매 결과를 Jarvis 메모리에 저장 (학습용)"""
    now = datetime.now(timezone(timedelta(hours=9))).strftime("%Y-%m-%d %H:%M")
    pnl_str = f" PnL: {pnl:+,.0f}원" if pnl != 0 else ""
    memory_content = (
        f"[매매기록 {now}] {action} {symbol} "
        f"{amount:,.0f}원 @ {price:,.0f}원 → {result}{pnl_str}"
        f"{f' ({reason})' if reason else ''}"
    )
    # 메인 Jarvis 세션에 기록
    session_id = os.getenv("JARVIS_ANALYST_CHAT_ID", "jarvis_main")
    await _save_chat_history(session_id, "system", memory_content)
    logger.info(f"🧠 Jarvis 메모리 저장: {memory_content}")


async def _ask_openwebui(message: str, session_id: str = "telegram", model: str = None,
                         trade_memory_since: Optional[datetime] = None) -> str:
    """Open-WebUI 모델 호출 (순수 LLM 인터페이스, 내부 대화저장 제거, chat.llm 이관)
    trade_memory_since: 채팅 경로 전용 — 히스토리와 Gemini 폴백 컨텍스트에서 기준선 이전 매매 기억을 뺀다"""
    fallback_fn = _ask_gemini_direct
    if trade_memory_since is not None:
        async def fallback_fn(msg, _since=trade_memory_since):
            return await _ask_gemini_direct(msg, trades_since=_since)
    return await _llm_ask_openwebui(message, session_id=session_id, model=model, fallback_fn=fallback_fn,
                                    pool=db_pool, redis=redis_client, trade_memory_since=trade_memory_since)


async def _ask_gemini_direct(message: str, trades_since: Optional[datetime] = None) -> str:
    """Gemini 직접 호출 (Open-WebUI fallback) — 시세 조회 포함"""
    try:
        portfolio_ctx = await get_portfolio_context(trades_since=trades_since)

        # 시세 관련 키워드 감지 → KIS API 직접 조회
        # market/universe.py의 resolve_symbol로 감시종목 여부와 무관하게 전종목(2,500+) 동적 조회
        # (예전엔 8종목 하드코딩 딕셔너리 안에 있는 것만 답할 수 있었음)
        price_ctx = ""
        keywords = ["시세", "현재가", "얼마", "가격", "주가", "시가"]
        if any(k in message for k in keywords):
            code, name = await universe.resolve_symbol(message)
            if code:
                try:
                    import aiohttp as http
                    base_url = config.kis_base_url
                    # 토큰 발급 — 공용 캐시(get_kis_token) 재사용, 매 호출마다 재발급하지 않음
                    token = await get_kis_token()
                    async with http.ClientSession() as sess:
                        hdrs = {"authorization": f"Bearer {token}",
                                "appkey": config.kis_app_key,
                                "appsecret": config.kis_app_secret,
                                "tr_id": "FHKST01010100", "custtype": "P"}
                        pr = await sess.get(
                            f"{base_url}/uapi/domestic-stock/v1/quotations/inquire-price",
                            headers=hdrs, params={"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": code}
                        )
                        output = (await pr.json()).get("output", {})
                        price = int(output.get("stck_prpr", 0))
                        change = float(output.get("prdy_ctrt", 0))
                    if price > 0:
                        price_ctx = f"\n[실시간 시세] {name}({code}): {price:,}원 ({change:+.2f}%)"
                except Exception:
                    pass

        full_msg = f"{message}\n\n---\n현재 데이터:\n{portfolio_ctx}{price_ctx}"
        genai.configure(api_key=config.GEMINI_API_KEY)
        model = genai.GenerativeModel(
            model_name="gemini-2.5-flash",
            system_instruction=JARVIS_SYSTEM_PROMPT,
        )
        response = model.generate_content(full_msg)
        return response.text
    except Exception as e:
        return f"❌ AI 오류: {e}"


def _build_bot_ctx() -> "telegram_bot.BotContext":
    """bot/telegram_bot.py에 넘길 의존성 묶음 — dashboard/main.py 인프라를 그대로 주입."""
    return telegram_bot.BotContext(
        config=config,
        send_telegram=_send_telegram,
        typing_action=_typing_action,
        ask_openwebui=_ask_openwebui,
        jarvis_chat=jarvis_chat,
        get_trades=get_trades,
        trigger_manual_collect=lambda: asyncio.create_task(_manual_collect()),
        session_id=os.getenv("JARVIS_ANALYST_CHAT_ID", "jarvis_main"),
    )


@app.post("/api/telegram/webhook")
async def telegram_webhook(body: dict):
    """STARK 텔레그램 봇 webhook — 메시지 수신 → 라우터+AI 채팅 처리 (bot/telegram_bot.py 이관)"""
    return await telegram_bot.handle_update(body, _build_bot_ctx())


@app.get("/api/telegram/set-webhook")
async def set_telegram_webhook(request: fastapi.Request):
    """STARK 텔레그램 webhook URL 등록 (bot/telegram_bot.py 이관)"""
    # 현재 서버 URL 자동 감지 — Railway는 항상 HTTPS
    base_url = str(request.base_url).rstrip("/").replace("http://", "https://")
    return await telegram_bot.register_webhook(base_url, config)


@app.get("/api/debug/stock-account")
async def debug_stock_account():
    """KIS output2 raw 데이터 확인용 (디버그)"""
    try:
        import aiohttp as http
        base = config.kis_base_url
        token = await get_kis_token()
        if not token:
            return {"success": False, "error": "KIS 토큰 발급 실패"}
        import ssl as _ssl
        _ssl_ctx = _ssl.create_default_context()
        _ssl_ctx.check_hostname = False
        _ssl_ctx.verify_mode = _ssl.CERT_NONE
        _connector = http.TCPConnector(ssl=_ssl_ctx)

        async with http.ClientSession(connector=_connector) as session:
            headers = {
                "authorization": f"Bearer {token}",
                "appkey": config.kis_app_key,
                "appsecret": config.kis_app_secret,
                "tr_id": "VTTC8434R" if config.KIS_IS_PAPER else "TTTC8434R",
                "custtype": "P",
            }
            acct = config.kis_account_no.replace("-", "")
            params = {
                "CANO": acct[:8],
                "ACNT_PRDT_CD": acct[8:] if len(acct) > 8 else "01",
                "AFHR_FLPR_YN": "N", "OFL_YN": "",
                "INQR_DVSN": "02", "UNPR_DVSN": "01",
                "FUND_STTL_ICLD_YN": "N", "FNCG_AMT_AUTO_RDPT_YN": "N",
                "PRCS_DVSN": "01", "CTX_AREA_FK100": "", "CTX_AREA_NK100": "",
            }
            res = await session.get(
                f"{base}/uapi/domestic-stock/v1/trading/inquire-balance",
                headers=headers, params=params,
                timeout=http.ClientTimeout(total=10),
            )
            raw = await res.json()
            out2 = raw.get("output2", [{}])
            summary = out2[0] if out2 else {}
            return {"success": True, "output2_keys": list(summary.keys()), "output2_data": summary}
    except Exception as e:
        return {"success": False, "error": str(e)}


# ── 보유 포지션 API ──────────────────────────────────────

_stock_positions_lock: Optional[asyncio.Lock] = None
_stock_positions_cache: Optional[dict] = None
_stock_positions_cache_ts: float = 0.0
_STOCK_POSITIONS_CACHE_TTL: float = 10.0
_last_cash_source: Optional[str] = None  # 예수금 계산에 쓰인 필드 — 바뀔 때만 로그


def invalidate_stock_positions_cache() -> None:
    """주식 보유 포지션 메모리 캐시 즉시 무효화 (주문 완료 후 다음 판단·조회 최신화용).
    주문 체결 시점은 잔고(매수가능조회) 사이징 캐시도 함께 최신화해야 하는 시점과 같으므로
    ([AT] fix/balance-cache) 이 함수의 모든 호출부(채팅 주문 응답불명 재확인, 신호 경로
    execute 체결 확정)에서 잔고 캐시도 함께 비운다."""
    global _stock_positions_cache, _stock_positions_cache_ts
    _stock_positions_cache = None
    _stock_positions_cache_ts = 0.0
    invalidate_stock_balance_cache()


@app.get("/api/positions/stock")
async def get_stock_positions():
    return await _rcache("cache:positions:stock", 20, lambda: _get_stock_positions_raw())


async def _get_stock_positions_raw():
    """KIS API - 주식 보유 포지션 실시간 조회 (동시 호출 직렬화 + 10초 캐시 + 10초 타임아웃)"""
    global _stock_positions_lock, _stock_positions_cache, _stock_positions_cache_ts, _last_cash_source
    import time

    now_ts = time.time()
    if _stock_positions_cache is not None and (now_ts - _stock_positions_cache_ts) < _STOCK_POSITIONS_CACHE_TTL:
        return dict(_stock_positions_cache)

    if _stock_positions_lock is None:
        _stock_positions_lock = asyncio.Lock()

    async with _stock_positions_lock:
        now_ts = time.time()
        if _stock_positions_cache is not None and (now_ts - _stock_positions_cache_ts) < _STOCK_POSITIONS_CACHE_TTL:
            return dict(_stock_positions_cache)

        try:
            import aiohttp as http
            base = config.kis_base_url
            token = await get_kis_token()
            if not token:
                raise RuntimeError("KIS 토큰 발급 실패")

            import ssl as _ssl
            acct = config.kis_account_no.replace("-", "")
            params = {
                "CANO": acct[:8],
                "ACNT_PRDT_CD": acct[8:] if len(acct) > 8 else "01",
                "AFHR_FLPR_YN": "N", "OFL_YN": "",
                "INQR_DVSN": "02", "UNPR_DVSN": "01",
                "FUND_STTL_ICLD_YN": "N", "FNCG_AMT_AUTO_RDPT_YN": "N",
                "PRCS_DVSN": "01", "CTX_AREA_FK100": "", "CTX_AREA_NK100": "",
            }
            timeout = http.ClientTimeout(total=10)

            data = {}
            res_status = 0
            # 재발급 조건은 의미가 확인된 코드만 사용한다: EGW00121/EGW00123(토큰 관련) 또는
            # msg1에 "만료"/"token" 포함. 예전엔 "EGW00" 접두사 전체를 매칭해 토큰 만료가
            # 아닌 다른 오류에도 force_new가 발생, 공유 Redis 토큰 키가 지워져 다른 서비스에
            # 영향을 줬다([AT] fix/token-reissue-condition). EGW00201(초당 거래건수 초과)은
            # 재발급이 아니라 1.5초 후 1회 재시도만 한다(get_market_warning 등과 동일 패턴).
            for attempt in range(2):
                _ssl_ctx = _ssl.create_default_context()
                _ssl_ctx.check_hostname = False
                _ssl_ctx.verify_mode = _ssl.CERT_NONE
                headers = {
                    "authorization": f"Bearer {token}",
                    "appkey": config.kis_app_key,
                    "appsecret": config.kis_app_secret,
                    "tr_id": "VTTC8434R" if config.KIS_IS_PAPER else "TTTC8434R",
                    "custtype": "P",
                }
                async with http.ClientSession(connector=http.TCPConnector(ssl=_ssl_ctx)) as session:
                    try:
                        res = await session.get(
                            f"{base}/uapi/domestic-stock/v1/trading/inquire-balance",
                            headers=headers, params=params,
                            timeout=timeout,
                        )
                    except (asyncio.TimeoutError, TimeoutError):
                        logger.error("❌ KIS 보유 포지션 조회 타임아웃 (10초 초과)")
                        raise

                    data = await res.json()
                    res_status = res.status

                if res_status == 200 and data.get("rt_cd") == "0":
                    break

                msg_cd = data.get("msg_cd", "None")
                msg1 = data.get("msg1", "")
                _masked_msg1 = msg1.replace(acct, "********") if acct else msg1

                if attempt == 0 and msg_cd == "EGW00201":
                    logger.warning(
                        f"⏳ KIS 보유 포지션 조회 속도제한(EGW00201) — 1.5초 후 재시도 | msg1={_masked_msg1}"
                    )
                    await asyncio.sleep(1.5)
                    continue

                is_expired_token = (
                    msg_cd in ("EGW00121", "EGW00123")
                    or "만료" in msg1 or "token" in msg1.lower()
                )
                if attempt == 0 and is_expired_token:
                    logger.warning(
                        f"⚠️ KIS 토큰 만료 감지(msg_cd={msg_cd}) → 재발급 후 포지션 재조회 | msg1={_masked_msg1}"
                    )
                    try:  # [AT] feat/health-report — 점검 리포트용 재발급 횟수 기록
                        _reissue_key = f"health:token_reissue:{datetime.now(KST).strftime('%Y-%m-%d')}"
                        await redis_client.incr(_reissue_key)
                        await redis_client.expire(_reissue_key, 86400 * 7)
                    except Exception:
                        pass
                    token = await get_kis_token(force_new=True)
                    if not token:
                        break
                    continue
                break

            if res_status != 200 or data.get("rt_cd") != "0":
                rt_cd = data.get("rt_cd", "None")
                msg_cd = data.get("msg_cd", "None")
                msg1 = data.get("msg1", "")
                if acct:
                    msg1 = msg1.replace(acct, "********")
                err_msg = msg1 or msg_cd or f"KIS 잔고 조회 실패 (HTTP {res_status})"
                logger.error(
                    f"❌ KIS 잔고 조회 실패: HTTP {res_status} | rt_cd={rt_cd} | msg_cd={msg_cd} | msg1={msg1}"
                )
                try:
                    snap = await redis_client.get("positions:last_ok")
                    if snap:
                        d = json.loads(snap if isinstance(snap, str) else snap.decode())
                        if d.get("account", {}).get("cash", 0) > 0 or d.get("account", {}).get("total_eval", 0) > 0:
                            d["stale"] = True
                            d["error"] = f"KIS 조회 실패({err_msg[:40]}) — 마지막 확인 데이터 표시"
                            return d
                except Exception:
                    pass
                return {"success": False, "error": err_msg, "data": []}

            positions = []
            for row in data.get("output1", []):
                qty = int(row.get("hldg_qty", 0))
                if qty <= 0:
                    continue
                try:
                    sellable = int(row.get("ord_psbl_qty", qty) or qty)
                except Exception:
                    sellable = qty
                positions.append({
                    "symbol":    row.get("pdno"),
                    "name":      row.get("prdt_name"),
                    "qty":       qty,
                    "sellable_qty": sellable,
                    "avg_price": int(float(row.get("pchs_avg_pric", 0) or 0)),
                    "cur_price": int(row.get("prpr", 0)),
                    "pnl":       int(row.get("evlu_pfls_amt", 0)),
                    "pnl_rate":  float(row.get("evlu_pfls_rt", 0) or 0),
                })
            # output2: 계좌 총평가 요약
            out2 = data.get("output2", [{}])
            summary = out2[0] if out2 else {}
            if not summary:
                err_msg = data.get("msg1") or "KIS 잔고 응답(output2) 비어있음"
                logger.warning(f"⚠️ KIS 잔고 응답 이상: {err_msg}")
                # 다른 실패 분기(HTTP/rt_cd 오류, 예외)와 동일하게 last_ok 스냅샷으로
                # 폴백한다 — 여기만 폴백이 없으면 held_symbols가 빈 집합이 되어 아침
                # 스캐너가 실제 보유종목을 비활성화하는 사고로 이어진다([AT]
                # fix/holdings-daily-collect). 폴백 데이터에는 stale 표시를 유지한다.
                try:
                    snap = await redis_client.get("positions:last_ok")
                    if snap:
                        d = json.loads(snap if isinstance(snap, str) else snap.decode())
                        if d.get("account", {}).get("cash", 0) > 0 or d.get("account", {}).get("total_eval", 0) > 0:
                            d["stale"] = True
                            d["error"] = f"KIS 조회 실패({err_msg[:40]}) — 마지막 확인 데이터 표시"
                            return d
                except Exception:
                    pass
                return {"success": False, "error": err_msg, "data": []}

            total_eval = int(summary.get("tot_evlu_amt", 0) or 0)
            stock_eval = int(summary.get("scts_evlu_amt", 0) or 0)  # 유가증권평가금액(주식평가)
            # 예수금: 총평가-주식평가가 총자산과 항상 일관되는 값이라 최우선 —
            # prvs_rcdl_excc_amt(D+2)/nxdy_excc_amt(D+1)는 모의투자 등에서 한동안 0으로
            # 비어 있을 수 있고, dnca_tot_amt는 매수해도 D+2 결제 전까지 안 줄어 혼동
            # 유발이라 위 값들이 모두 없을 때의 최후 폴백으로만 쓴다
            derived_cash = total_eval - stock_eval
            if 0 < derived_cash < total_eval:
                cash_val = derived_cash
                cash_source = "total_eval-stock_eval"
            else:
                cash_val = int(summary.get("prvs_rcdl_excc_amt", 0) or 0)   # D+2 예수금
                cash_source = "prvs_rcdl_excc_amt"
                if cash_val == 0:
                    cash_val = int(summary.get("nxdy_excc_amt", 0) or 0)    # D+1 예수금
                    cash_source = "nxdy_excc_amt"
                if cash_val == 0:
                    cash_val = int(summary.get("dnca_tot_amt", 0) or 0)     # 예수금총액
                    cash_source = "dnca_tot_amt"
            if cash_source != _last_cash_source:
                logger.info(f"💰 예수금 계산 소스 변경: {cash_source} (cash={cash_val:,}원)")
                _last_cash_source = cash_source

            total_pnl, total_pnl_rate = compute_total_pnl(total_eval)
            account = {
                "total_eval":   total_eval,
                "stock_eval":   stock_eval,
                "cash":         cash_val,
                "buy_amount":   int(summary.get("pchs_amt_smtl_amt", 0)),
                "pnl":          int(summary.get("evlu_pfls_smtl_amt", 0)),
                "pnl_rate":     float(summary.get("asst_icdc_erng_rt", 0) or 0),
                "total_pnl":       total_pnl,       # 누적 손익 (시작 자금 대비)
                "total_pnl_rate":  total_pnl_rate,
                "_raw_keys":    list(summary.keys()),  # 디버그용
            }
            result = {"success": True, "data": positions, "account": account}
            # 마지막 성공 스냅샷 보관 (주말 KIS 점검 등 실패 시 폴백용, 7일)
            try:
                await redis_client.setex("positions:last_ok", 86400 * 7,
                                          json.dumps({**result, "snapshot_at": datetime.now(KST).isoformat()}, default=str))
            except Exception:
                pass

            _stock_positions_cache = result
            _stock_positions_cache_ts = time.time()
            return result
        except Exception as e:
            if isinstance(e, (asyncio.TimeoutError, TimeoutError)):
                logger.error("❌ KIS 보유 포지션 조회 타임아웃 (10초 초과)")
            else:
                logger.error(f"❌ KIS 보유 포지션 조회 예외: {type(e).__name__}: {e}")
            # 실패 시 마지막 성공 스냅샷으로 폴백 (유효한 데이터가 있을 때만)
            try:
                snap = await redis_client.get("positions:last_ok")
                if snap:
                    d = json.loads(snap if isinstance(snap, str) else snap.decode())
                    if d.get("account", {}).get("cash", 0) > 0 or d.get("account", {}).get("total_eval", 0) > 0:
                        d["stale"] = True
                        d["error"] = f"KIS 조회 실패({str(e)[:40]}) — 마지막 확인 데이터 표시"
                        return d
            except Exception:
                pass
            return {"success": False, "error": str(e), "data": []}




_stock_balance_lock: Optional[asyncio.Lock] = None
_stock_balance_cache: Optional[dict] = None
_stock_balance_cache_ts: float = 0.0
_STOCK_BALANCE_CACHE_TTL: float = 15.0


def invalidate_stock_balance_cache() -> None:
    """주식 매수가능 잔고(사이징용) 메모리 캐시 즉시 무효화 — invalidate_stock_positions_cache와
    항상 함께 비워진다([AT] fix/balance-cache)."""
    global _stock_balance_cache, _stock_balance_cache_ts
    _stock_balance_cache = None
    _stock_balance_cache_ts = 0.0


@app.get("/api/balance/stock")
async def get_stock_balance():
    return await _get_stock_balance_raw()


async def _get_stock_balance_raw():
    """KIS API - 주식 잔고(매수가능조회) — 동시 호출 직렬화 + 15초 캐시([AT] fix/balance-cache).
    채팅·신호 경로 사이징(_get_balance_for_sizing)과 한도 계산이 매수 판단마다 이 엔드포인트를
    불러 KIS 속도제한(EGW00201)에 자주 걸렸다(10/2 실측) — get_stock_positions/
    _get_stock_positions_raw와 동일한 락+TTL 캐시 패턴을 적용한다. 성공 응답만 캐시하고,
    실패/속도제한 응답은 캐시하지 않는다."""
    global _stock_balance_lock, _stock_balance_cache, _stock_balance_cache_ts
    import time

    now_ts = time.time()
    if _stock_balance_cache is not None and (now_ts - _stock_balance_cache_ts) < _STOCK_BALANCE_CACHE_TTL:
        return dict(_stock_balance_cache)

    if _stock_balance_lock is None:
        _stock_balance_lock = asyncio.Lock()

    async with _stock_balance_lock:
        now_ts = time.time()
        if _stock_balance_cache is not None and (now_ts - _stock_balance_cache_ts) < _STOCK_BALANCE_CACHE_TTL:
            return dict(_stock_balance_cache)

        try:
            import aiohttp as http
            base = config.kis_base_url
            # 토큰 발급 — 공용 캐시(get_kis_token) 재사용, 매 호출마다 재발급하지 않음
            token = await get_kis_token()
            async with http.ClientSession() as session:
                headers = {
                    "authorization": f"Bearer {token}",
                    "appkey": config.kis_app_key,
                    "appsecret": config.kis_app_secret,
                    "tr_id": "VTTC8908R" if config.KIS_IS_PAPER else "TTTC8908R",
                    "custtype": "P",
                }
                acct = config.kis_account_no.replace("-", "")
                params = {
                    "CANO": acct[:8],
                    "ACNT_PRDT_CD": acct[8:] if len(acct) > 8 else "01",
                    "PDNO": "005930", "ORD_UNPR": "0",
                    "ORD_DVSN": "01", "CMA_EVLU_AMT_ICLD_YN": "Y", "OVRS_ICLD_YN": "N",
                }
                res = await session.get(
                    f"{base}/uapi/domestic-stock/v1/trading/inquire-psbl-order",
                    headers=headers, params=params
                )
                data = await res.json()
                if res.status != 200 or data.get("rt_cd") != "0":
                    err_msg = data.get("msg1") or data.get("msg_cd") or f"KIS 잔고 조회 실패 (HTTP {res.status})"
                    return {"success": False, "error": err_msg}
                output = data.get("output", {})
                # 총평가금액(tot_evlu_amt)은 inquire-psbl-order 응답에 없는 필드라 예전엔 항상 0이었다.
                # inquire-balance(get_stock_positions의 account.total_eval)에서 읽는다. 조회 실패/stale이면
                # total=0으로 두어 호출부(채팅 사이징)가 매수를 보류하게 한다([AT] fix/balance-fields).
                total_eval = 0
                try:
                    _pos = await get_stock_positions()
                    if (isinstance(_pos, dict) and _pos.get("success", False)
                            and not _pos.get("stale", False)):
                        total_eval = int((_pos.get("account") or {}).get("total_eval", 0) or 0)
                except Exception as _pe:
                    logger.warning(f"총평가금액 조회 실패(total=0 처리): {_pe}")
                result = {
                    "success": True,
                    "data": {
                        "cash":  int(output.get("ord_psbl_cash", 0)),
                        "total": total_eval,
                    }
                }
                _stock_balance_cache = result  # total=0이어도 캐시(속도제한 보호). 호출부가 매수를 보류한다
                _stock_balance_cache_ts = time.time()
                return dict(result)
        except Exception as e:
            return {"success": False, "error": str(e)}



# ── 전략 관리 API ──────────────────────────────────────

@app.get("/api/strategies")
async def get_strategies(bot: str = None):
    return await _rcache(f"cache:strategies:{bot}", 20, lambda: _get_strategies_raw(bot))


async def _get_strategies_raw(bot: str = None):
    """전략 설정 조회"""
    try:
        import json
        async with db_pool.acquire() as conn:
            if bot:
                rows = await conn.fetch("SELECT * FROM strategy_config WHERE bot=$1 ORDER BY id", bot)
            else:
                rows = await conn.fetch("SELECT * FROM strategy_config ORDER BY bot, id")
            data = []
            for r in rows:
                params = r["params"]
                if isinstance(params, str):
                    try:
                        params = json.loads(params)
                    except:
                        params = {}
                elif params is None:
                    params = {}
                data.append({
                    "id":        r["id"],
                    "bot":       r["bot"],
                    "name":      r["name"],
                    "is_active": r["is_active"],
                    "params":    params,
                    "updated_at": r["updated_at"].isoformat() if r["updated_at"] else None,
                })
            return {"success": True, "data": data}
    except Exception as e:
        return {"success": False, "error": str(e)}


async def _invalidate_strategy_cache():
    try:
        for k in await redis_client.keys("cache:strategies:*"):
            await redis_client.delete(k)
    except Exception:
        pass


@app.post("/api/strategies/update")
async def update_strategy(body: dict):
    return await _update_strategy_raw(body)


async def _update_strategy_raw(body: dict):
    """전략 ON/OFF + 파라미터 저장"""
    try:
        import json
        bot     = body.get("bot")
        name    = body.get("name")
        active  = body.get("is_active", False)
        params  = body.get("params", {})

        # 최대 보유 종목수: 1~100 정수만 저장 (범위 밖이면 저장하지 않고 사유 반환)
        sync_max_positions = bot == "stock_trader" and isinstance(params, dict) and "max_positions" in params
        if sync_max_positions:
            ok, v = setting_handler.validate_max_positions(params["max_positions"])
            if not ok:
                return {"success": False, "error": v}
            params["max_positions"] = v

        # stop_loss 안전 범위 검증 ([AT] fix/strategy-config-guard): stock_trader는 -15 ~ -2(%)만 저장
        if bot == "stock_trader" and isinstance(params, dict) and "stop_loss" in params:
            ok, v = setting_handler.validate_setting("stop_loss", params["stop_loss"])
            if not ok:
                return {"success": False, "error": v}
            params["stop_loss"] = v

        before_params = None
        async with db_pool.acquire() as conn:
            try:
                _row = await conn.fetchrow(
                    "SELECT params FROM strategy_config WHERE bot=$1 AND name=$2", bot, name)
                if _row and _row["params"] is not None:
                    before_params = (_row["params"] if isinstance(_row["params"], dict)
                                     else json.loads(_row["params"]))
            except Exception:
                before_params = None
            await conn.execute("""
                UPDATE strategy_config
                SET is_active=$1, params=$2, updated_at=NOW()
                WHERE bot=$3 AND name=$4
            """, active, json.dumps(params), bot, name)

            # Redis에 전략 변경 알림
            await redis_client.publish("strategy:update", json.dumps({
                "bot": bot, "name": name, "is_active": active, "params": params
            }))

        # 신호 루프(첫 활성 전략)와 execution_guard(활성 전략 1건)가 서로 다른 행을 읽어도
        # 한도가 어긋나지 않도록 stock_trader 전 전략에 같은 값을 맞춘다 (redis 알림 포함)
        if sync_max_positions:
            await setting_handler.apply_strategy_settings(
                db_pool, redis_client, {"max_positions": params["max_positions"]},
                path="대시보드 설정 화면 API(max_positions 동기화)", actor="웹 대시보드 요청")

        # 감사 기록 + 텔레그램 알림 ([AT] fix/strategy-config-guard)
        try:
            _entry = strategy_audit.build_entry(
                path="대시보드 설정 화면 API(POST /api/strategies/update)",
                actor="웹 대시보드 요청(인증 없음, 호출자 미상)", bot=bot, name=name,
                before=before_params, after=params if isinstance(params, dict) else {})
            await strategy_audit.record(redis_client, _entry)
            _alert = strategy_audit.build_alert_text([_entry])
            if _alert:
                await _send_telegram(_alert, dest="personal")
        except Exception as _ae:
            logger.warning(f"전략 설정 감사/알림 실패(무시): {_ae}")

        # 저장 이후에 캐시를 비워야 화면이 방금 저장한 값을 바로 다시 읽는다
        await _invalidate_strategy_cache()
        return {"success": True, "message": f"{name} 전략 {'활성화' if active else '비활성화'} 완료"}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.on_event("startup")
async def create_strategy_table():
    """서버 시작 시 전략 테이블 초기화"""
    try:
        async with db_pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO strategy_config (bot, name, is_active, params) VALUES
                ('stock_trader','MA크로스',true,'{"short":5,"long":20,"stop_loss":-2,"take_profit":5,"buy_amount":500000,"max_positions":5}'),
                ('stock_trader','RSI반등',false,'{"period":14,"entry":30,"exit":60,"stop_loss":-2,"buy_amount":500000}'),
                ('stock_trader','볼린저밴드',false,'{"period":20,"std":2,"stop_loss":-2,"buy_amount":500000}'),
                ('crypto_trader','MACD',true,'{"fast":12,"slow":26,"signal":9,"candle_min":60,"stop_loss":-3,"take_profit":7,"buy_amount":500000}'),
                ('crypto_trader','변동성돌파',false,'{"k":0.5,"candle_min":1440,"close_time":"09:00","stop_loss":-3}'),
                ('crypto_trader','RSI과매도',false,'{"period":14,"entry":25,"exit":65,"stop_loss":-3,"buy_amount":500000}')
                ON CONFLICT (bot, name) DO NOTHING;
            """)
            logger.info("✅ strategy_config 테이블 초기화 완료")
    except Exception as e:
        logger.error(f"strategy_config 초기화 실패: {e}")


@app.post("/api/strategies/add")
async def add_strategy(body: dict):
    """새 전략 추가"""
    return await _add_strategy_raw(body)


async def _add_strategy_raw(body: dict):
    """새 전략 추가 본체 (테스트 가능하도록 라우트에서 분리)"""
    try:
        import json
        bot     = body.get("bot")
        name    = body.get("name", "").strip()
        active  = body.get("is_active", False)
        params  = body.get("params", {})

        if not name:
            return {"success": False, "message": "전략명을 입력해주세요"}

        if bot == "stock_trader" and isinstance(params, dict) and "stop_loss" in params:
            ok, v = setting_handler.validate_setting("stop_loss", params["stop_loss"])
            if not ok:
                return {"success": False, "message": v}
            params["stop_loss"] = v

        async with db_pool.acquire() as conn:
            exists = await conn.fetchrow(
                "SELECT id FROM strategy_config WHERE bot=$1 AND name=$2", bot, name
            )
            if exists:
                return {"success": False, "message": f"'{name}' 전략이 이미 존재해요"}

            await conn.execute("""
                INSERT INTO strategy_config (bot, name, is_active, params)
                VALUES ($1, $2, $3, $4)
            """, bot, name, active, json.dumps(params))

        try:
            _entry = strategy_audit.build_entry(
                path="전략 추가 API(POST /api/strategies/add)", actor="웹 대시보드 요청(호출자 미상)",
                bot=bot, name=name, before=None, after=params if isinstance(params, dict) else {})
            await strategy_audit.record(redis_client, _entry)
            await _send_telegram(
                f"🛠 <b>전략 추가</b>\n경로: {_entry['path']}\n{bot}/{name}: {json.dumps(params, ensure_ascii=False)}",
                dest="personal")
        except Exception as _ae:
            logger.warning(f"전략 추가 감사/알림 실패(무시): {_ae}")

        return {"success": True, "message": f"{name} 전략 추가 완료"}
    except Exception as e:
        return {"success": False, "message": str(e)}


# ── 모의 데이터 API ──────────────────────────────────────
import random, math
from datetime import datetime, timedelta

# 종목/코인 기준 가격 (실제와 비슷한 수준)
_STOCK_BASE = {
    "005930": {"name": "삼성전자",    "price": 74200},
    "000660": {"name": "SK하이닉스",  "price": 198000},
    "035420": {"name": "NAVER",       "price": 215000},
    "035720": {"name": "카카오",      "price": 43500},
    "005380": {"name": "현대차",      "price": 232000},
    "068270": {"name": "셀트리온",    "price": 178000},
    "373220": {"name": "LG에너지솔루션", "price": 310000},
    "323410": {"name": "카카오뱅크",  "price": 24800},
}

_CRYPTO_BASE = {
    "KRW-BTC": {"name": "비트코인",  "price": 142_850_000},
    "KRW-ETH": {"name": "이더리움",  "price": 5_230_000},
    "KRW-SOL": {"name": "솔라나",    "price": 318_000},
    "KRW-XRP": {"name": "리플",      "price": 3_250},
    "KRW-ADA": {"name": "에이다",    "price": 810},
}

def _jitter(base: float, pct: float = 0.015) -> float:
    """기준가에서 ±pct 범위 랜덤 변동"""
    return round(base * (1 + random.uniform(-pct, pct)))

def _change_rate(base: float, cur: float) -> float:
    return round((cur - base) / base * 100, 2)


@app.get("/api/watchlist")
async def get_watchlist():
    """감시 종목 전체 조회"""
    try:
        rows = await db.get_watchlist(active_only=False)
        for r in rows:
            if r.get("created_at"):
                r["created_at"] = r["created_at"].isoformat()
            if r.get("updated_at"):
                r["updated_at"] = r["updated_at"].isoformat()
        return {"success": True, "data": rows}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.post("/api/watchlist")
async def add_watchlist(body: dict):
    """감시 종목 추가 — Jarvis 또는 수동"""
    symbol  = body.get("symbol", "").strip().upper()
    name    = body.get("name", "")
    added_by = body.get("added_by", "manual")
    reason  = body.get("reason", "")
    if not symbol:
        return {"success": False, "error": "종목 코드 필요"}
    ok = await db.add_watchlist(symbol, name, added_by, reason)
    if ok:
        return {"success": True, "message": f"{name or symbol} 감시 종목 추가 완료"}
    return {"success": False, "error": "추가 실패"}


@app.delete("/api/watchlist/{symbol}")
async def remove_watchlist(symbol: str):
    """감시 종목 제거"""
    ok = await db.remove_watchlist(symbol.upper())
    if ok:
        return {"success": True, "message": f"{symbol} 감시 종목 제거 완료"}
    return {"success": False, "error": "제거 실패"}


def _extract_principles(text: str) -> str:
    """'근거원칙: K12,R7' 인용에서 K(jarvis_notes id)·R(learning_rules rule_id) 토큰을
    모두 뽑는다. 두 글자는 서로 다른 테이블의 id라 접두사를 지우면 구분이 사라지므로
    보존해서 반환한다([AT] fix/principle-stats-rid — 이전엔 K만 매칭해 learning_rules
    기반 R 인용이 principle_stats 집계에서 통째로 누락됐다)."""
    import re as _r
    m = _r.search(r"근거\s*원칙\s*[:：]\s*([KR\d,\s]+)", text or "")
    if not m:
        return ""
    tokens = _r.findall(r"[KR]\d+", m.group(1))
    return ",".join(sorted(set(tokens)))


async def _log_journal(bot: str, symbol: str, name: str, action: str,
                        strategy: str, signal_reason: str,
                        jarvis_decision: str, jarvis_reason: str,
                        executed: bool, order_success: bool,
                        price: float, qty: float, source: str = "auto",
                        low_price: bool = False, surge_5d: bool = False):
    """매매일지: 모든 판단(EXECUTE/SKIP 포함)을 구조화 기록 — 학습의 원재료.

    정본 구분([AT] fix/late-fill-journal-and-finalize-guard): 체결 수량·금액·손익의 정본은 trade_history이고,
    trade_journal은 "판단 로그"(SKIP·차단 포함)다. 부분체결 후 늘어난 체결분은 common/late_fill_tracker가
    jarvis_decision=EXECUTE_LATE_FILL_INCREMENT 1행으로 추가 기록한다(채점·원칙 성과·EXECUTE 집계 제외).

    low_price/surge_5d는 진입위험 관찰(shadow) 플래그([AT] feat/entry-risk-shadow) —
    stark/execution_guard.py가 체결 확정 시점에 넘겨준다. 매매 판단에는 쓰지 않는 관찰
    전용 값이라 호출부 대부분은 기본값(False)을 그대로 쓴다."""
    try:
        async with db_pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO trade_journal (bot,symbol,name,action,strategy,signal_reason,
                 jarvis_decision,jarvis_reason,executed,order_success,price,qty,source, principles,
                 low_price,surge_5d) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13, $14, $15, $16)
            """, bot, symbol, name, action, strategy, (signal_reason or "")[:500],
                 jarvis_decision, (jarvis_reason or "")[:300],
                 executed, order_success, float(price or 0), float(qty or 0), source,
                 _extract_principles(jarvis_reason), bool(low_price), bool(surge_5d))
    except Exception as e:
        logger.warning(f"매매일지 기록 실패: {e}")


@app.get("/api/training/summary")
async def training_summary(days: int = 14):
    return await _rcache("cache:training:summary", 30, lambda: _training_summary_raw(days))


@app.get("/api/stark/decisions")
async def stark_decisions(limit: int = 200, include_observe: bool = False):
    return await _stark_decisions_raw(limit, include_observe)


async def _stark_decisions_raw(limit: int = 200, include_observe: bool = False):
    try:
        # 관찰 전용 행(exit_judge/exit_shadow)은 기본 목록에서 제외한다([AT] feat/exit-shadow-judgment).
        # 응답 형태는 그대로. include_observe=true 로 부르면 전부 돌려준다.
        rows = await get_recent_decisions(db_pool, limit, exclude_sources=(
            None if include_observe else OBSERVE_ONLY_SOURCES))
        return {"success": True, "data": rows}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.get("/api/stark/decisions/{symbol}")
async def stark_decisions_by_symbol(symbol: str, limit: int = 5):
    return await _stark_decisions_by_symbol_raw(symbol, limit)


async def _stark_decisions_by_symbol_raw(symbol: str, limit: int = 5):
    try:
        rows = await get_decisions_by_symbol(db_pool, symbol, limit, exclude_sources=OBSERVE_ONLY_SOURCES)
        return {"success": True, "data": rows}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.get("/api/learning/sources")
async def learning_sources_list(limit: int = 50):
    try:
        rows = await get_learning_sources(limit, db_pool)
        return {"success": True, "data": rows}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.get("/api/learning/sources/{source_id}")
async def learning_source_detail(source_id: int):
    try:
        detail = await get_learning_source_detail(source_id, db_pool)
        if not detail:
            return {"success": False, "error": "not found"}
        rules = await get_rules_by_source(source_id, db_pool)
        detail["rules"] = rules
        return {"success": True, "data": detail}
    except Exception as e:
        return {"success": False, "error": str(e)}


async def _training_summary_raw(days: int = 14):
    """트레이닝 페이지용: 교훈 목록 + 일별 채점 성적"""
    try:
        async with db_pool.acquire() as conn:
            # 트레이닝 페이지에도 비활성화된 교훈은 노출하지 않는다([AT] fix/lesson-hygiene)
            lessons = await conn.fetch("""
                SELECT content, created_at FROM jarvis_notes
                WHERE category='lesson' AND is_active=TRUE ORDER BY created_at DESC LIMIT 20""")
            daily = await conn.fetch("""
                SELECT DATE(ts AT TIME ZONE 'Asia/Seoul') AS d,
                       COUNT(*) FILTER (WHERE jarvis_decision IN ('EXECUTE','EXECUTE_SMALL') AND eval_pnl_rate >= $2)  AS exec_hit,
                       COUNT(*) FILTER (WHERE jarvis_decision IN ('EXECUTE','EXECUTE_SMALL') AND eval_pnl_rate < $2)   AS exec_miss,
                       COUNT(*) FILTER (WHERE jarvis_decision='SKIP' AND eval_pnl_rate >= $2)     AS skip_missed,
                       COUNT(*) FILTER (WHERE jarvis_decision='SKIP' AND eval_pnl_rate < $2)      AS skip_good,
                       COUNT(*) AS total
                FROM trade_journal
                WHERE ts >= NOW() - ($1 || ' days')::interval AND eval_at IS NOT NULL
                  AND jarvis_decision IS DISTINCT FROM 'RULE_EXIT_SELL'
                GROUP BY 1 ORDER BY 1 DESC""", str(days), SCORE_HIT_THRESHOLD_PCT)
        return {"success": True,
                "lessons": [{"content": r["content"], "ts": r["created_at"].isoformat()} for r in lessons],
                "daily": [{"date": str(r["d"]), "exec_hit": r["exec_hit"], "exec_miss": r["exec_miss"],
                            "skip_good": r["skip_good"], "skip_missed": r["skip_missed"],
                            "total": r["total"]} for r in daily]}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.get("/training", response_class=HTMLResponse)
async def training_page():
    with open("static/training.html", encoding="utf-8") as f:
        return f.read()


def _strip_mobile_nav(html: str) -> str:
    """PC 임베드용: 모바일 하단탭 <div class="nav">...</div> 를 서버에서 완전히 제거"""
    import re as _r
    html = _r.sub(r'<div class="nav">.*?</div>\s*', '', html, flags=_r.S)
    html = _r.sub(r'<nav class="bottom-nav">.*?</nav>\s*', '', html, flags=_r.S)
    html = html.replace("padding-bottom:60px", "padding-bottom:20px")
    html = html.replace("padding-bottom:64px", "padding-bottom:20px")
    return html


@app.get("/pc/embed/{page}", response_class=HTMLResponse)
async def pc_embed_page(page: str):
    """PC 데스크 전용: 하단탭이 서버에서 아예 제거된 페이지 버전"""
    file_map = {"strategy": "static/strategy.html",
                "training": "static/training.html",
                "logs": "static/logs.html",
                "stark": "static/stark.html"}
    fp = file_map.get(page)
    if not fp:
        return HTMLResponse("Not found", status_code=404)
    with open(fp, encoding="utf-8") as f:
        html = f.read()
    return _strip_mobile_nav(html)


@app.get("/pc", response_class=HTMLResponse)
async def pc_page():
    with open("static/pc/index.html", encoding="utf-8") as f:
        return f.read()


@app.api_route("/api/jarvis/review/run", methods=["GET", "POST"])
async def run_review_now():
    """복기 수동 실행 (교훈 생성 테스트)"""
    try:
        async with db_pool.acquire() as conn:
            latest = await conn.fetchval("""
                SELECT DATE(ts AT TIME ZONE 'Asia/Seoul') FROM trade_journal
                WHERE bot='stock_trader'
                  AND jarvis_decision IS DISTINCT FROM 'RULE_EXIT_SELL'
                ORDER BY ts DESC LIMIT 1""")
        await _jarvis_evening_review(latest)
        return {"success": True, "reviewed_date": str(latest),
                "note": "복기 실행됨 — 트레이닝 페이지에서 교훈 확인"}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.get("/api/stock/name")
async def stock_name_lookup(code: str):
    """종목코드 → 종목명 (역방향 조회, 내부 서비스용)
    종목마스터 캐시/DB에 없어도 watchlist에 등록돼 있으면 그 이름을 사용 (감시종목은 항상 이름이 있음)"""
    name = universe.code_cache.get(code)
    if not name:
        try:
            async with db_pool.acquire() as conn:
                name = await conn.fetchval("SELECT name FROM stocks WHERE symbol=$1", code)
        except Exception:
            name = None
    if not name:
        try:
            async with db_pool.acquire() as conn:
                name = await conn.fetchval("SELECT name FROM watchlist WHERE symbol=$1", code)
        except Exception:
            pass
    return {"code": code, "name": name or code}


@app.get("/api/stock/lookup")
async def stock_lookup(q: str):
    sym, nm = await universe.resolve_symbol(q)
    db_count = 0
    similar = []
    try:
        async with db_pool.acquire() as conn:
            db_count = await conn.fetchval("SELECT COUNT(*) FROM stocks")
            if not sym and len(q) >= 2:
                rows = await conn.fetch(
                    "SELECT symbol, name FROM stocks WHERE name LIKE '%' || $1 || '%' LIMIT 10", q[:2])
                similar = [f"{r['name']}({r['symbol']})" for r in rows]
    except Exception as e:
        db_count = f"error: {e}"
    return {"query": q, "query_bytes": q.encode("utf-8").hex(), "symbol": sym, "name": nm,
            "memory_cache_size": len(universe.name_cache), "db_count": db_count,
            "similar_names_found": similar}


@app.api_route("/api/cache/flush", methods=["GET", "POST"])
async def flush_bad_cache():
    """0원/빈 데이터로 고착된 캐시 강제 삭제"""
    keys = ["cache:positions:stock", "cache:market:index", "cache:prices:stock"]
    n = 0
    for k in keys:
        try:
            n += await redis_client.delete(k)
        except Exception:
            pass
    return {"success": True, "cleared": n}


@app.api_route("/api/stock/reload_cache", methods=["GET", "POST"])
async def reload_stock_cache():
    """종목 캐시 즉시 강제 갱신 (pykrx, 수 분 소요될 수 있음)"""
    asyncio.create_task(sync_stock_universe(db_pool, universe))
    return {"success": True, "note": "백그라운드 갱신 시작됨 — 잠시 후 /api/stock/lookup으로 확인"}


@app.api_route("/api/stock/purge_and_reload", methods=["GET", "POST"])
async def purge_and_reload_stock_cache():
    """오염된 종목마스터 데이터를 완전 삭제 후 pykrx로 재적재 (일회성 복구용)"""
    try:
        async with db_pool.acquire() as conn:
            deleted = await conn.fetchval("SELECT COUNT(*) FROM stocks")
            await conn.execute("TRUNCATE TABLE stocks")
        universe.replace_cache({})
        asyncio.create_task(sync_stock_universe(db_pool, universe))
        return {"success": True, "purged": deleted,
                "note": "삭제 후 재적재 시작 — pykrx라 5~15분 소요, 이후 /api/stock/lookup으로 확인"}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.get("/api/jarvis/knowledge")
async def list_knowledge():
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT id, content, created_at FROM jarvis_notes WHERE category='knowledge' "
                "AND is_active=TRUE ORDER BY created_at DESC LIMIT 100")
            core = await conn.fetch(
                "SELECT id, content FROM jarvis_notes WHERE category='knowledge_core' "
                "AND is_active=TRUE ORDER BY id")
        stats = {}
        try:
            async with db_pool.acquire() as conn:
                st = await conn.fetch("SELECT principle_id, applied, hits FROM principle_stats")
            stats = {r["principle_id"]: {"applied": r["applied"], "hits": r["hits"]} for r in st}
        except Exception:
            pass
        return {"success": True,
                "core": [{"id": r["id"], "content": r["content"],
                          **stats.get(r["id"], {"applied": 0, "hits": 0})} for r in core],
                "data": [{"id": r["id"], "content": r["content"], "ts": r["created_at"].isoformat()} for r in rows]}
    except Exception as e:
        return {"success": False, "error": str(e), "data": []}


@app.post("/api/jarvis/knowledge/delete")
async def delete_knowledge(body: dict):
    try:
        async with db_pool.acquire() as conn:
            await conn.execute("UPDATE jarvis_notes SET is_active=FALSE WHERE id=$1", int(body.get("id")))
        return {"success": True}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.get("/api/jarvis/plan")
async def get_jarvis_plan():
    try:
        cached = await redis_client.get("jarvis:daily_plan")
        plan = cached if isinstance(cached, str) else (cached or b"").decode()
        return {"success": True, "plan": plan or ""}
    except Exception as e:
        return {"success": False, "error": str(e), "plan": ""}


@app.get("/api/account/stock")
async def account_stock_summary():
    """데스크 헤더용 계좌 요약"""
    try:
        res = await get_stock_positions()
        acct = res.get("account", {}) if isinstance(res, dict) else {}
        return {"success": True, "data": {
            "total_eval": acct.get("total_eval", 0),
            "pnl": acct.get("pnl", acct.get("total_pnl", 0)),
            "cash": acct.get("cash", 0),
            "total_pnl": acct.get("total_pnl", 0),
            "total_pnl_rate": acct.get("total_pnl_rate", 0)}}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.get("/api/chart/raw/{symbol}")
async def get_chart_raw(symbol: str):
    """차트 API 디버그: KIS 원응답 요약"""
    try:
        token = await get_kis_token()
        import ssl as _ssl
        _c = _ssl.create_default_context(); _c.check_hostname = False; _c.verify_mode = _ssl.CERT_NONE
        from datetime import timedelta as _td
        end = datetime.now(KST).strftime("%Y%m%d")
        start = (datetime.now(KST) - _td(days=60)).strftime("%Y%m%d")
        async with _aiohttp.ClientSession(connector=_aiohttp.TCPConnector(ssl=_c)) as sess:
            r = await sess.get(
                f"{config.kis_base_url}/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice",
                headers={"authorization": f"Bearer {token}", "appkey": config.kis_app_key,
                         "appsecret": config.kis_app_secret,
                         "tr_id": "FHKST03010100", "custtype": "P"},
                params={"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": symbol,
                        "FID_INPUT_DATE_1": start, "FID_INPUT_DATE_2": end,
                        "FID_PERIOD_DIV_CODE": "D", "FID_ORG_ADJ_PRC": "1"},
                timeout=_aiohttp.ClientTimeout(total=8))
            data = await r.json()
        o2 = data.get("output2") or []
        return {"rt_cd": data.get("rt_cd"), "msg1": data.get("msg1"),
                "count": len(o2),
                "first": {k: o2[0].get(k) for k in list(o2[0].keys())[:8]} if o2 else None}
    except Exception as e:
        return {"error": str(e)}


def _resample_ohlcv(rows: list, period: str) -> list:
    """일봉 → 주봉(W)/월봉(M) 합성"""
    if period == "D" or not rows:
        return rows
    out, bucket, key = [], [], None
    from datetime import datetime as _dt
    for r in rows:
        d = _dt.strptime(r["date"], "%Y%m%d")
        k = f"{d.isocalendar()[0]}-{d.isocalendar()[1]}" if period == "W" else d.strftime("%Y%m")
        if k != key and bucket:
            out.append({"date": bucket[-1]["date"],
                        "open": bucket[0]["open"], "high": max(b["high"] for b in bucket),
                        "low": min(b["low"] for b in bucket), "close": bucket[-1]["close"],
                        "vol": sum(b["vol"] for b in bucket)})
            bucket = []
        key = k
        bucket.append(r)
    if bucket:
        out.append({"date": bucket[-1]["date"],
                    "open": bucket[0]["open"], "high": max(b["high"] for b in bucket),
                    "low": min(b["low"] for b in bucket), "close": bucket[-1]["close"],
                    "vol": sum(b["vol"] for b in bucket)})
    return out


@app.get("/api/chart/analysis/{symbol}")
async def get_chart_analysis(symbol: str):
    return await _rcache(f"cache:chart:ana:{symbol}", 300, lambda: _get_chart_analysis_raw(symbol))


async def _get_chart_analysis_raw(symbol: str):
    """자비스 차트 리서치 텍스트"""
    try:
        name = ""
        try:
            async with db_pool.acquire() as conn:
                name = await conn.fetchval("SELECT name FROM watchlist WHERE symbol=$1", symbol) or ""
        except Exception:
            pass
        txt = await _analyze_chart(symbol, name)
        return {"success": bool(txt), "analysis": txt or "차트 데이터 부족"}
    except Exception as e:
        return {"success": False, "error": str(e)}


_MINUTE_TTL_LIVE = 10       # 평일 장중 1분봉 원본 캐시(초)
_MINUTE_TTL_CLOSED = 1800   # 평일 15:40 이후·주말 (더 이상 변하지 않음)
_minute_locks: dict = {}    # 종목별 동시 미스 합치기(single-flight) — 단위 전환 연타가 KIS를 여러 번 부르지 않게


def _minute_raw_ttl(now=None) -> int:
    """1분봉 원본 캐시 TTL: 평일 15:40 이후·주말은 1800초, 그 외 10초"""
    now = now or datetime.now(KST)
    if now.weekday() >= 5 or now.time().replace(tzinfo=None) >= dtime(15, 40):
        return _MINUTE_TTL_CLOSED
    return _MINUTE_TTL_LIVE


async def _fetch_minute_1m_raw(symbol: str) -> tuple:
    """KIS 당일 1분봉 원본 → ([{date,time,open,high,low,close,vol}] 오래된→최신, 실패사유)
    최근 ~120봉. 데이터가 있으면 사유는 빈 문자열. KIS 호출은 일봉과 같은 동시 호출 제한·'초당' 재시도를
    적용하며, 사유의 계좌번호·키는 마스킹한다."""
    try:
        token = await get_kis_token()
        if not token:
            logger.warning(f"분봉 조회 불가 [{symbol}] KIS 토큰 없음")
            return [], "KIS 토큰 없음"
        import ssl as _ssl
        _c = _ssl.create_default_context(); _c.check_hostname = False; _c.verify_mode = _ssl.CERT_NONE
        now_hm = datetime.now(KST).strftime("%H%M%S")
        async with _aiohttp.ClientSession(connector=_aiohttp.TCPConnector(ssl=_c)) as sess:
            data = await _kis_quote_get(
                sess, config.kis_base_url,
                token, "/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice",
                "FHKST03010200",
                {"FID_ETC_CLS_CODE": "", "FID_COND_MRKT_DIV_CODE": "J",
                 "FID_INPUT_ISCD": symbol, "FID_INPUT_HOUR_1": now_hm,
                 "FID_PW_DATA_INCU_YN": "Y"},
                symbol, "분봉")
        msg = _scrub_kis_msg(data.get("msg1"))
        if data.get("rt_cd") != "0":
            err = msg or f"KIS 분봉 조회 실패 (rt_cd={data.get('rt_cd')})"
            logger.warning(f"분봉 실패 [{symbol}] rt_cd={data.get('rt_cd')} msg_cd={data.get('msg_cd')} msg={msg[:80]}")
            return [], err
        rows = data.get("output2", []) or []
        out = []
        for it in rows:
            try:
                out.append({"date": it.get("stck_bsop_date","") ,
                            "time": it.get("stck_cntg_hour",""),
                            "open": int(it.get("stck_oprc",0) or 0),
                            "high": int(it.get("stck_hgpr",0) or 0),
                            "low": int(it.get("stck_lwpr",0) or 0),
                            "close": int(it.get("stck_prpr",0) or 0),
                            "vol": int(it.get("cntg_vol",0) or 0)})
            except Exception:
                pass
        out = [o for o in out if o["close"] > 0]
        _dm = {}
        for o in out:
            _dm[o["date"] + o["time"][:4]] = o  # 분 단위 중복 제거
        out = sorted(_dm.values(), key=lambda x: x["date"] + x["time"])
        if not out:
            return [], (f"분봉 데이터 없음 (KIS 응답: {msg})" if msg else "분봉 데이터 없음")
        return out, ""
    except Exception as e:
        err = f"분봉 조회 예외: {type(e).__name__}: {_scrub_kis_msg(e)}"[:200]
        logger.warning(f"분봉 조회 실패 [{symbol}]: {err}")
        return [], err


def _resample_minute(rows: list, unit: int) -> list:
    """1분봉 원본 → unit(1/5/30)분봉 합성"""
    if unit <= 1 or not rows:
        return rows
    merged, bucket, key = [], [], None

    def flush():
        merged.append({"date": bucket[-1]["date"], "time": bucket[-1]["time"],
                       "open": bucket[0]["open"], "high": max(b["high"] for b in bucket),
                       "low": min(b["low"] for b in bucket), "close": bucket[-1]["close"],
                       "vol": sum(b["vol"] for b in bucket)})

    for r_ in rows:
        hm = r_["time"][:4]
        k = f"{r_['date']}{int(hm[:2]):02d}{(int(hm[2:4])//unit)*unit:02d}"
        if k != key and bucket:
            flush()
            bucket = []
        key = k
        bucket.append(r_)
    if bucket:
        flush()
    return merged


async def _minute_cache_get(key: str):
    try:
        if redis_client:
            c = await redis_client.get(key)
            if c:
                return json.loads(c if isinstance(c, str) else c.decode())
    except Exception:
        pass
    return None


async def _get_minute_rows(symbol: str) -> tuple:
    """종목별 1분봉 원본 (rows, err, cache_hit). Redis 캐시 후 미스일 때만 KIS 조회.
    단위(1m/5m/30m)와 무관하게 같은 원본을 쓰므로 단위 전환은 KIS 호출 0회. 빈 결과·실패는 캐시하지 않는다."""
    key = f"cache:chart:min1:{symbol}"
    cached = await _minute_cache_get(key)
    if cached:
        return cached, "", True
    async with _minute_locks.setdefault(symbol, asyncio.Lock()):
        cached = await _minute_cache_get(key)  # 대기 중 다른 요청이 채웠을 수 있음
        if cached:
            return cached, "", True
        rows, err = await _fetch_minute_1m_raw(symbol)
        if rows and not err:
            try:
                if redis_client:
                    await redis_client.setex(key, _minute_raw_ttl(), json.dumps(rows))
            except Exception:
                pass
        return rows, err, False


@app.get("/api/chart/{symbol}")
async def get_chart_data(symbol: str, days: int = 30, period: str = "D"):
    return await _rcache(f"cache:chart:{symbol}:{period}:{days}", ttl_for(period), lambda: _get_chart_data_raw(symbol, days, period))


async def _get_chart_data_raw(symbol: str, days: int = 30, period: str = "D"):
    """차트 데이터: OHLCV 전체 (period=D/W/M, 스파크라인 호환 c 키 유지)"""
    try:
        pu = period.lower()
        if pu in ("1m", "5m", "30m"):
            unit = int(pu[:-1])
            t0 = _time.monotonic()
            raw, err, hit = await _get_minute_rows(symbol)
            logger.info(f"분봉 조회 [{symbol}] 단위={pu} 캐시={'히트' if hit else '미스'} "
                        f"결과={'성공' if raw else '실패'} {(_time.monotonic() - t0) * 1000:.0f}ms")
            if not raw:
                # 일봉과 같은 형식: 조용히 빈 목록 대신 사유 전달 (캐시되지 않음)
                return {"success": False, "error": err or "분봉 데이터 없음", "data": []}
            rows = _resample_minute(raw, unit)
            return {"success": True, "minute": True, "data": [
                {"d": r["date"], "t": r["time"], "o": r["open"], "h": r["high"],
                 "l": r["low"], "c": r["close"], "v": r["vol"]} for r in rows]}
        fetch_days = days if period == "D" else min(600, days * (7 if period == "W" else 30))
        rows, err = await _fetch_daily_ohlcv_ex(symbol, min(600, fetch_days))
        if not rows:
            # 빈 목록을 조용히 성공으로 돌려주면 화면이 "차트데이터 없음"만 표시 → 사유 전달 (캐시되지 않음)
            return {"success": False, "error": err or "일봉 데이터 없음", "data": []}
        rows = _resample_ohlcv(rows, period.upper())
        return {"success": True, "data": [
            {"d": r["date"], "o": r["open"], "h": r["high"],
             "l": r["low"], "c": r["close"], "v": r["vol"]} for r in rows]}
    except Exception as e:
        return {"success": False, "error": str(e), "data": []}


@app.get("/api/journal")
async def get_journal(days: int = 7):
    return await _rcache(f"cache:journal:{days}", 10, lambda: _get_journal_raw(days))


async def _get_journal_raw(days: int = 7):
    """매매일지 조회 + 요약 (EXECUTE율, 체결수, SKIP수)"""
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT ts, bot, symbol, name, action, strategy,
                       jarvis_decision, jarvis_reason, executed, order_success,
                       price, qty, source
                FROM trade_journal
                WHERE ts >= NOW() - ($1 || ' days')::interval
                  AND jarvis_decision IS DISTINCT FROM 'RULE_EXIT_SELL'
                ORDER BY ts DESC LIMIT 200
            """, str(days))
        total = len(rows)
        executes = sum(1 for r in rows if r["executed"])
        fills = sum(1 for r in rows if r["order_success"])
        data = []
        for r in rows:
            _ts_kst = r["ts"].astimezone(KST) if r["ts"] else None
            d = dict(r) | {"ts": _ts_kst.isoformat() if _ts_kst else None}
            if not d.get("name") and d.get("symbol"):
                d["name"] = await _code_to_name(d["symbol"])
            data.append(d)
        return {"success": True,
                "summary": {"total_signals": total, "executes": executes,
                             "skips": total - executes, "fills": fills,
                             "execute_rate": round(executes / total * 100, 1) if total else 0},
                "data": data}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.post("/api/jarvis/exit_decision")
async def jarvis_exit_decision(request: Request):
    """익절 판단 전용: 보유종목이 수익권일 때 HOLD/HALF/ALL 판단"""
    try:
        body = await request.json()
        symbol = body.get("symbol", "")
        name = body.get("name", symbol)
        qty = int(body.get("qty", 0))
        avg_price = float(body.get("avg_price", 0))
        cur_price = float(body.get("cur_price", 0))
        pnl_rate = float(body.get("pnl_rate", 0))
        if not symbol or qty <= 0:
            return {"decision": "HOLD", "reason": "데이터 부족", "status": "no_data"}

        ana = await _analyze_chart(symbol, name)
        knowledge = await _get_jarvis_knowledge(6)
        lessons = await _get_jarvis_lessons(3)
        prompt = f"""너는 한국 주식 트레이더 한강뷰매니저다. 보유 중인 수익 종목의 익절 시점을 판단하라.

[종목] {name}({symbol})
[보유] {qty}주, 평단 {avg_price:,.0f}원, 현재가 {cur_price:,.0f}원, 손익률 {pnl_rate:+.1f}%

[차트 분석]
{ana or '(데이터 부족)'}

[학습한 매매 원칙]
{knowledge or '(없음)'}

[최근 교훈]
{lessons or '(없음)'}

판단 기준: 추세 지속力·거래량·과열 신호(RSI 등 언급되면 참고)·저항선 근접도를 종합하라.
반드시 다음 중 하나로 시작해서 이유를 한 줄로:
- HOLD: 상승 여력 있음, 계속 보유
- HALF: 추세 약화 조짐, 절반만 매도해 수익 확정
- ALL: 추세 전환·모멘텀 소진, 전량 매도"""
        out = await _ask_openwebui(prompt, session_id="daily_plan")
        m = _re_mod.search(r"\b(HOLD|HALF|ALL)\b", (out or "").upper())
        decision = m.group(1) if m else "HOLD"
        reason = (out or "").strip()[:200]
        # status 는 기록 전용 추가 필드([AT] feat/exit-decision-log) — decision/reason 값은 그대로.
        return {"decision": decision, "reason": reason, "status": "ok" if m else "parse_fail"}
    except Exception as e:
        logger.error(f"익절 판단 오류: {e}")
        return {"decision": "HOLD", "reason": f"판단 오류: {e}", "status": "error"}


async def _exit_shadow_self_history(symbol: str) -> str:
    """오늘 이 종목에 대한 자비스 매수 판단 이력(stark/context_collector.py self_history와 같은 조회·문구). 없으면 ""."""
    try:
        async with db_pool.acquire() as conn:
            hist = await conn.fetch("""
                SELECT jarvis_decision, price, ts
                FROM trade_journal
                WHERE symbol=$1 AND bot='stock_trader'
                  AND jarvis_decision IS DISTINCT FROM 'EXECUTE_LATE_FILL_INCREMENT'
                  AND jarvis_decision IS DISTINCT FROM 'RULE_EXIT_SELL'
                  AND DATE(ts AT TIME ZONE 'Asia/Seoul') = (NOW() AT TIME ZONE 'Asia/Seoul')::date
                ORDER BY ts
            """, symbol)
        if not hist:
            return ""
        skips = [h for h in hist if h["jarvis_decision"] == "SKIP"]
        return f"- 오늘 매수 판단 {len(hist)}회 (SKIP {len(skips)}회), 첫 판단가 {float(hist[0]['price'] or 0):,.0f}원"
    except Exception:
        return ""


async def _exit_shadow_holding_minutes(symbol: str) -> Optional[int]:
    """해당 종목 '현재 보유'의 최초 BUY 체결 시각부터 지금까지 경과 분(trade_history 기준). 계산 불가면 None."""
    from common import exit_shadow_log as _xs
    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT id, side, quantity, ts FROM trade_history
                WHERE bot='stock_trader' AND asset_type='stock' AND symbol=$1
                ORDER BY ts, id
            """, symbol)
        return _xs.holding_minutes([dict(r) for r in rows], datetime.now(KST))
    except Exception as e:
        logger.warning(f"shadow 보유 경과 계산 실패 [{symbol}]: {e}")
        return None


async def _exit_shadow_raw(body: Dict[str, Any]) -> Dict[str, Any]:
    """보유 종목 보유/매도 의견(관찰 전용). 기존 /api/jarvis/exit_decision 과
    프롬프트·세션을 섞지 않는다(session_id='exit_shadow'). 이 응답은 어떤 주문에도 쓰이지 않는다."""
    from common import exit_shadow_log as _xs
    symbol = str(body.get("symbol", "") or "")
    name = body.get("name") or symbol
    try:
        qty = int(body.get("qty", 0))
        avg_price = float(body.get("avg_price", 0))
        cur_price = float(body.get("cur_price", 0))
        pnl_rate = float(body.get("pnl_rate", 0))
    except (TypeError, ValueError):
        return {"opinion": None, "confidence": None, "reason": "입력 오류", "status": "no_data"}
    if not symbol or qty <= 0:
        return {"opinion": None, "confidence": None, "reason": "데이터 부족", "status": "no_data"}
    peak = body.get("peak_price")

    async def _safe(coro, default=""):
        try:
            return await coro
        except Exception:
            return default

    chart = await _safe(_analyze_chart(symbol, name))
    directives = _strip_internal_ids(await _safe(_get_active_directives(10)))
    knowledge = await _safe(_get_jarvis_knowledge(6))
    lessons = await _safe(_get_jarvis_lessons(3))
    self_hist = await _safe(_exit_shadow_self_history(symbol))
    stop_txt = await _safe(_get_active_stop_loss_display(), None)
    stop_pct = _xs.parse_stop_loss_display(stop_txt)
    hold_min = await _safe(_exit_shadow_holding_minutes(symbol), None)
    kospi = kosdaq = None
    try:
        res = await get_market_index()
        d = res.get("data", {}) if isinstance(res, dict) else {}
        kospi = (d.get("KOSPI") or {}).get("change_rate")
        kosdaq = (d.get("KOSDAQ") or {}).get("change_rate")
    except Exception:
        pass
    peak_v = float(peak) if isinstance(peak, (int, float)) and peak > 0 else None
    meta = {
        "holding_minutes": hold_min, "stop_loss_pct": stop_pct,
        "stop_distance_pct": _xs.stop_distance_pct(pnl_rate, stop_pct),
        "kospi_rate": kospi, "kosdaq_rate": kosdaq,
    }
    prompt = _xs.build_prompt({
        "symbol": symbol, "name": name, "qty": qty, "avg_price": avg_price, "cur_price": cur_price,
        "pnl_rate": pnl_rate, "holding_minutes": hold_min, "peak_price": peak_v,
        "drawdown_pct": _xs.drawdown_from_peak_pct(peak_v, cur_price), "stop_loss_pct": stop_pct,
        "stop_distance_pct": meta["stop_distance_pct"], "kospi_rate": kospi, "kosdaq_rate": kosdaq,
        "chart": chart, "directives": directives, "knowledge": knowledge, "lessons": lessons,
        "self_history": self_hist,
    })
    out = await _ask_openwebui(prompt, session_id=_xs.SESSION_ID)
    opinion, conf, reason = _xs.parse_opinion(out)
    return {"opinion": opinion, "confidence": conf, "reason": reason,
            "status": "ok" if opinion else "parse_fail", "meta": meta}


@app.post("/api/jarvis/exit_shadow")
async def jarvis_exit_shadow(request: Request):
    try:
        return await _exit_shadow_raw(await request.json())
    except Exception as e:
        logger.error(f"exit_shadow 오류: {e}")
        return {"opinion": None, "confidence": None, "reason": f"의견 오류: {e}"[:200], "status": "error"}


# ── 리스크 기반 포지션 사이징 (PM 승인, 2026-09-30) ────────────────────
# 확신도 배율: EXECUTE=1.0배, EXECUTE_SMALL/PROPOSE(규칙 밖 강신호 자동승격 포함)=0.5배.
# stock_trader/main.py가 신호에 실어 보낸 base_amount(기본×변동성 금액)에 곱한 뒤
# cash(예수금)로 최종 캡을 건다.
STOCK_CONFIDENCE_MULT_EXECUTE = 1.0
STOCK_CONFIDENCE_MULT_SMALL = 0.5


def _apply_stock_confidence_sizing(signal: Dict[str, Any], is_small: bool) -> int:
    """주식 매수 신호의 최종 수량 산정.
    최종 매수금액 = signal["base_amount"](기본×변동성) × 확신도배율, 예수금(signal["cash"])
    초과 시 예수금 기준으로 제한한다. base_amount 가 없는 구버전 신호는 기존
    EXECUTE_SMALL 절반 수량 로직으로만 폴백한다(확신도 배율과 이중 적용되지 않는다).

    최종 매수금액이 1주 가격보다 작으면 과거처럼 1주를 강제 매수하지 않고 0을 반환한다
    — RISK_PER_TRADE_PCT 기준 손실 상한이 고가 종목에서 깨지는 것을 막기 위함
    ([AT] fix/sizing-below-one-share). 호출부는 반환값이 0이면 "size_below_one_share"로
    SKIP 처리해야 하며, 사유 문자열은 signal["sizing_skip_reason"]에 담아 둔다."""
    price = signal.get("price", 0)
    qty = signal.get("qty", 0)
    base_amount = signal.get("base_amount")

    if not (isinstance(base_amount, (int, float)) and base_amount > 0 and price and price > 0):
        if is_small:
            try:
                qty = max(1, int(float(qty) // 2))
            except Exception:
                pass
        return qty

    confidence_mult = STOCK_CONFIDENCE_MULT_SMALL if is_small else STOCK_CONFIDENCE_MULT_EXECUTE
    final_amount = base_amount * confidence_mult
    # 전략별 배율([AT] feat/strategy-size-multiplier) — 확신도 배율 뒤, 예수금 캡·종목당 비중 상한
    # (execution_guard.resolve_single_stock_cap_qty) 앞. 적용 사실은 signal에 남겨 호출부가 기록한다.
    from common import position_sizing as _ps
    strat_mult = _ps.strategy_size_multiplier(signal.get("strategy"))
    if strat_mult != 1.0:
        _cash0 = signal.get("cash")
        _pre = base_amount * confidence_mult
        if isinstance(_cash0, (int, float)) and _cash0 > 0:
            _pre = min(_pre, _cash0)
        signal["qty_before_strategy_mult"] = int(_pre // price)
        final_amount *= strat_mult
        signal["strategy_mult"] = strat_mult
        logger.info(f"strategy_mult={strat_mult:g} 적용 [{signal.get('symbol')}] 전략={signal.get('strategy')}")
    cash = signal.get("cash")
    if isinstance(cash, (int, float)) and cash > 0:
        final_amount = min(final_amount, cash)

    if final_amount < price:
        signal["sizing_skip_reason"] = (
            f"1주 가격 미만: 금액 {final_amount:,.0f}원 < 1주 {price:,.0f}원"
        )
        return 0

    return int(final_amount // price)


@app.post("/api/jarvis/signal")
async def jarvis_signal(request: Request):
    return await _jarvis_signal_impl(request)


async def _jarvis_signal_impl(request: Request):
    """
    stock-trader/crypto-trader가 매매 신호 발생시 Jarvis에게 전달
    Jarvis가 분석 후 자동 실행 + 텔레그램 보고

    STARK v2: 판단(stark/decision_engine)과 실행(stark/execution_guard)을 물리적으로 분리
    (router/handlers·bot과 달리 이 엔드포인트는 코인 경로가 아직 남아있어 전체를 이관하지
    않고, 사전 안전장치·컨텍스트 수집·AI 판단·주식 실행 4단계만 stark/ 모듈에 위임한다).
    """
    try:
        body = await request.json()
        bot       = body.get("bot", "stock_trader")
        action    = body.get("action", "buy")   # buy / sell
        symbol    = body.get("symbol", "")
        name      = body.get("name", symbol)
        price     = body.get("price", 0)
        qty       = body.get("qty", 0)
        strategy  = body.get("strategy", "")
        reason    = body.get("reason", "")
        # 리스크 기반 사이징(PM 승인, 2026-09-30): stock_trader가 실어 보낸 기본×변동성
        # 금액과 예수금 — 확신도 배율 적용(_apply_stock_confidence_sizing)에 쓰인다.
        base_amount = body.get("base_amount")
        cash        = body.get("cash")

        if not symbol:
            return {"success": False, "error": "종목코드 없음"}

        # 이름이 코드 그대로 들어온 경우 서버 캐시로 보정
        if not name or name == symbol:
            name = await _code_to_name(symbol)

        # 실행 레이어 사전 안전장치 — AI를 부르기 전에 먼저 차단 (불필요한 LLM 호출 방지)
        guard = await execution_guard.precheck(symbol, action, bot, pool=db_pool, redis=redis_client)
        if guard is not None:
            if "error" in guard:
                return {"success": False, "error": guard["error"]}
            if guard["blocked"] == "sell_fail_suppress":
                return {"success": True, "executed": False, "suppressed": True}
            if guard["blocked"] == "daily_stop_loss_limit":
                # 서킷브레이커 차단을 stark_decisions에 SKIP + reason으로 남긴다. 기록 실패는 무시 —
                # 차단 자체나 매매 흐름을 막지 않는다([AT] fix/balance-fields).
                try:
                    from stark.decision_logger import log_decision
                    await log_decision(
                        db_pool, symbol, "SKIP", name=name,
                        reason="daily_stop_loss_limit: 당일 손절 2회 이상 — 신규 매수 차단(서킷브레이커)",
                        rationale="실행 레이어 사전 안전장치(precheck): 서킷브레이커",
                        strategy=strategy, source="execution_guard", executed=False,
                        order_success=None, price=float(price or 0), quantity=float(qty or 0))
                except Exception as _le:
                    logger.warning(f"서킷브레이커 차단 기록 실패(무시) [{symbol}]: {_le}")
            return {"success": True, "executed": False, "blocked": guard["blocked"]}

        action_kr = "매수" if action == "buy" else "매도"
        token = config.STARK_BOT_TOKEN or config.JARVIS_ANALYST_TOKEN or config.TELEGRAM_TOKEN
        chat_id = config.TELEGRAM_CHAT_ID or config.JARVIS_ANALYST_CHAT_ID

        signal = {"bot": bot, "action": action, "symbol": symbol, "name": name,
                  "price": price, "qty": qty, "strategy": strategy, "reason": reason,
                  "base_amount": base_amount, "cash": cash}

        is_stock_buy = (action in ("buy", "BUY") and bot == "stock_trader")

        async def _process_and_execute() -> Dict[str, Any]:
            nonlocal qty
            # 1. 판단용 컨텍스트 수집 (stark/context_collector.py)
            ctx_data = await context_collector.collect(
                signal, pool=db_pool, redis=redis_client,
                get_portfolio_context=get_portfolio_context,
                get_active_directives=_get_active_directives,
                get_jarvis_lessons=_get_jarvis_lessons,
                get_jarvis_knowledge=_get_jarvis_knowledge,
                get_position_management_principles=_get_position_management_principles,
                analyze_chart=_analyze_chart,
            )
            analysis_prompt = context_collector.build_analysis_prompt(signal, ctx_data)

            # 2. 순수 AI 판단 (stark/decision_engine.py) — 실행은 하지 않고 stark_decisions에 기록만
            # BUY 결정 섀도 기록(KST 시각대, 지수 등락, 당일 실현 pnl) — 관찰 전용, 실패해도 무시
            # ([AT] feat/protective-rules). execute()의 차단 기록에도 같은 값이 쓰인다.
            _shadow = None
            if action in ("buy", "BUY"):
                try:
                    _shadow = await protective_rules.build_shadow_features(db_pool, get_market_index)
                except Exception as _se:
                    logger.warning(f"섀도 기록 생성 실패(무시): {_se}")
                signal["shadow_features"] = _shadow
            # [AT] feat/decision-feature-snapshot: AI 결정 행에 판단 근거 스냅샷을 함께 저장(관찰 전용, 기존 키 유지).
            # 보호규칙·사이징·체결 결과는 아래에서 같은 행에 finalize()로 병합한다.
            signal["qty_requested"] = signal.get("qty")
            _snap = decision_snapshot.build_snapshot(signal, _shadow)
            if _snap:
                signal["shadow_features"] = _snap
            decision = await decision_engine.decide(signal, analysis_prompt, ask_llm_fn=_ask_openwebui,
                                                    pool=db_pool, features=_snap or _shadow)
            jarvis_reply = decision["reply"]
            is_small = decision["is_small"]
            should_execute = decision["should_execute"]

            # 확신도 배율 적용 (PM 승인, 2026-09-30). 주식 매수는 리스크 기반 사이징
            # (기본×변동성×확신도, _apply_stock_confidence_sizing)을 쓰고, 코인 매수는
            # 기존 EXECUTE_SMALL 절반 수량 로직을 그대로 둔다(코인 경로는 STARK_PLAN상
            # 폐기 예정이라 stark/execution_guard.py로 옮기지 않는다 — 이중 적용 방지를 위해
            # 주식 경로는 이 절반 로직을 타지 않는다).
            if action in ("buy", "BUY"):
                if bot == "stock_trader":
                    qty = _apply_stock_confidence_sizing(signal, is_small)
                elif is_small:
                    try:
                        qty = max(1, int(float(qty) // 2))
                    except Exception:
                        pass
                signal["qty"] = qty

            # 전략 배율 적용 사실 기록([AT] feat/strategy-size-multiplier): stark_decisions(SIZE_REDUCED)에
            # reason='strategy_mult=0.5 ...'로 남겨 헬스리포트 c)가 센다. 기록 실패는 매매에 영향 없다.
            if is_stock_buy and should_execute and signal.get("strategy_mult") and qty > 0:
                try:
                    from stark.decision_logger import log_decision
                    _before = signal.get("qty_before_strategy_mult")
                    await log_decision(
                        db_pool, symbol, "SIZE_REDUCED", name=name,
                        confidence=decision.get("confidence", 0.0),
                        reason=(f"strategy_mult={signal['strategy_mult']:g}: 전략 {strategy} 매수금액 배율 적용 "
                                f"수량 {_before}주 -> {qty}주"),
                        rationale="전략별 사이징 배율(STRATEGY_SIZE_MULT) 적용 — 차단 아님",
                        strategy=strategy, source="rule", executed=False, order_success=None,
                        price=float(price), quantity=float(qty))
                except Exception as _me:
                    logger.warning(f"strategy_mult 기록 실패(무시) [{symbol}]: {_me}")

            # 2단계 사이징 가드 ([AT] fix/sizing-below-one-share, PM 승인): 확신도 배율·
            # 예수금 캡 적용 후 금액이 1주 가격 미만이면 1주를 강제 매수하지 않고 SKIP한다
            # (RISK_PER_TRADE_PCT 기준 손실 상한이 고가 종목에서 깨지는 것을 방지).
            # 1단계(stock_trader/main.py의 planned_amount < cur_price 가드)와 동일한 목적의
            # 2단계 안전장치이며 AI 자동매수(이 경로)에만 적용된다 — 수동 채팅매수·제안승인
            # 매수는 이 함수(_apply_stock_confidence_sizing)를 거치지 않아 영향받지 않는다.
            if is_stock_buy and should_execute and qty <= 0:
                reason_text = signal.pop("sizing_skip_reason", "1주 가격 미만")
                logger.info(f"⏭️ {reason_text} — 매수 SKIP: {symbol} ({name})")

                from stark.decision_logger import log_decision
                await log_decision(
                    db_pool, symbol, "SKIP",
                    name=name,
                    confidence=decision.get("confidence", 0.0),
                    reason=reason_text,
                    rationale=(
                        "실행 레이어 안전장치: 2단계 사이징(size_below_one_share) — 확신도 배율·"
                        "예수금 캡 적용 후 금액이 1주 가격 미만이라 매수 차단"
                    ),
                    strategy=strategy,
                    source="rule",
                    executed=False,
                    order_success=None,
                    price=float(price),
                    quantity=float(qty),
                )
                await _log_journal(bot, symbol, name, action, strategy, reason,
                                   "SKIP", reason_text, False, False, price, qty)
                await decision_snapshot.finalize(
                    db_pool, decision, signal,
                    {"success": True, "executed": False, "skipped": True,
                     "blocked": "size_below_one_share", "reason": reason_text}, qty)
                return {
                    "success": True,
                    "executed": False,
                    "skipped": True,
                    "blocked": "size_below_one_share",
                    "reason": reason_text,
                    "jarvis_reply": jarvis_reply,
                }

            if should_execute:
                # 3. 실제 매매 실행 (주식 vs 코인 분기)
                import aiohttp as http

                if bot == "crypto_trader":
                    # 코인 매매
                    from crypto_trader.upbit_trader import UpbitTrader
                    upbit = UpbitTrader()
                    upbit.session = http.ClientSession()
                    await upbit.start()
                    amount = body.get("amount", price * qty)

                    if action == "BUY" or action == "buy":
                        result = await upbit.buy_market(symbol, amount)
                    else:
                        result = await upbit.sell_market(symbol, qty)

                    await upbit.session.close()

                    if result.get("success"):
                        if db_pool:
                            async with db_pool.acquire() as conn:
                                await conn.execute("""
                                    INSERT INTO trade_history (bot,asset_type,symbol,side,price,quantity,amount,strategy)
                                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
                                """, bot, "crypto", symbol, action.upper(), float(price), float(qty), float(amount), strategy)

                        emoji = "📈" if action in ["buy", "BUY"] else "📉"
                        msg = (
                            f"{emoji} <b>{name} {action_kr} 완료</b>\n"
                            f"코인: {symbol}\n"
                            f"금액: {amount:,.0f}원\n"
                            f"전략: {strategy}\n"
                            f"한강뷰매니저: {jarvis_reply[:80]}"
                        )
                        await _send_telegram(msg, chat_id, token, dest="personal")
                        logger.info(f"✅ Jarvis 코인 {action_kr}: {symbol} {amount:,.0f}원")

                        # Jarvis 메모리에 매매 기록 저장
                        await _save_trade_memory(
                            symbol=symbol, action=action_kr,
                            price=float(price), amount=float(amount),
                            result="성공", reason=reason
                        )

                        # SSE 실시간 알림
                        await push_event("trade", {
                            "type": "trade",
                            "action": action.upper(),
                            "symbol": symbol,
                            "name": name,
                            "amount": float(amount),
                            "price": float(price),
                            "strategy": strategy,
                            "jarvis": jarvis_reply[:80],
                            "ts": datetime.now().isoformat(),
                        })

                        return {"success": True, "executed": True, "jarvis_reply": jarvis_reply}
                    else:
                        await _send_telegram(f"❌ {name} 코인 {action_kr} 실패\n{result.get('error')}", chat_id, token, dest="personal")
                        return {"success": False, "executed": False, "error": result.get("error")}

                else:
                    # 주식 매매 — 실행 레이어(stark/execution_guard.py)가 KIS 실주문과
                    # 매매기록/텔레그램 보고/캐시 무효화/매매일지까지 전담한다.
                    _exec_result = await execution_guard.execute(
                        signal, decision, pool=db_pool, redis=redis_client,
                        kis_order_fn=_kis_stock_order,
                        send_telegram_fn=lambda text: _send_telegram(text, chat_id, token, dest="personal"),
                        send_channel_fn=lambda text: _send_telegram(text, dest="channel"),
                        log_journal_fn=_log_journal,
                        save_trade_memory_fn=_save_trade_memory,
                        code_to_name_fn=_code_to_name,
                        get_positions_fn=get_stock_positions,
                        invalidate_cache_fn=invalidate_stock_positions_cache,
                        get_market_index_fn=get_market_index,
                        get_kis_token_fn=get_kis_token,  # [AT] fix/surge-block-data-reliability: 공유 토큰
                    )
                    await decision_snapshot.finalize(db_pool, decision, signal, _exec_result)
                    return _exec_result
            else:
                # 4. 건너뜀 — 텔레그램 알림 없이 로그·채점 기록만 (완전자동화 후 SKIP은 액션 불필요)
                logger.info(f"⏭️ Jarvis가 {action_kr} 신호 건너뜀: {symbol}")
                await _log_journal(bot, symbol, name, action, strategy, reason,
                                   "SKIP", jarvis_reply, False, False, price, qty)
                await decision_snapshot.finalize(db_pool, decision, signal, None)
                return {"success": True, "executed": False, "jarvis_reply": jarvis_reply}

        # (2) 매수 판단과 주문을 하나의 asyncio.Lock으로 직렬화
        if is_stock_buy:
            async with execution_guard.get_buy_lock():
                return await _process_and_execute()
        return await _process_and_execute()

    except Exception as e:
        logger.error(f"Jarvis 신호 처리 오류: {e}")
        return {"success": False, "error": str(e)}


@app.post("/api/jarvis/memory")
async def save_jarvis_memory(request: Request):
    """외부 서비스(stock-trader 등)에서 Jarvis 메모리 저장"""
    try:
        body = await request.json()
        content = body.get("content", "")
        mem_type = body.get("type", "general")  # ml_training / trade / strategy
        if not content:
            return {"success": False, "error": "content 없음"}

        session_id = os.getenv("JARVIS_ANALYST_CHAT_ID", "jarvis_main")
        await _save_chat_history(session_id, "system", f"[{mem_type}] {content}")
        logger.info(f"🧠 Jarvis 메모리 저장: [{mem_type}] {content[:60]}...")
        return {"success": True}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.post("/api/admin/fetch-historical")
async def fetch_historical_data(request: Request):
    """watchlist 전종목 과거 OHLCV 데이터 일괄 수집 (백그라운드)"""
    try:
        body = await request.json()
        start_date = body.get("start_date", "20260601")
        end_date   = body.get("end_date", datetime.now().strftime("%Y%m%d"))

        async with db_pool.acquire() as conn:
            rows = await conn.fetch("SELECT symbol, name FROM watchlist WHERE is_active=TRUE")
        symbols = [r["symbol"] for r in rows]
        if not symbols:
            return {"success": False, "error": "watchlist가 비어있어요. 먼저 스캐너를 실행하세요."}

        asyncio.create_task(_run_historical_fetch(symbols, start_date, end_date))
        return {
            "success": True,
            "message": f"{len(symbols)}종목 과거 데이터 적재 시작 (백그라운드)",
            "symbols": symbols,
            "period": f"{start_date} ~ {end_date}",
        }
    except Exception as e:
        return {"success": False, "error": str(e)}


async def _run_historical_fetch(symbols: list, start_date: str, end_date: str):
    """백그라운드로 pykrx 과거 데이터 수집 후 DB 저장"""
    import asyncio
    from pykrx import stock as pykrx_stock

    logger.info(f"🚀 과거 데이터 적재 시작: {start_date}~{end_date} / {len(symbols)}종목")
    await _send_telegram(f"📥 과거 데이터 적재 시작\n기간: {start_date[:4]}.{start_date[4:6]}.{start_date[6:]} ~ {end_date[:4]}.{end_date[4:6]}.{end_date[6:]}\n종목: {len(symbols)}개", dest="personal")

    total_saved = 0
    failed = []

    loop = asyncio.get_event_loop()

    for i, symbol in enumerate(symbols):
        try:
            def _fetch(sym, sd, ed):
                df = pykrx_stock.get_market_ohlcv(sd, ed, sym)
                return df

            df = await loop.run_in_executor(None, _fetch, symbol, start_date, end_date)

            if df is None or df.empty:
                logger.warning(f"[{symbol}] 데이터 없음")
                failed.append(symbol)
                continue

            candles = []
            for date, row in df.iterrows():
                if int(row.get("종가", 0)) <= 0:
                    continue
                candles.append({
                    "date":   date.strftime("%Y%m%d"),
                    "open":   int(row.get("시가", 0)),
                    "high":   int(row.get("고가", 0)),
                    "low":    int(row.get("저가", 0)),
                    "close":  int(row.get("종가", 0)),
                    "volume": int(row.get("거래량", 0)),
                    "change_rate": float(row.get("등락률", 0)),
                })

            if not candles:
                continue

            async with db_pool.acquire() as conn:
                for c in candles:
                    ts = datetime.strptime(c["date"], "%Y%m%d")
                    await conn.execute("""
                        INSERT INTO stock_daily_ohlcv
                            (symbol, ts, open, high, low, close, volume, change_rate)
                        VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
                        ON CONFLICT (symbol, ts) DO UPDATE
                        SET open=$3, high=$4, low=$5, close=$6, volume=$7, change_rate=$8
                    """, symbol, ts,
                        c["open"], c["high"], c["low"], c["close"],
                        c["volume"], c["change_rate"])
            total_saved += len(candles)
            logger.info(f"✅ [{symbol}] {len(candles)}개 저장 ({i+1}/{len(symbols)})")

        except Exception as e:
            logger.error(f"❌ [{symbol}] 적재 실패: {e}")
            failed.append(symbol)

        await asyncio.sleep(0.5)  # pykrx 레이트 리밋

    msg = f"✅ 과거 데이터 적재 완료\n총 {total_saved}개 캔들 저장\n성공: {len(symbols)-len(failed)}종목"
    if failed:
        msg += f"\n실패: {len(failed)}종목 ({', '.join(failed[:5])})"
    msg += "\n\n이제 자동매매 시작 가능! 🚀"
    await _send_telegram(msg, dest="personal")
    logger.info(f"🎉 과거 데이터 적재 완료: {total_saved}개 저장, 실패 {len(failed)}종목")


@app.post("/api/trade/execute")
async def execute_trade(request: Request):
    """Jarvis가 직접 매수/매도 명령"""
    try:
        body = await request.json()
        bot    = body.get("bot", "stock")
        action = body.get("action", "buy")
        symbol = body.get("symbol", "")
        amount = int(body.get("amount", 500000))

        if not symbol:
            return {"success": False, "error": "종목코드 없음"}

        if bot == "stock":
            from stock_trader.kis_trader import KISTrader
            trader = KISTrader()
            trader.session = __import__('aiohttp').ClientSession()
            await trader._get_token()
            price = await trader.get_current_price(symbol)
            if price <= 0:
                return {"success": False, "error": "시세 조회 실패 (장외 시간일 수 있음)"}
            qty = max(1, amount // price)
            if action == "buy":
                result = await trader.buy(symbol, price, qty)
            else:
                result = await trader.sell(symbol, price, qty)
            await trader.session.close()
            return {"success": result["success"], "data": result, "price": price, "qty": qty}

        elif bot == "crypto":
            return {"success": False, "error": "코인 거래는 Static IP 설정 후 가능합니다"}

        return {"success": False, "error": "알 수 없는 봇"}
    except Exception as e:
        return {"success": False, "error": str(e)}


@app.get("/api/mock/prices/stock")
async def mock_stock_prices():
    """모의 주식 실시간 시세"""
    prices = {}
    for sym, info in _STOCK_BASE.items():
        cur = _jitter(info["price"])
        prev = _jitter(info["price"], 0.01)
        prices[sym] = {
            "name":        info["name"],
            "price":       cur,
            "prev":        prev,
            "change":      cur - prev,
            "change_rate": _change_rate(prev, cur),
            "volume":      random.randint(500_000, 30_000_000),
        }
    return {"success": True, "data": prices}



@app.get("/api/mock/summary")
async def mock_summary():
    """모의 요약 데이터"""
    stock_pnl  = random.randint(-50000, 300000)
    crypto_pnl = random.randint(-80000, 500000)
    total_pnl  = stock_pnl + crypto_pnl
    today_trades = random.randint(0, 12)
    return {
        "success": True,
        "data": {
            "today_trades": today_trades,
            "today_pnl":    total_pnl,
            "total_pnl":    total_pnl + random.randint(500000, 3000000),
            "bot_pnl": {
                "stock_trader":  stock_pnl,
                "crypto_trader": crypto_pnl,
            },
            "source": "mock",
        }
    }


@app.get("/api/mock/positions/stock")
async def mock_stock_positions():
    """모의 주식 보유 포지션"""
    # 3~5개 랜덤 종목 보유
    symbols = random.sample(list(_STOCK_BASE.keys()), k=random.randint(2, 5))
    positions = []
    for sym in symbols:
        info = _STOCK_BASE[sym]
        avg  = round(info["price"] * random.uniform(0.88, 1.05))
        cur  = _jitter(info["price"])
        qty  = random.randint(5, 50)
        pnl  = (cur - avg) * qty
        positions.append({
            "symbol":    sym,
            "name":      info["name"],
            "qty":       qty,
            "avg_price": avg,
            "cur_price": cur,
            "pnl":       round(pnl),
            "pnl_rate":  round((cur - avg) / avg * 100, 2),
        })
    return {"success": True, "data": positions}


@app.get("/api/mock/trades")
async def mock_trades(limit: int = 10, bot: str = None):
    """모의 매매 이력"""
    all_trades = []
    now = datetime.now()
    stock_syms  = list(_STOCK_BASE.items())
    crypto_syms = list(_CRYPTO_BASE.items())
    for i in range(limit):
        is_stock = (bot == "stock_trader") or (bot is None and random.random() > 0.4)
        if is_stock:
            sym, info = random.choice(stock_syms)
            price = _jitter(info["price"])
            qty   = random.randint(1, 20)
            b     = "stock_trader"
            atype = "stock"
        else:
            pair, info = random.choice(crypto_syms)
            sym   = pair
            price = _jitter(info["price"])
            qty   = round(random.uniform(0.0001, 0.05) if "BTC" in pair else random.uniform(0.01, 2), 6)
            b     = "crypto_trader"
            atype = "crypto"
        side = random.choice(["BUY", "SELL"])
        pnl  = round(random.uniform(-50000, 150000)) if side == "SELL" else None
        ts   = now - timedelta(minutes=i * random.randint(5, 30))
        all_trades.append({
            "id":         i + 1,
            "bot":        b,
            "asset_type": atype,
            "symbol":     sym,
            "side":       side,
            "price":      price,
            "quantity":   qty,
            "amount":     round(price * qty),
            "strategy":   random.choice(["MA크로스", "MACD", "RSI반등", "볼린저밴드"]),
            "pnl":        pnl,
            "ts":         ts.isoformat(),
        })
    return {"success": True, "data": all_trades}


@app.get("/api/mock/status")
async def mock_status():
    """모의 봇 상태"""
    return {
        "success": True,
        "data": {
            "stock_trader":  {"status": "running", "last_tick": datetime.now().isoformat()},
            "data_collector":{"status": "running", "last_tick": datetime.now().isoformat()},
        }
    }
