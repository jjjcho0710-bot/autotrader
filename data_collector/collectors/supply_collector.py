"""
외국인/기관 수급 데이터 수집기
pykrx를 이용해 매일 장 마감 후 수급 데이터 수집
"""
import logging
from datetime import datetime, timedelta

from common.database import db

logger = logging.getLogger(__name__)

# pykrx 1.0.47 get_market_trading_volume_by_date(일반 조회) 컬럼 중 수집에 쓰는 것
_REQUIRED_COLUMNS = ("외국인합계", "기관합계", "개인")
_ERR_DETAIL_LIMIT = 3     # 예외 메시지를 상세히 남기는 최대 건수(사이클당)
_ERR_MSG_MAX = 120        # 예외 메시지 최대 길이


def _short_err(e: Exception) -> str:
    """예외를 'Type: 짧은 메시지'로. 줄바꿈 제거 + 길이 제한."""
    msg = " ".join(str(e).split())[:_ERR_MSG_MAX]
    return f"{type(e).__name__}: {msg}" if msg else type(e).__name__


class SupplyCollector:
    """외국인/기관 수급 데이터 수집"""

    async def collect(self, symbols: list[str]):
        """전체 종목 수급 데이터 수집"""
        try:
            from pykrx import stock as pykrx
            today = datetime.now().strftime("%Y%m%d")
            # 주말 고려해서 5일 전부터
            from_date = (datetime.now() - timedelta(days=7)).strftime("%Y%m%d")

            logger.info(f"📊 수급 데이터 수집 시작 — {len(symbols)}종목")
            success = 0
            empty = 0       # pykrx가 빈 DataFrame/None을 돌려준 종목
            failed = 0      # 예외 또는 컬럼 누락으로 저장하지 못한 종목
            frgn_failed = 0  # 외국인 보유비율 조회 실패(0으로 대체 저장한 종목)

            for symbol in symbols:
                try:
                    # 외국인/기관 순매수 데이터
                    df = pykrx.get_market_trading_volume_by_date(
                        from_date, today, symbol
                    )
                    if df is None or len(df) == 0:
                        empty += 1
                        logger.warning(f"수급 수집 빈 응답 [{symbol}]: pykrx가 데이터를 돌려주지 않음")
                        continue

                    # pykrx 1.0.47 일반 조회 컬럼: 기관합계·기타법인·개인·외국인합계·전체.
                    # 컬럼이 없으면 .get(..., 0)이 조용히 0을 저장하므로 먼저 확인한다.
                    missing = [c for c in _REQUIRED_COLUMNS if c not in df.columns]
                    if missing:
                        failed += 1
                        logger.warning(f"수급 수집 컬럼 누락 [{symbol}]: {missing} (실제: {list(df.columns)[:8]})")
                        continue

                    latest = df.iloc[-1]
                    date = df.index[-1].date()

                    # 외국인 보유 비율 (pykrx 1.0.47 컬럼명: 지분율)
                    try:
                        frgn = pykrx.get_exhaustion_rates_of_foreign_investment(
                            today, today, symbol
                        )
                        frgn_ratio = float(frgn["지분율"].iloc[-1]) if frgn is not None and len(frgn) > 0 else 0
                    except Exception as fe:
                        frgn_ratio = 0
                        frgn_failed += 1
                        logger.debug(f"외국인 보유비율 조회 실패 [{symbol}]: {_short_err(fe)}")

                    async with db.pool.acquire() as conn:
                        await conn.execute("""
                            INSERT INTO stock_supply
                            (symbol, date, foreign_net, institution_net, individual_net, foreign_hold_ratio)
                            VALUES ($1, $2, $3, $4, $5, $6)
                            ON CONFLICT (symbol, date) DO UPDATE
                            SET foreign_net=$3, institution_net=$4,
                                individual_net=$5, foreign_hold_ratio=$6
                        """,
                            symbol,
                            date,
                            int(latest.get("외국인합계", 0)),
                            int(latest.get("기관합계", 0)),
                            int(latest.get("개인", 0)),
                            frgn_ratio,
                        )
                    success += 1

                except Exception as e:
                    failed += 1
                    # 처음 몇 건만 예외 type·짧은 메시지를 남긴다(나머지는 종목코드만). 접속정보 노출 방지를 위해 길이 제한.
                    if failed <= _ERR_DETAIL_LIMIT:
                        logger.warning(f"수급 수집 실패 [{symbol}]: {_short_err(e)}")
                    else:
                        logger.warning(f"수급 수집 실패 [{symbol}]: {type(e).__name__}")
                    continue

            summary = (
                f"수급 데이터 수집 완료 — 성공 {success} / 빈응답 {empty} / 실패 {failed} "
                f"/ 전체 {len(symbols)}종목 (보유비율 조회 실패 {frgn_failed}건)"
            )
            if success == len(symbols) and frgn_failed == 0:
                logger.info(f"✅ {summary}")
            else:
                logger.warning(f"⚠️ {summary}")

        except Exception as e:
            logger.error(f"수급 수집 오류: {e}")

    async def get_supply_score(self, symbol: str) -> dict:
        """
        종목 수급 점수 계산
        Returns: {
            score: -3 ~ 3 (양수: 매수 우호, 음수: 매도 우호)
            foreign_net: 외국인 순매수
            institution_net: 기관 순매수
            signal: 'BUY' / 'SELL' / 'NEUTRAL'
        }
        """
        try:
            async with db.pool.acquire() as conn:
                rows = await conn.fetch("""
                    SELECT foreign_net, institution_net, individual_net, foreign_hold_ratio, date
                    FROM stock_supply
                    WHERE symbol=$1
                    ORDER BY date DESC LIMIT 5
                """, symbol)

            if not rows:
                return {"score": 0, "signal": "NEUTRAL", "reason": "수급 데이터 없음"}

            latest = rows[0]
            foreign_net = latest["foreign_net"]
            institution_net = latest["institution_net"]

            score = 0
            reasons = []

            # 외국인 순매수
            if foreign_net > 0:
                score += 2
                reasons.append(f"외국인 순매수 {foreign_net:+,}")
            elif foreign_net < 0:
                score -= 2
                reasons.append(f"외국인 순매도 {foreign_net:+,}")

            # 기관 순매수
            if institution_net > 0:
                score += 1
                reasons.append(f"기관 순매수 {institution_net:+,}")
            elif institution_net < 0:
                score -= 1
                reasons.append(f"기관 순매도 {institution_net:+,}")

            # 3일 연속 외국인 순매수
            if len(rows) >= 3:
                if all(r["foreign_net"] > 0 for r in rows[:3]):
                    score += 1
                    reasons.append("3일 연속 외국인 순매수")
                elif all(r["foreign_net"] < 0 for r in rows[:3]):
                    score -= 1
                    reasons.append("3일 연속 외국인 순매도")

            signal = "BUY" if score >= 2 else "SELL" if score <= -2 else "NEUTRAL"

            return {
                "score": score,
                "signal": signal,
                "foreign_net": foreign_net,
                "institution_net": institution_net,
                "reason": ", ".join(reasons) if reasons else "수급 중립",
            }

        except Exception as e:
            return {"score": 0, "signal": "NEUTRAL", "reason": f"수급 조회 실패: {e}"}
