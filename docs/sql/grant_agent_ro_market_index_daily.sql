-- [AT] feat/market-index-daily — 읽기 전용 계정 agent_ro가 market_index_daily를 조회하도록 하는 GRANT.
-- 자동 적용 금지: 마이그레이션 러너(common/migrations.py)가 읽는 migrations/V*.sql이 아니라 docs/sql에 둔다.
-- 적용은 PM 승인 사항 — DB 소유자 권한 계정으로 수동 실행한다. 멱등(여러 번 실행해도 동일).
-- 확인(2026-12-25): agent_ro는 현재 이 테이블 SELECT 권한이 없다(has_table_privilege = false).
GRANT SELECT ON TABLE market_index_daily TO agent_ro;

-- 적용 확인:
--   SELECT has_table_privilege('agent_ro', 'market_index_daily', 'SELECT');   -- true
-- 롤백:
--   REVOKE SELECT ON TABLE market_index_daily FROM agent_ro;
