# [AT] fix/surge-block-data-reliability: 운영 기본값은 SURGE_FAIL_CLOSED=true(급등 판정용 일봉을 못 구하면 매수 차단)지만,
# 기존 execute() 테스트들은 일봉이 없는 가짜 풀로 돈다. 그 테스트들이 새 가드에 걸리지 않도록 테스트 프로세스 기본값만
# fail-open으로 둔다. fail-closed 동작은 tests/test_surge_block_data_reliability.py가 env/인자로 명시해 검증한다.
import os

os.environ.setdefault("SURGE_FAIL_CLOSED", "false")

# [AT] feat/exit-shadow-judgment: 보유 의견 shadow는 운영 기본값 true지만, _run_cycle을 도는 기존 테스트가 장중 시각에
# 실제 HTTP 호출 태스크를 띄우지 않도록 테스트 프로세스 기본값만 끈다. 전용 테스트는 patch.dict(os.environ)로 켠다.
os.environ.setdefault("EXIT_SHADOW_ENABLED", "false")
