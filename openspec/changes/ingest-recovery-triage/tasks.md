## 1. 분류

- [x] 1.1 재시작 복구(`ingest_queue._recover_stuck`)가 테넌트 조건 없이 대기 · 처리 중 업로드를 다시 집는지, 그것이 설계 의도인지 코드 머리말 · 설명서로 확인
- [x] 1.2 「벡터 쓰기 실패인데 indexed」가 지식 지도 규칙(쪽 저장 = indexed, 힌트 실패는 hints 사유)과 맞는지 확인
- [x] 1.3 리허설 때 바뀐 68행을 DB 로 대조(indexed 52행 모두 쪽 본문 있음 · failed 7행 No content extracted · processing 9행은 그 memento 가 처리 중 멈춘 것)

## 2. 의도 고정

- [x] 2.1 스펙 델타 `memento_ingest-recovery`(재시작 복구 · 주기 복구 임대 · indexed 판정)
- [x] 2.2 시험 `tests/test_ingest_recovery.py` 다섯 개(스펙 시나리오와 하나씩) — 지금 코드 그대로 통과
- [x] 2.2b `.env.example` 에 `MEMENTO_INGEST_ENABLED` 안내 한 줄
- [x] 2.3 설명서 `docs/specs/configuration.md` 의 `MEMENTO_INGEST_ENABLED` 안내 보강
- [x] 2.4 design.md(결정 · 고르지 않은 안 · 여러 대일 때 · 그림)

## 3. 마무리

- [x] 3.1 근거 화면(`openspec/specs/memento_ingest-recovery/e2e/results/ingest-recovery-triage/01-triage-evidence.png`)
- [ ] 3.2 spec-check · 커밋 · push · 초안 PR · 검수 요청
