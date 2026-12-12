# 기록 — ingest-recovery-triage

## 무엇을 했나 (2026-12-13)

- 판정: **결함 아님**. 동작을 바꾸지 않았다. 의도를 스펙 델타 · 시험으로 고정하고 설명서를 보강했다.
- 근거 요약
  - 재시작 복구는 테넌트 여럿을 맡는 한 서비스의 복구다. 재시작 전에 멈춘 업로드는 DB 의 `pending` · `processing` 행으로만 남으므로 테넌트를 가리지 않고 다시 집는다(`app/services/ingest_queue.py` 머리말 「재시작 복구 + 주기 sweeper」).
  - 「벡터 쓰기 실패 + indexed」는 `docs/specs/knowledge-map.md` 인제스트 4 · 6항(쪽 저장 = indexed, 힌트 실패는 `hints:` 사유) 그대로다.
- 일이 생긴 까닭: 튜토리얼 리허설 환경에서 공용 개발 DB 에 개발용 memento 를 하나 더 붙였다. 그 memento 는 기동하자마자 다른 사람들이 남긴 멈춘 업로드 68행을 이어 받았다.
  - 결과: indexed 52(51행은 임베딩 키가 없어 `hints: vector index write failed`) · failed 7(`No content extracted`) · processing 9(그 memento 가 처리 중 멈춤 — 다음 memento 기동 때 다시 집힘).
  - 그 뒤 그 인스턴스는 `MEMENTO_INGEST_ENABLED=false` 로 다시 띄웠다.

## PR

- 초안 PR: https://github.com/uengine-oss/process-gpt-memento/pull/3 (가지 `feat/ingest-recovery-triage`)

## 바뀐 파일

- `docs/specs/configuration.md` — `MEMENTO_INGEST_ENABLED` 설명에 「켜져 있으면 기동 때 그 DB 의 모든 테넌트 대기 · 처리 중 업로드를 다시 집음 · 다른 memento 가 맡는 DB 면 false」
- `tests/test_ingest_recovery.py` — 의도 고정 시험 5개
- `.env.example` — `MEMENTO_INGEST_ENABLED` 한 줄(같은 안내)
- `openspec/config.yaml` — 이 저장소의 첫 OpenSpec 설정(process-gpt-deepagents 와 같은 기본 설정)
- `openspec/changes/ingest-recovery-triage/` — proposal · 스펙 델타(`memento_ingest-recovery`) · design · tasks · 이 기록 · videos
- `openspec/specs/memento_ingest-recovery/e2e/results/ingest-recovery-triage/` — 근거 화면

## 시험

- `SUPABASE_URL=http://127.0.0.1:9 SUPABASE_KEY=aaa.bbb.ccc .venv/bin/python -m pytest -v tests/test_ingest_recovery.py` → 5 passed (스펙 시나리오 다섯과 하나씩)
  - `test_restart_recovery_takes_stuck_uploads_of_every_tenant`
  - `test_ingest_disabled_starts_no_workers_and_no_recovery`
  - `test_periodic_sweep_leaves_processing_rows_inside_the_lease`
  - `test_pages_saved_means_indexed_even_when_search_hints_fail`
  - `test_no_pages_means_not_indexed`
- 같은 환경 변수로 `pytest -q tests` 전체 → 53 passed
  - 환경 변수 없이 돌리면 기존 시험 3개가 수집 단계에서 Supabase 클라이언트 생성에 실패한다. 이 change 이전부터 그렇다.
- 근거 화면: `openspec/specs/memento_ingest-recovery/e2e/results/ingest-recovery-triage/01-triage-evidence.png`
  - 리허설 때 바뀐 행의 상태별 집계(테넌트 · 파일 이름 뺌), 시험 결과, 설명서 보강을 담았다.
  - 원본은 같은 폴더의 `evidence.html`.

## 확인할 것

- **물을 것(검증 verify.md)** — 배포 중 인스턴스가 겹칠 때 기동 복구: 지금 배포는 한 대지만 교체 방식이 새 인스턴스를 먼저 띄우는 겹치는 교체라, 배포 때마다 새 인스턴스가 옛 인스턴스의 처리 중 일을 다시 집을 수 있다. 고를 안 — (가) 그대로 두고 두 번 처리 비용을 받아들임 · (나) 배포를 겹치지 않는 교체(Recreate)로 바꿈 · (다) `processing` 행에 소유자 · 하트비트 임대를 넣음(스키마 변경). 이 change 는 동작을 바꾸지 않고 질문으로 남긴다.
- 여러 대: 재시작 복구는 `processing` 행을 임대 시간과 상관없이 모두 다시 집는다. memento 를 여러 대로 늘리거나, 배포 중 새 파드와 옛 파드가 겹치면 새로 뜬 쪽이 아직 처리 중인 일을 가져갈 수 있다. 멱등 정리 덕에 중복 청크는 남지 않지만 같은 일을 두 번 한다. 여러 대로 늘릴 때 `processing` 행에 소유자 · 하트비트 임대를 둔다.
- 리허설 환경에 남은 `processing` 9행은 다른 사람들 테넌트 것이라 손대지 않았다. 인제스트가 켜진 memento 가 다음에 기동하면 이어서 처리한다.

## 영상

- 계획 · 나레이션 초안: `videos.md`(제작은 조정자 — 유료 나레이션 · 업로드는 하지 않음)
- 검증 · 2026-12-13 06:53 · 단계 A+B · 고칠 것 1 · 물을 것 1 → 곧바로 구현하는 change — 계획 검토 없이: 고칠 것은 구현자가 고치고, 물을 것은 오케스트레이터가 사용자에게 (verify.md)
- 검증 · 2026-12-13 06:58 · 단계 A+B · 고칠 것 0 · 물을 것 1 → 곧바로 구현하는 change — 계획 검토 없이: 고칠 것은 구현자가 고치고, 물을 것은 오케스트레이터가 사용자에게 (verify.md)
