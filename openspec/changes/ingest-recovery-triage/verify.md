# 검증 — ingest-recovery-triage (2026-12-13 06:58 · 단계 A+B)

## 요약
proposal, 스펙 델타, design, tasks, record와 지난 verify.md를 읽었습니다. 코드는 `app/services/ingest_queue.py` · `app/api/knowledge_admin.py` · `tests/test_ingest_recovery.py`, 문서는 `docs/specs/configuration.md` · `docs/specs/knowledge-map.md` · `.env.example` · `AGENTS.md`와 맞춰 봤습니다.
- 「결함 아님」 분류는 코드 · 지식 지도 계약과 맞습니다.
- 지난 검증에서 나온 고칠 것(proposal 「위임 판단」 문구)과 주의 네 가지는 모두 반영됐습니다. 시험은 5개로 늘었고, `updated_at` 없는 행 처리 · `.env.example` · 원본 계약도 이제 적혀 있습니다.
- 남은 것은 사람이 정할 것 하나입니다. 기동 복구가 `processing` 행을 임대 시간을 보지 않고 모두 다시 집기 때문에, 배포 때 새 인스턴스와 옛 인스턴스가 겹치면 같은 일을 두 번 할 수 있습니다. 이를 어떻게 다룰지가 아직 정해지지 않았습니다.

## A. 요구사항
| # | 항목 | 근거(파일 · 요구) | 판정 | 조치 제안 |
|---|---|---|---|---|
| A1-1 | proposal ↔ 스펙 델타 | proposal.md 「위임 판단」이 이제 「스펙 델타 · 시험 · 설명서로 고정」이라고 적어서 design · record · tasks 2.1과 같은 말을 합니다(지난 A1-1 해소) | ✅ | — |
| A1-2 | 요구끼리의 논리 | 「재시작 복구는 모든 테넌트…」(기동 때 processing 전부)와 「주기 복구는 임대 시간 안…」(30분 넘은 것만)은 경우가 나뉩니다. `ingest_queue.py:325-330`과도 같습니다 | ✅ | — |
| A2-1 | 시나리오 · 빈 흐름 · 끈 경우 | 요구 3개에 시나리오 5개가 있고, 끈 경우 · 쪽 0개 · `updated_at`을 못 읽는 경우(스펙 20행, 코드 329행 `ts is None`)를 다룹니다. 시험 5개가 시나리오와 하나씩 맞습니다(`tests/test_ingest_recovery.py`) | ✅ | — |
| A2-2 | 이미지 파일 경로 | `knowledge_admin.py:151` — 이미지는 쪽 저장 없이 `documents`만 있어도 `indexed`가 됩니다. 요구 「쪽 본문이 저장되면 indexed…」는 이 경우를 적지 않았습니다 | ⚠️ | 요구에 「이미지는 OCR 결과가 있으면 indexed」 한 줄을 더하거나 범위 밖으로 적음 |
| A3-1 | 여러 테넌트 · 데이터 섞임 | 행마다 자기 `tenant_id`로 처리합니다. dedup 키는 `tenant::ref`입니다(`ingest_queue.py:150`). design 「여러 사용자 · 여러 대일 때」 | ✅ | — |
| A3-2 | 여러 대 · 배포 겹침(소유는 임대로) | 스펙 「재시작 복구…」는 「한 DB에 memento 하나」를 전제로 하는데, 이를 막는 장치는 없습니다. proposal 「확인할 것」 · design 「고르지 않은 안」 · record 「확인할 것」에 까닭과 함께 범위 밖으로 적혀 있습니다 | ⚠️ | 아래 「사람에게 물을 것」 1 |
| A3-3 | 운영 설정 문서 | `docs/specs/configuration.md:79`, `.env.example:42`에 기본값과 안내가 있습니다(지난 A3-3 해소). 새 환경 변수는 없습니다 | ✅ | — |
| A3-4 | 공개 저장소 정보 | record.md · evidence.html에 테넌트 · 사람 이름 · 이메일 · 실제 키가 없습니다(키는 `…`, 시험 값은 `aaa.bbb.ccc`) | ✅ | — |
| A4-1 | 기존 스펙과의 관계 | `openspec/specs/*/spec.md`가 없습니다(`memento_ingest-recovery/e2e/results/`만 있음). 새 capability(ADDED)라서 MODIFIED에서 빠뜨릴 것이 없습니다. 지시문의 「기존 스펙 1개」는 찾지 못했습니다 | ⚠️ | 확인 못 함 — 기존 스펙이 다른 경로에 있는지 확인 |
| A4-2 | `docs/specs` 계약과 겹침 | 요구 「쪽 본문이 저장되면 indexed…」가 `docs/specs/knowledge-map.md` 「인제스트」 4 · 6항을 원본으로 밝힙니다(스펙 29행). 내용도 「상태」 절(최종 실패는 큐가 정함)과 맞습니다 | ✅ | — |
| A5 | 열린 다른 change | `openspec/changes/`에는 이 change만 있습니다 | ✅ | — |

## B. 설계
| # | 항목 | 근거(파일 · 모듈) | 판정 | 조치 제안 |
|---|---|---|---|---|
| B1 | 재사용 | 새 모듈 · 함수 · 테이블이 없습니다. 시험은 기존 `_recover_stuck` · `start_ingest_workers` · `_index_uploaded_file` · `_index_search_hints`를 그대로 부릅니다 | ✅ | — |
| B2-1 | 기존 계약과 충돌 | 상태 전이(pending → processing → indexed \| failed, 최종 실패는 큐가 정함)가 `knowledge-map.md` 「상태」 · `knowledge_admin.py:168-171`과 같습니다 | ✅ | — |
| B2-2 | 같은 상태를 두 곳에서 다룸 | 동작은 바뀌지 않습니다. 계약은 knowledge-map.md가 원본이고 스펙은 그것을 시험 가능한 꼴로 옮겼다고 밝힙니다 | ✅ | — |
| B3-1 | design 형식 | classDiagram · sequenceDiagram · 「배포 변화 없음」 · 「여러 사용자 · 여러 대일 때」가 모두 있습니다. `openspec/config.yaml`에는 rules가 없습니다 | ✅ | — |
| B3-2 | 뜻을 낱말로 읽는 코드 | 이 change가 바꾼 것(시험 · 문서)에는 없습니다. 다만 「쪽 본문을 하나도 얻지 못함」 → 영구 실패라는 결과는 기존 `_is_transient`(`ingest_queue.py:70-78`, 오류 문구 키워드 판정)에 기댑니다 | ⚠️ | 범위 밖입니다. 오류를 구조(예외 형식 · 상태 코드)로 가르는 일은 따로 change로 남김 |
| B3-3 | 소유는 임대로 | 기동 복구가 임대 없이 processing 행을 가져가는데, 스펙이 이를 SHALL로 굳힙니다. design에 범위 밖이라는 까닭이 적혀 있습니다 | ⚠️ | 물을 것 1의 결론을 스펙 · design에 반영 |
| B4 | 설계와 요구의 일치 | D1 ↔ 요구 1, sequence의 20초 · 30분 루프 ↔ 요구 2, D2 ↔ 요구 3, Note(끔) ↔ 시나리오 「인제스트를 끈 memento」가 서로 맞습니다. D3의 「다섯 시험」 = 시나리오 5개 = record 시험 목록 5개입니다 | ✅ | — |

## 고칠 것
없음

## 사람에게 물을 것
1. **배포 때 인스턴스가 겹치면 기동 복구를 어떻게 다룰지.** 지금 기동 복구는 `processing` 행을 임대 시간을 보지 않고 모두 다시 집습니다.
   - record.md는 지금 배포 방식이 새 인스턴스를 먼저 띄우는 겹치는 교체라고 적었습니다. 실제 전략은 `process-gpt-k8s` 저장소에 있어서 이 저장소에서는 확인하지 못했습니다.
   - 그렇다면 배포할 때마다 진행 중인 일이 두 번 처리될 수 있습니다. 멱등 정리 덕분에 결과 데이터는 틀리지 않고, 비용과 시간만 듭니다.
   - record.md에 이 질문이 열린 채로 남아 있습니다.

   고를 수 있는 안:
   - (가) 그대로 두고 두 번 처리하는 비용을 받아들임
   - (나) memento 배포를 `Recreate`로 바꿈. 배포 중 잠깐 멈춤
   - (다) `processing` 행에 소유자 · 하트비트 임대를 넣음. 「소유는 임대로」 원칙에 맞지만 스키마 변경과 별도 change가 필요함

판정: 고칠 것 0 · 물을 것 1

<!-- spec-check · 2026-12-13 06:58 · 단계 all · 모델 opus · 65초 · docs=9a708f3b374b5d2f · 이 파일은 spec-check.py 가 씀 — 손으로 판정을 바꾸지 않는다 -->
