# 설계 — memento 재시작 복구 분류(결함 아님)

- 상태: 결정됨(결함 아님 · 동작 변경 없음)
- 바뀐 것: 설명서 한 줄(`docs/specs/configuration.md`), 의도를 고정하는 시험(`tests/test_ingest_recovery.py`), 스펙 델타(`memento_ingest-recovery`)
- 배포 변화 없음

## Context

튜토리얼 리허설 중 로컬에서 띄운 memento 가 기동하자마자 같은 DB 를 쓰는 다른 테넌트의 업로드 지식 파일 68행을 다시 집어 처리했다. 결과는 `indexed` 52행(그 가운데 51행은 `index_error = hints: vector index write failed`), `failed` 7행(`No content extracted`), `processing` 9행(그 memento 가 처리 도중 멈춤)이었다. 두 가지가 결함처럼 보였다.

1. 개발용 인스턴스가 다른 테넌트 행을 바꿨다.
2. 벡터 쓰기가 실패했는데 `indexed` 로 찍혔다.

## Goals / Non-Goals

- Goals: 두 동작이 의도인지 가리고, 의도라면 근거를 설명서 · 스펙 · 시험으로 남겨 같은 오해를 막는다.
- Non-Goals: 여러 memento 인스턴스가 같은 DB 를 나눠 맡는 소유권 설계, 임베딩 · 벡터 저장소 설정.

## Decisions

### D1. 기동 때 모든 테넌트의 멈춘 업로드를 다시 집는 것은 의도한 동작이다

memento 는 테넌트별 서비스가 아니라 테넌트 여럿을 한 서비스가 맡는다(모든 API 가 `tenant_id` 를 받는다). 인제스트 큐는 프로세스 안 워커풀이고, 일의 상태는 DB(`knowledge_files.index_status`)에만 있다. 프로세스가 다시 뜨면 그 전에 큐에 있던 일은 메모리와 함께 사라지므로, DB 에 `pending` · `processing` 으로 남은 행을 테넌트와 상관없이 다시 집어야 일이 끝난다(`app/services/ingest_queue.py` 머리말 「재시작 복구 + 주기 sweeper」).

리허설의 일은 이 동작이 **같은 DB 를 다른 memento 가 맡지 않을 때**를 전제로 한다는 것을 보여 준다. 공용 개발 DB 에 개발용 인스턴스를 하나 더 붙이면, 그 인스턴스가 「서비스 자체」로서 남의 일까지 이어 받는다. 그래서 `MEMENTO_INGEST_ENABLED` 설명에 「그 DB 의 모든 테넌트를 다시 집음 · 다른 memento 가 맡고 있으면 false」를 적었다.

### D2. 쪽 본문이 저장되면 indexed — 검색 힌트 실패는 사유로만 남긴다

`docs/specs/knowledge-map.md` 「인제스트」 4 · 6항이 이미 정한 규칙이다: 쪽이 한 쪽이라도 저장되면 `indexed`, 벡터 인덱스는 보조 단계라 실패하면 `index_error` 에 `hints: …` 만 남는다. 에이전트는 쪽 본문(`read_document_page` · `grep_in_document`)으로 문서를 읽으므로, 벡터가 없어도 문서는 쓸 수 있다. 이번 리허설에서도 임베딩 키가 없는 환경에서 에이전트가 엑셀 쪽 본문을 읽어 검증을 마쳤다. `indexed` 52행은 모두 쪽 본문이 있었다(DB 로 확인).

### D3. 코드는 바꾸지 않고 의도를 시험으로 고정한다

`tests/test_ingest_recovery.py` 다섯 시험(스펙 시나리오 다섯과 하나씩 맞물림): 재시작 복구가 테넌트 조건 없이 세 테넌트의 행을 모두 다시 넣는다 · 인제스트를 끄면 워커 · 복구를 띄우지 않는다 · 주기 복구는 임대 시간 안의 처리 중 행을 두고 오래된 것만 넣는다 · 쪽이 저장되면 힌트 실패와 상관없이 `indexed` 이고 `hints: vector index write failed` 만 남으며 처리 완료 기록은 남기지 않는다 · 쪽 본문을 하나도 얻지 못하면 `indexed` 가 되지 않고 `No content extracted` 를 돌려준다. 지금 코드 그대로 통과한다 — 동작이 바뀌면 깨진다.

## 고르지 않은 안

| 안 | 왜 고르지 않았나 |
|---|---|
| 기동 복구를 자기 테넌트로만 좁히기 | memento 에는 「자기 테넌트」가 없다(한 서비스가 모든 테넌트를 맡음). 좁히면 재시작 전에 멈춘 다른 테넌트 일이 영영 끝나지 않는다. |
| 힌트 실패면 `failed` 로 찍기 | 쪽 본문으로 읽을 수 있는 문서를 「읽을 수 없음」으로 숨기게 된다. 지식 지도 규칙(쪽 저장 = 읽을 수 있음)과 어긋난다. |
| 기동 복구에도 임대 시간 검사 | 한 대로 도는 지금 배포에서는 재시작 직후의 `processing` 행이 모두 죽은 일인데, 임대 검사를 넣으면 최대 30분 동안 복구가 늦어진다. 여러 대로 늘릴 때 소유자 표시와 함께 다시 본다(확인할 것). |

## 여러 사용자 · 여러 대일 때

- 여러 테넌트: 한 프로세스가 모든 테넌트 행을 복구한다(D1). 테넌트 사이 데이터는 섞이지 않는다 — 각 행은 자기 `tenant_id` 로 처리된다.
- 여러 대: 지금 복구는 「DB 하나에 인제스트 소유자 하나」를 전제로 한다. 두 대가 같은 DB 를 맡으면 새로 뜬 쪽이 다른 쪽이 처리 중인 행을 다시 집을 수 있다(멱등 정리 덕에 중복 청크는 남지 않지만 같은 일을 두 번 한다). 여러 대로 늘리려면 `processing` 행에 소유자 · 하트비트를 두는 임대가 필요하다.

## 그림

```mermaid
classDiagram
    class ingest_queue {
      <<module>>
      start_ingest_workers()
      _recover_stuck(initial)
      _sweeper_loop()
      enqueue_index_job(tenant, ref)
    }
    class knowledge_admin {
      <<module>>
      _index_uploaded_file()
      _index_search_hints()
    }
    class knowledge_files {
      <<table>>
      tenant_id
      source_ref
      index_status
      index_error
      updated_at
    }
    class document_pages {
      <<table>>
      tenant_id
      file_id
      page_number
      content
    }
    ingest_queue --> knowledge_files : pending · processing 행 조회(테넌트 조건 없음)
    ingest_queue --> knowledge_admin : 워커가 한 파일씩 인덱싱
    knowledge_admin --> document_pages : 쪽 본문 저장
    knowledge_admin --> knowledge_files : indexed · hints 사유 기록
```

```mermaid
sequenceDiagram
    participant M as memento(기동)
    participant Q as 인제스트 큐
    participant DB as knowledge_files
    participant W as 워커
    participant V as 벡터 인덱스
    M->>Q: start_ingest_workers (MEMENTO_INGEST_ENABLED=true)
    Q->>DB: pending · processing 업로드 행 조회(모든 테넌트)
    DB-->>Q: 테넌트 A·B·C 행
    Q->>W: 행마다 인덱싱 작업
    W->>DB: 쪽 본문 저장 성공 → indexed
    W->>V: 검색 힌트 쓰기
    alt 벡터 쓰기 실패(임베딩 서버 없음)
        W->>DB: index_error = "hints: vector index write failed" (상태는 indexed 유지)
    else 성공
        W->>DB: 처리 완료 기록
    end
    loop 20초마다(주기 복구)
        Q->>DB: pending 은 다시 · processing 은 30분 넘은 것만
    end
    Note over M,Q: MEMENTO_INGEST_ENABLED=false 면 워커 · 복구 · 주기 복구를 모두 띄우지 않는다
```

배포 그림: 배포 변화 없음.
