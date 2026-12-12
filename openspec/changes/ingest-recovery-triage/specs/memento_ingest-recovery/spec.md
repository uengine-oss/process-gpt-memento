## ADDED Requirements

### Requirement: 재시작 복구는 모든 테넌트의 멈춘 업로드를 이어 처리한다

memento 는 테넌트 여럿을 한 서비스가 맡는다. 인제스트가 켜진(`MEMENTO_INGEST_ENABLED` 가 `true`) memento 는 기동할 때 그 DB 의 업로드 지식 파일 가운데 `index_status` 가 `pending` 또는 `processing` 인 행을 테넌트를 가리지 않고 다시 큐에 넣어야 한다(SHALL). 재시작 전에 멈춘 일이 어느 테넌트 것이든 이어서 끝나게 하기 위해서다. 이 복구는 한 DB 의 인제스트를 memento 하나가 맡는다는 전제에서 동작한다 — 같은 DB 를 다른 memento 가 맡고 있으면 인제스트를 꺼서(`MEMENTO_INGEST_ENABLED=false`) 띄운다.

#### Scenario: 여러 테넌트에 멈춘 업로드가 있을 때 기동

- **WHEN** 테넌트 A 에 `pending` 업로드, 테넌트 B · C 에 `processing` 업로드가 남은 DB 에 인제스트가 켜진 memento 가 기동한다
- **THEN** 세 행이 모두 인덱싱 큐에 다시 들어간다
- **AND** 복구 조회에는 테넌트 조건이 없다

#### Scenario: 인제스트를 끈 memento

- **WHEN** `MEMENTO_INGEST_ENABLED=false` 로 memento 가 기동한다
- **THEN** 워커 · 재시작 복구 · 주기 복구가 시작되지 않아 어느 테넌트의 행도 다시 집지 않는다

### Requirement: 주기 복구는 임대 시간 안에 처리 중인 행을 건드리지 않는다

기동 뒤 주기 복구는 `pending` 행을 다시 큐에 넣되, `processing` 행은 마지막 갱신 뒤 임대 시간(30분)을 넘긴 것만 다시 집어야 한다(SHALL). 마지막 갱신 시각을 읽을 수 없는 `processing` 행은 주기 복구가 건드리지 않고 다음 기동 복구에 맡긴다.

#### Scenario: 막 처리 중인 행과 오래 멈춘 행

- **WHEN** 주기 복구가 돌 때 30초 전에 갱신된 `processing` 행과 2시간 전에 갱신된 `processing` 행이 있다
- **THEN** 2시간 전 행만 다시 큐에 들어가고 30초 전 행은 그대로 둔다

### Requirement: 쪽 본문이 저장되면 indexed 이고 검색 힌트 실패는 사유로만 남는다

(근거: 지식 지도 계약 `docs/specs/knowledge-map.md` 「인제스트」 4 · 6항 — 이 요구는 그 규칙을 시험 가능한 꼴로 옮긴 것이고 원본은 지식 지도 계약이다.) 업로드 파일의 쪽 본문이 한 쪽이라도 저장되면 그 문서는 에이전트가 읽을 수 있으므로 `index_status` 를 `indexed` 로 두어야 한다(SHALL). 그 뒤의 검색 힌트(벡터 인덱스) 쓰기가 실패해도 상태를 되돌리지 않고 `index_error` 에 `hints: <사유>` 만 남겨야 한다(SHALL).

#### Scenario: 임베딩 서버가 막혀 벡터 쓰기가 실패

- **WHEN** 엑셀 파일의 쪽 본문은 저장되고 벡터 쓰기는 실패한다
- **THEN** 그 파일의 `index_status` 는 `indexed` 다
- **AND** `index_error` 는 `hints: vector index write failed` 다
- **AND** 처리 완료 기록(검색 힌트 처리됨)은 남기지 않는다

#### Scenario: 쪽 본문을 하나도 얻지 못함

- **WHEN** 파서가 파일에서 쪽 본문을 하나도 얻지 못한다
- **THEN** 그 파일은 `indexed` 가 되지 않고 실패 사유 `No content extracted` 가 큐로 넘어간다
