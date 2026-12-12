# -*- coding: utf-8 -*-
"""인제스트 재시작 복구와 「indexed」 판정의 의도를 고정한다(change ingest-recovery-triage).

- memento 는 테넌트 여럿을 한 서비스가 맡는다. 기동 때(initial) 복구는 테넌트를 가리지 않고
  대기(pending) · 처리 중(processing) 업로드를 다시 집는다 — 재시작 전에 멈춘 일이 어느 테넌트 것이든
  이어서 끝나야 하기 때문이다.
- 주기 복구(sweeper)는 처리 중인 행 가운데 임대 시간(_LEASE_SEC)을 넘긴 것만 다시 집는다.
- 쪽 본문이 저장되면 그 문서는 읽을 수 있으므로 indexed 다. 검색 힌트(벡터) 쓰기가 실패해도
  상태는 두고 index_error 에 「hints: …」만 남긴다.
"""
import asyncio
import os
from datetime import datetime, timedelta, timezone

os.environ.setdefault("SUPABASE_URL", "http://127.0.0.1:9")
os.environ.setdefault("SUPABASE_KEY", "aaa.bbb.ccc")

import pytest  # noqa: E402

from app.api import knowledge_admin  # noqa: E402
from app.services import ingest_queue  # noqa: E402


class _Result:
    def __init__(self, data):
        self.data = data


class _Query:
    """supabase.table(...).select(...).eq(...).in_(...).limit(...).execute 흉내 — 조건은 기록만 한다."""

    def __init__(self, rows, calls):
        self._rows = rows
        self._calls = calls

    def __getattr__(self, name):
        def chain(*args, **kwargs):
            self._calls.append((name, args))
            return self
        return chain

    def execute(self):
        return _Result(list(self._rows))


class _FakeSupabase:
    def __init__(self, rows):
        self.rows = rows
        self.calls = []

    def table(self, name):
        self.calls.append(("table", (name,)))
        return _Query(self.rows, self.calls)


def _iso(dt):
    return dt.astimezone(timezone.utc).isoformat()


@pytest.fixture
def recorded(monkeypatch):
    now = datetime.now(timezone.utc)
    rows = [
        {"tenant_id": "tenant-a", "source_ref": "a/1.pdf", "file_name": "1.pdf", "folder_path": "",
         "index_status": "pending", "updated_at": _iso(now)},
        {"tenant_id": "tenant-b", "source_ref": "b/2.xlsx", "file_name": "2.xlsx", "folder_path": "docs",
         "index_status": "processing", "updated_at": _iso(now - timedelta(seconds=30))},
        {"tenant_id": "tenant-c", "source_ref": "c/3.md", "file_name": "3.md", "folder_path": "",
         "index_status": "processing", "updated_at": _iso(now - timedelta(hours=2))},
    ]
    fake = _FakeSupabase(rows)
    jobs = []
    monkeypatch.setattr(ingest_queue, "supabase", fake)
    monkeypatch.setattr(ingest_queue, "enqueue_index_job",
                        lambda tenant, ref, name="", folder="", **kw: jobs.append((tenant, ref)) or True)
    monkeypatch.setattr(ingest_queue, "_pending_refs", set())
    monkeypatch.setattr(ingest_queue, "_dirty_folders", set())
    return fake, jobs


def test_restart_recovery_takes_stuck_uploads_of_every_tenant(recorded):
    fake, jobs = recorded

    asyncio.run(ingest_queue._recover_stuck(initial=True))

    assert sorted(t for t, _ in jobs) == ["tenant-a", "tenant-b", "tenant-c"]
    # 테넌트 조건 없이 upload 행 가운데 pending · processing 만 본다
    assert ("eq", ("source_type", "upload")) in fake.calls
    assert not any(name == "eq" and args and args[0] == "tenant_id" for name, args in fake.calls)


def test_periodic_sweep_leaves_processing_rows_inside_the_lease(recorded):
    _, jobs = recorded

    asyncio.run(ingest_queue._recover_stuck(initial=False))

    # 막 처리 중인 tenant-b 는 그대로, 대기 행과 임대를 넘긴 처리 중 행만 다시 집는다
    assert sorted(t for t, _ in jobs) == ["tenant-a", "tenant-c"]


class _Doc:
    def __init__(self, text):
        self.page_content = text
        self.metadata = {}


class _Processor:
    async def load_document(self, file_io, file_name):
        return [_Doc("시트 1 본문")]

    async def process_documents(self, docs, meta):
        return [_Doc("청크")]


class _BrokenRag:
    async def process_and_store_documents(self, documents, tenant_id):
        return False  # 임베딩 서버가 막혀 벡터 쓰기 실패

    async def save_processed_files(self, *a, **kw):  # pragma: no cover - 실패 경로에선 부르지 않음
        raise AssertionError("벡터 쓰기가 실패했는데 처리 완료로 기록하면 안 된다")


def test_pages_saved_means_indexed_even_when_search_hints_fail(monkeypatch):
    marks, notes = [], []

    async def _noop(*a, **kw):
        return None

    async def _mark_status(**kw):
        marks.append(kw["status"])

    async def _pages(tenant_id, storage_path, docs):
        return len(docs)

    class _HintTable:
        def update(self, values):
            notes.append(values)
            return self

        def eq(self, *a):
            return self

        def execute(self):
            return _Result([])

    class _HintSupabase:
        def table(self, name):
            assert name == "knowledge_files"
            return _HintTable()

    import app.core.supabase_client as sc
    import app.services.document_pages as dp

    monkeypatch.setattr(knowledge_admin, "clear_index_artifacts", _noop)
    monkeypatch.setattr(knowledge_admin, "get_document_processor", lambda: _Processor())
    monkeypatch.setattr(knowledge_admin, "mark_status", _mark_status)
    monkeypatch.setattr(knowledge_admin, "get_rag_chain", lambda: _BrokenRag())
    monkeypatch.setattr(dp, "post_load_hook", _pages)
    monkeypatch.setattr(sc, "supabase", _HintSupabase())

    error = asyncio.run(knowledge_admin._index_uploaded_file(
        tenant_id="tenant-a", storage_path="a/1.xlsx", file_content=b"x", file_name="1.xlsx"))

    assert error is None
    assert marks == ["indexed"]
    assert notes == [{"index_error": "hints: vector index write failed"}]


def test_ingest_disabled_starts_no_workers_and_no_recovery(monkeypatch):
    called = []

    async def _recover(initial=False):
        called.append(("recover", initial))
        return 0

    monkeypatch.setattr(ingest_queue, "_INGEST_ENABLED", False)
    monkeypatch.setattr(ingest_queue, "_started", False)
    monkeypatch.setattr(ingest_queue, "_recover_stuck", _recover)
    monkeypatch.setattr(ingest_queue, "_spawn", lambda coro: called.append(("spawn",)) or coro.close())

    asyncio.run(ingest_queue.start_ingest_workers())

    assert called == []


def test_no_pages_means_not_indexed(monkeypatch):
    marks = []

    class _EmptyProcessor:
        async def load_document(self, file_io, file_name):
            return []

        async def process_documents(self, docs, meta):  # pragma: no cover - 빈 문서면 부르지 않음
            raise AssertionError

    async def _noop(*a, **kw):
        return None

    async def _mark_status(**kw):
        marks.append(kw["status"])

    monkeypatch.setattr(knowledge_admin, "clear_index_artifacts", _noop)
    monkeypatch.setattr(knowledge_admin, "get_document_processor", lambda: _EmptyProcessor())
    monkeypatch.setattr(knowledge_admin, "mark_status", _mark_status)

    error = asyncio.run(knowledge_admin._index_uploaded_file(
        tenant_id="tenant-a", storage_path="a/empty.pdf", file_content=b"", file_name="empty.pdf"))

    assert error == "No content extracted"
    assert marks == []  # 최종 실패(failed)는 큐가 정한다
