"""S3RunProgressStore keeps one JSON object per run key."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from fsspec.implementations.memory import MemoryFileSystem
from fsspec.registry import _registry

from loom.core.errors import InvalidValue
from loom.etl.deployment import RunProgress, S3RunProgressStore, StepProgress
from loom.etl.event import EtlEvent
from loom.etl.lineage._records import RunStatus

_OBJECT = "/acme-state/loom/run-progress/orders-2024-01-01.json"
_PROGRESS = RunProgress(
    run_key="orders-2024-01-01",
    steps=(
        StepProgress(step="Extract", status=RunStatus.SUCCESS),
        StepProgress(step="Publish", status=RunStatus.FAILED, error="timeout"),
    ),
    updated_at=datetime(2024, 1, 1, tzinfo=UTC),
)


class _S3InMemory(MemoryFileSystem):
    """Serves ``s3://`` paths from memory."""

    protocol = "s3"
    store: dict[str, object] = {}
    pseudo_dirs = [""]

    @classmethod
    def _strip_protocol(cls, path: str) -> str:
        return "/" + path.removeprefix("s3://").strip("/")


@pytest.fixture
def s3(monkeypatch: pytest.MonkeyPatch) -> _S3InMemory:
    """The filesystem every ``s3://`` path of the test resolves to."""
    monkeypatch.setattr(_S3InMemory, "store", {})
    monkeypatch.setattr(_S3InMemory, "pseudo_dirs", [""])
    monkeypatch.setitem(_registry, "s3", _S3InMemory)
    return _S3InMemory(skip_instance_cache=True)


@pytest.fixture
def progress_store(s3: _S3InMemory) -> S3RunProgressStore:
    return S3RunProgressStore(bucket="acme-state")


def test_saved_progress_is_loaded_again_until_it_is_deleted(
    s3: _S3InMemory, progress_store: S3RunProgressStore
) -> None:
    progress_store.save(_PROGRESS)

    assert s3.isfile(_OBJECT)
    assert progress_store.load(_PROGRESS.run_key) == _PROGRESS

    progress_store.delete(_PROGRESS.run_key)

    assert progress_store.load(_PROGRESS.run_key) is None


def test_deleting_a_key_with_no_progress_does_nothing(
    progress_store: S3RunProgressStore, caplog: pytest.LogCaptureFixture
) -> None:
    progress_store.delete("orders-2024-01-02")

    assert caplog.messages == []


def test_progress_that_cannot_be_read_counts_as_none_and_is_logged(
    s3: _S3InMemory, progress_store: S3RunProgressStore, caplog: pytest.LogCaptureFixture
) -> None:
    s3.pipe_file(_OBJECT, b"not json")

    assert progress_store.load(_PROGRESS.run_key) is None
    assert caplog.messages == [EtlEvent.RUN_PROGRESS_LOAD_FAILED]


def test_a_run_key_that_would_leave_its_folder_is_refused(
    progress_store: S3RunProgressStore,
) -> None:
    with pytest.raises(InvalidValue, match="'../other' cannot name an S3 object"):
        progress_store.load("../other")
