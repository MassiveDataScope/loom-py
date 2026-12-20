"""S3RunProgressStore keeps one JSON object per run key."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from fsspec.implementations.memory import MemoryFileSystem

from loom.core.errors import InvalidValue
from loom.etl.deployment import RunProgress, S3RunProgressStore, StepProgress
from loom.etl.event import EtlEvent
from loom.etl.lineage._records import RunStatus
from loom.testing import make

_OBJECT = "/acme-state/loom/run-progress/orders-2024-01-01.json"
_PROGRESS = make(
    RunProgress,
    run_key="orders-2024-01-01",
    run_id="run-1",
    attempt_id="attempt-2",
    number=2,
    steps=(make(StepProgress, step="Publish", status=RunStatus.FAILED),),
    updated_at=datetime(2024, 1, 1, tzinfo=UTC),
)


class TestS3RunProgressStore:
    def test_saved_progress_is_loaded_again_until_it_is_deleted(
        self, progress_store: S3RunProgressStore
    ) -> None:
        progress_store.save(_PROGRESS)

        assert progress_store.load(_PROGRESS.run_key) == _PROGRESS

        progress_store.delete(_PROGRESS.run_key)

        assert progress_store.load(_PROGRESS.run_key) is None

    def test_the_object_is_json_with_these_fields(
        self, s3: MemoryFileSystem, progress_store: S3RunProgressStore
    ) -> None:
        progress_store.save(_PROGRESS)

        assert json.loads(s3.cat_file(_OBJECT)) == {
            "run_key": "orders-2024-01-01",
            "run_id": "run-1",
            "attempt_id": "attempt-2",
            "number": 2,
            "steps": [{"step": "Publish", "status": "failed"}],
            "updated_at": "2024-01-01T00:00:00Z",
        }

    def test_progress_that_cannot_be_encoded_leaves_the_stored_one(
        self, progress_store: S3RunProgressStore
    ) -> None:
        progress_store.save(_PROGRESS)

        with pytest.raises(UnicodeEncodeError):
            progress_store.save(_PROGRESS.with_step("\ud800", RunStatus.FAILED))

        assert progress_store.load(_PROGRESS.run_key) == _PROGRESS

    def test_deleting_a_key_with_no_progress_does_nothing(
        self, progress_store: S3RunProgressStore, caplog: pytest.LogCaptureFixture
    ) -> None:
        progress_store.delete("orders-2024-01-02")

        assert caplog.messages == []

    def test_progress_that_cannot_be_read_counts_as_none_and_is_logged(
        self,
        s3: MemoryFileSystem,
        progress_store: S3RunProgressStore,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        s3.pipe_file(_OBJECT, b"not json")

        assert progress_store.load(_PROGRESS.run_key) is None
        assert caplog.messages == [EtlEvent.RUN_PROGRESS_LOAD_FAILED]

    @pytest.mark.parametrize("run_key", ["../other", "orders\n"])
    def test_a_run_key_that_cannot_name_an_object_is_refused(
        self, progress_store: S3RunProgressStore, run_key: str
    ) -> None:
        with pytest.raises(InvalidValue, match="cannot name an S3 object"):
            progress_store.load(run_key)
