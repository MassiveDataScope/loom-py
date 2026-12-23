"""The rules every run-progress store keeps, and how the one on S3 writes its objects."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import msgspec
import pytest

from loom.core.connections.aws import aws_error_code
from loom.core.errors import InvalidValue
from loom.etl.deployment import (
    RunProgress,
    RunProgressStore,
    S3RunProgressStore,
    StepProgress,
)
from loom.etl.lineage._records import RunStatus
from loom.testing import make
from tests.unit.etl.deployment.doubles import BusyS3, UnreachableS3

_OBJECT = {"Bucket": "acme-state", "Key": "loom/run-progress/orders-2024-01-01.json"}
_PROGRESS = make(
    RunProgress,
    schema_version=1,
    run_key="orders-2024-01-01",
    run_id="run-1",
    attempt_id="attempt-2",
    number=2,
    launches=("a1b2",),
    deadline=datetime(2024, 1, 1, 0, 1, tzinfo=UTC),
    completed_at=None,
    steps=(make(StepProgress, step="Publish", status=RunStatus.FAILED),),
    updated_at=datetime(2024, 1, 1, tzinfo=UTC),
    revision=None,
)


class TestEveryRunProgressStore:
    def test_a_key_without_progress_loads_none(self, any_store: RunProgressStore) -> None:
        assert any_store.load("orders-2024-01-02") is None

    def test_saved_progress_is_loaded_with_the_revision_the_save_returned(
        self, any_store: RunProgressStore
    ) -> None:
        saved = any_store.save(_PROGRESS)

        assert saved is not None
        assert saved.revision is not None
        assert any_store.load(_PROGRESS.run_key) == saved
        assert saved.with_revision(None) == _PROGRESS

    def test_the_copy_it_was_read_from_is_replaced(self, any_store: RunProgressStore) -> None:
        first = any_store.save(_PROGRESS)
        assert first is not None

        second = any_store.save(first.with_release(datetime(2024, 1, 2, tzinfo=UTC)))

        assert second is not None
        assert any_store.load(_PROGRESS.run_key) == second
        assert second.deadline is None

    @pytest.mark.parametrize("stale", [False, True], ids=["no-revision", "old-revision"])
    def test_progress_read_from_another_copy_is_refused_and_changes_nothing(
        self, any_store: RunProgressStore, stale: bool
    ) -> None:
        first = any_store.save(_PROGRESS)
        assert first is not None
        current = any_store.save(first.with_release(datetime(2024, 1, 2, tzinfo=UTC)))

        assert any_store.save(first if stale else _PROGRESS) is None
        assert any_store.load(_PROGRESS.run_key) == current

    def test_progress_whose_stored_copy_is_gone_is_refused(
        self, any_store: RunProgressStore
    ) -> None:
        assert any_store.save(_PROGRESS.with_revision('"gone"')) is None


class TestS3RunProgressStore:
    def test_the_object_is_json_with_these_fields(
        self, progress_bucket: Any, s3_store: S3RunProgressStore
    ) -> None:
        s3_store.save(_PROGRESS)

        assert json.loads(progress_bucket.get_object(**_OBJECT)["Body"].read()) == {
            "schema_version": 1,
            "run_key": "orders-2024-01-01",
            "run_id": "run-1",
            "attempt_id": "attempt-2",
            "number": 2,
            "launches": ["a1b2"],
            "deadline": "2024-01-01T00:01:00Z",
            "completed_at": None,
            "steps": [{"step": "Publish", "status": "failed"}],
            "updated_at": "2024-01-01T00:00:00Z",
        }

    @pytest.mark.parametrize("stored", [b"not json", b"{}"], ids=["not-json", "other-fields"])
    def test_an_object_that_is_not_progress_is_refused_by_name(
        self, progress_bucket: Any, s3_store: S3RunProgressStore, stored: bytes
    ) -> None:
        progress_bucket.put_object(**_OBJECT, Body=stored)

        with pytest.raises(InvalidValue, match="s3://acme-state/loom/run-progress/orders-2024"):
            s3_store.load(_PROGRESS.run_key)

    @pytest.mark.usefixtures("mocked_aws")
    @pytest.mark.parametrize("operation", ["load", "save"])
    def test_an_error_of_s3_is_raised(self, operation: str) -> None:
        store = S3RunProgressStore(bucket="acme-missing")
        argument = {"load": _PROGRESS.run_key, "save": _PROGRESS}[operation]

        with pytest.raises(Exception) as raised:  # noqa: PT011
            getattr(store, operation)(argument)

        assert aws_error_code(raised.value) == "NoSuchBucket"

    def test_a_write_that_meets_another_one_under_way_is_refused(self) -> None:
        store = S3RunProgressStore(bucket="acme-state", clients=BusyS3())

        assert store.save(_PROGRESS) is None

    def test_a_load_with_a_run_key_that_breaks_the_rule_is_refused_before_s3_is_asked(
        self,
    ) -> None:
        store = S3RunProgressStore(bucket="acme-state", clients=UnreachableS3())

        with pytest.raises(InvalidValue, match="run_key is refused"):
            store.load("../other")

    def test_a_save_with_a_run_key_that_breaks_the_rule_is_refused_before_s3_is_asked(
        self,
    ) -> None:
        store = S3RunProgressStore(bucket="acme-state", clients=UnreachableS3())
        progress = msgspec.structs.replace(_PROGRESS, run_key="../other")

        with pytest.raises(InvalidValue, match="run_key is refused"):
            store.save(progress)
