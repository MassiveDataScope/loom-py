"""Fixtures of the run-progress tests."""

from __future__ import annotations

import pytest
from fsspec.implementations.memory import MemoryFileSystem
from fsspec.registry import _registry

from loom.etl.deployment import RunProgress, S3RunProgressStore
from loom.testing import make
from tests.helpers.run_progress import RecordingProgressStore


class S3InMemory(MemoryFileSystem):
    """Serves ``s3://`` paths from memory."""

    protocol = "s3"
    store: dict[str, object] = {}
    pseudo_dirs = [""]

    @classmethod
    def _strip_protocol(cls, path: str) -> str:
        return "/" + path.removeprefix("s3://").strip("/")


@pytest.fixture
def s3(monkeypatch: pytest.MonkeyPatch) -> S3InMemory:
    """The filesystem every ``s3://`` path of the test resolves to."""
    monkeypatch.setattr(S3InMemory, "store", {})
    monkeypatch.setattr(S3InMemory, "pseudo_dirs", [""])
    monkeypatch.setitem(_registry, "s3", S3InMemory)
    return S3InMemory(skip_instance_cache=True)


@pytest.fixture
def progress_store(s3: S3InMemory) -> S3RunProgressStore:
    return S3RunProgressStore(bucket="acme-state")


@pytest.fixture
def recording_progress() -> RecordingProgressStore:
    return RecordingProgressStore()


@pytest.fixture
def empty_progress() -> RunProgress:
    """A run that has not finished any step yet."""
    return make(RunProgress, run_key="orders-2024-01-01", steps=())
