"""Fixtures of the run-progress tests."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import polars as pl
import pytest
from deltalake import write_deltalake
from fsspec.implementations.memory import MemoryFileSystem
from fsspec.registry import _registry

from loom.etl import ETLPipeline
from loom.etl.deployment import (
    DeploymentIdentity,
    DeploymentRunCoordinator,
    DeploymentRunRequest,
    RunProgress,
    S3RunProgressStore,
)
from loom.testing import make
from tests.helpers.lifecycle import EventCollector
from tests.helpers.run_progress import RecordingProgressStore
from tests.unit.etl.deployment.doubles import AcmeOrdersParams, AcmeOrdersPipeline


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


@pytest.fixture
def storage_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Storage YAML over a local ``raw.orders`` table."""
    monkeypatch.setenv("LOOM_ENV", "local")
    monkeypatch.delenv("LOOM_STORAGE_CONFIG_PATH", raising=False)
    write_deltalake(str(tmp_path / "raw"), pl.DataFrame({"id": [1]}))
    path = tmp_path / "storage.yaml"
    path.write_text(
        f"""
storage:
  engine: polars
  missing_table_policy: create
  tables:
    raw.orders: {{path: {{uri: {tmp_path / "raw"}}}}}
    staging.orders: {{path: {{uri: {tmp_path / "staging"}}}}}
    model.orders: {{path: {{uri: {tmp_path / "model"}}}}}
observability:
  log: {{enabled: false}}
""",
        encoding="utf-8",
    )
    return path


class CoordinatorFactory:
    """Builds the coordinator of the ``orders`` deployment."""

    def __init__(self, storage_config: Path) -> None:
        self._storage_config = storage_config

    def __call__(
        self,
        *,
        pipeline: type[ETLPipeline[Any]] = AcmeOrdersPipeline,
        run_key_field: str | None = "day",
        progress_store: S3RunProgressStore | None = None,
        resume: bool = True,
    ) -> DeploymentRunCoordinator:
        return DeploymentRunCoordinator(
            identity=DeploymentIdentity.named("orders"),
            pipeline=pipeline,
            params_type=AcmeOrdersParams,
            run_key_field=run_key_field,
            storage_config_path=str(self._storage_config),
            progress_store=progress_store,
            resume=resume,
        )


@pytest.fixture
def coordinator(storage_config: Path) -> CoordinatorFactory:
    """Builds coordinators that run over the test's own tables."""
    return CoordinatorFactory(storage_config)


@pytest.fixture
def spans() -> EventCollector:
    """What every launch of the test emitted."""
    return EventCollector()


@pytest.fixture
def failed_twice(
    coordinator: CoordinatorFactory, progress_store: S3RunProgressStore, spans: EventCollector
) -> DeploymentRunCoordinator:
    """A deployment whose run of 2024-01-01 failed twice in its last step."""
    orders = coordinator(progress_store=progress_store)
    request = DeploymentRunRequest(params={"day": "2024-01-01", "fails": True})
    for _ in range(2):
        with pytest.raises(ConnectionError):
            orders.run(request, observers=[spans])
    return orders
