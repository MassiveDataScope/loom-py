"""Fixtures of the run-progress tests."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import polars as pl
import pytest
from deltalake import write_deltalake

from loom.core.connections.aws import AwsClientConfig
from loom.etl.deployment import (
    DeploymentIdentity,
    DeploymentRunCoordinator,
    DeploymentRunRequest,
    RunProgressStore,
    S3RunProgressStore,
)
from loom.etl.pipeline import ETLPipeline
from tests.helpers.aws import REGION, moto_client
from tests.helpers.lifecycle import EventCollector
from tests.helpers.run_progress import InMemoryProgressStore
from tests.unit.etl.deployment.doubles import AcmeOrdersParams, AcmeOrdersPipeline


@pytest.fixture
def progress_bucket(mocked_aws: None) -> Any:
    """The S3 client of a test whose bucket ``acme-state`` exists."""
    client = moto_client("s3")
    client.create_bucket(Bucket="acme-state")
    return client


@pytest.fixture
def s3_store(progress_bucket: Any) -> S3RunProgressStore:
    return S3RunProgressStore(bucket="acme-state", config=AwsClientConfig(region=REGION))


@pytest.fixture(params=["memory", "s3"])
def any_store(request: pytest.FixtureRequest) -> RunProgressStore:
    """Each store there is, for the rules all of them keep."""
    if request.param == "memory":
        return InMemoryProgressStore()
    return request.getfixturevalue("s3_store")


@pytest.fixture
def progress_store() -> InMemoryProgressStore:
    return InMemoryProgressStore()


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
        progress_store: RunProgressStore | None = None,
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
    coordinator: CoordinatorFactory, progress_store: InMemoryProgressStore, spans: EventCollector
) -> DeploymentRunCoordinator:
    """A deployment whose run of 2024-01-01 failed twice in its last step."""
    orders = coordinator(progress_store=progress_store)
    request = DeploymentRunRequest(params={"day": "2024-01-01", "fails": True})
    for _ in range(2):
        with pytest.raises(ConnectionError):
            orders.run(request, observers=[spans])
    return orders
