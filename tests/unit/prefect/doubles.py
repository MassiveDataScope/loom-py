"""Doubles shared by the Prefect unit tests."""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any
from unittest.mock import MagicMock

import msgspec
from prefect.settings import PREFECT_CLIENT_MAX_RETRIES
from prefect.types import DateTime as PrefectDateTime

from loom.etl.declarative.source import FromTable, FromTemp
from loom.etl.declarative.target import IntoTable, IntoTemp
from loom.etl.maintenance import MaintenanceStep
from loom.etl.pipeline import ETLParams, ETLPipeline, ETLProcess, ETLStep
from loom.etl.temp import TempScope
from tests.helpers.aws import ACCOUNT, OTHER_REGION

SNS_TOPIC_ARN = f"arn:aws:sns:{OTHER_REGION}:{ACCOUNT}:etl-failures"


class AcmeSampleParams(ETLParams, frozen=True):  # type: ignore[misc]
    """Window parameters used by the sample ETL / backfill / deploy stacks."""

    updated_at_from: datetime
    updated_at_to: datetime


class AcmeWindowStep(ETLStep[AcmeSampleParams]):
    """Copies ``raw.events`` into ``staging.events`` over the sample window."""

    src = FromTable("raw.events")
    target = IntoTable("staging.events").replace()

    def execute(self, params: AcmeSampleParams, *, src: Any = None, **frames: Any) -> Any:
        return src


class AcmeWindowStagingProcess(ETLProcess[AcmeSampleParams]):
    """Single-step staging process over the sample window."""

    steps = [AcmeWindowStep]


class AcmeWindowPipeline(ETLPipeline[AcmeSampleParams]):
    """Pipeline running only the staging process."""

    processes = [AcmeWindowStagingProcess]


class AcmePublishStep(ETLStep[AcmeSampleParams]):
    """Publishes the temp another process left."""

    events = FromTemp("events")
    target = IntoTable("staging.events").replace()

    def execute(self, params: AcmeSampleParams, *, events: Any) -> Any:
        return events


class AcmePublishProcess(ETLProcess[AcmeSampleParams]):
    """Reads what the process before it wrote."""

    steps = [AcmePublishStep]


class AcmeSharedTempPipeline(ETLPipeline[AcmeSampleParams]):
    """Two processes joined by one temp; :meth:`over` sets how long the temp lives."""

    @classmethod
    def over(cls, scope: TempScope) -> type[ETLPipeline[AcmeSampleParams]]:
        """The pipeline with its temp in *scope*."""

        class AcmeCollectStep(ETLStep[AcmeSampleParams]):
            src = FromTable("raw.events")
            target = IntoTemp("events", scope=scope)

            def execute(self, params: AcmeSampleParams, *, src: Any) -> Any:
                return src

        class AcmeCollectProcess(ETLProcess[AcmeSampleParams]):
            steps = [AcmeCollectStep]

        class AcmeCollectAndPublish(cls):  # type: ignore[misc, valid-type]
            processes = [AcmeCollectProcess, AcmePublishProcess]

        return AcmeCollectAndPublish


class AcmeMaintenanceParams(msgspec.Struct, frozen=True):
    """Maintenance parameters with a dry-run flag."""

    dry_run: bool = False


class AcmeMaintenance(MaintenanceStep[AcmeMaintenanceParams]):
    """A maintenance step with no operations."""

    operations = []


class AcmeFlowSourceRecorder:
    """Stands in for ``Flow.from_source`` and records what the deployer passes."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.deploy = MagicMock(return_value="deployment-id")

    def __call__(self, **kwargs: Any) -> AcmeFlowSourceRecorder:
        self.calls.append({**kwargs, "env_at_call": os.environ.get("LOOM_ETL_CONFIG")})
        return self


# A slot late in the evening: a run that starts after midnight still owns this day.
SLOT = datetime(2026, 9, 22, 23, 30, tzinfo=UTC)
# What Prefect's runtime returns for that slot.
PREFECT_SLOT = PrefectDateTime(2026, 9, 22, 23, 30, tzinfo=UTC)
RUN_ID = uuid.UUID("11111111-2222-3333-4444-555555555555")


class AcmePrefectClient:
    """Stands in for ``get_client``, noting how the call was bounded."""

    def __init__(self, events: list[str]) -> None:
        self.events = events
        self.httpx_settings: dict[str, Any] | None = None
        self.max_retries: int | None = None
        self.update_flow_run = MagicMock(side_effect=self._update)

    def _update(self, *args: Any, **kwargs: Any) -> None:
        self.events.append("record")
        self.max_retries = PREFECT_CLIENT_MAX_RETRIES.value()

    def __call__(self, *, sync_client: bool, httpx_settings: dict[str, Any]) -> Any:
        assert sync_client is True
        self.httpx_settings = httpx_settings

        @contextmanager
        def _session() -> Iterator[AcmePrefectClient]:
            yield self

        return _session()
