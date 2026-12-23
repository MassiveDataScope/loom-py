"""A pipeline whose last step fails when it is told to, and an S3 that is always busy."""

from __future__ import annotations

from datetime import date
from typing import Any

from loom.core.connections.aws import AwsClientConfig
from loom.etl.declarative.source import FromTable
from loom.etl.declarative.target import IntoTable
from loom.etl.pipeline import ETLParams, ETLPipeline, ETLProcess, ETLStep


class AcmeOrdersParams(ETLParams, frozen=True):  # type: ignore[misc]
    """The day to run, and whether publishing it fails."""

    day: date
    fails: bool = False


class AcmeExtract(ETLStep[AcmeOrdersParams]):
    """Copies the raw orders."""

    src = FromTable("raw.orders")
    target = IntoTable("staging.orders").replace()

    def execute(self, params: AcmeOrdersParams, *, src: Any) -> Any:  # type: ignore[override]
        return src


class AcmePublish(ETLStep[AcmeOrdersParams]):
    """Publishes the orders, or fails."""

    src = FromTable("raw.orders")
    target = IntoTable("model.orders").replace()

    def execute(self, params: AcmeOrdersParams, *, src: Any) -> Any:  # type: ignore[override]
        if params.fails:
            raise ConnectionError("model unavailable")
        return src


class AcmeExtractProcess(ETLProcess[AcmeOrdersParams]):
    """Runs the extraction."""

    steps = [AcmeExtract]


class AcmePublishProcess(ETLProcess[AcmeOrdersParams]):
    """Runs the publication."""

    steps = [AcmePublish]


class AcmeOrdersPipeline(ETLPipeline[AcmeOrdersParams]):
    """Extracts, then publishes."""

    processes = [AcmeExtractProcess, AcmePublishProcess]


class AcmeExtractAgainProcess(ETLProcess[AcmeOrdersParams]):
    """Runs the same extraction as another process."""

    steps = [AcmeExtract]


class AcmeTwinStepPipeline(ETLPipeline[AcmeOrdersParams]):
    """Two processes with one step name."""

    processes = [AcmeExtractProcess, AcmeExtractAgainProcess]


class _WriteConflict(Exception):
    """What S3 answers to a conditional write while another one of the object is under way."""

    response = {"Error": {"Code": "ConditionalRequestConflict"}}


class UnreachableS3:
    """``AwsClientSource`` that fails any test which asks it for a client."""

    def client(self, service: str, config: AwsClientConfig) -> Any:
        raise AssertionError("the store asked for an S3 client")

    def close(self) -> None:
        return None


class BusyS3:
    """``AwsClientSource`` whose S3 always has another write of the same object under way."""

    def client(self, service: str, config: AwsClientConfig) -> Any:
        return self

    def close(self) -> None:
        return None

    def put_object(self, **_: Any) -> Any:
        raise _WriteConflict
