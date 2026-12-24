"""The ETL check set: ``loom check`` compiles the pipelines ``app.packages`` discovers."""

from __future__ import annotations

from functools import partial
from typing import Any

import polars as pl
import pytest

from loom.core.config import ConfigContext
from loom.core.discovery.base import AppComponents
from loom.etl.checks import CHECKS
from loom.etl.declarative.source import FromTable
from loom.etl.declarative.target import IntoTable
from loom.etl.pipeline import ETLParams, ETLPipeline, ETLProcess, ETLStep
from tests.helpers.deploy_checks import DeployReportFactory

_STORAGE = ConfigContext.from_dict({"storage": {}})
_NO_STORAGE = ConfigContext.from_dict({})


class _RunParams(ETLParams):
    pass


class _CopyPrices(ETLStep[_RunParams]):
    products = FromTable("raw.product")
    target = IntoTable("mart.price").replace()

    def execute(self, params: _RunParams, *, products: pl.LazyFrame) -> pl.LazyFrame:
        return products


class _CopyMisnamed(ETLStep[_RunParams]):
    products = FromTable("raw.product")
    target = IntoTable("mart.price").replace()

    def execute(self, params: _RunParams, *, product: pl.LazyFrame) -> pl.LazyFrame:
        return product


class _Prices(ETLProcess[_RunParams]):
    steps = [_CopyPrices]


class _Misnamed(ETLProcess[_RunParams]):
    steps = [_CopyMisnamed]


class _SharedBase(ETLPipeline):  # type: ignore[type-arg]
    """Declares neither params nor processes; the pipelines that extend it do."""


class _Sound(_SharedBase, ETLPipeline[_RunParams]):
    processes = [_Prices]


class _WithoutParams(ETLPipeline):  # type: ignore[type-arg]
    """Declares neither params nor processes, and nothing extends it."""


class _BrokenDaily(ETLPipeline[_RunParams]):
    processes = [_Misnamed]


class _BrokenMonthly(ETLPipeline[_RunParams]):
    processes = [_Prices, _Misnamed]


class TestPipelineChecks:
    @pytest.mark.parametrize("config", [_STORAGE, _NO_STORAGE], ids=["storage", "no-storage"])
    def test_every_pipeline_that_does_not_compile_is_named(
        self, deploy_report: DeployReportFactory, config: ConfigContext
    ) -> None:
        scan = partial(
            AppComponents.from_classes, (_BrokenDaily, _Sound, _BrokenMonthly, _WithoutParams)
        )

        (result,) = deploy_report(config, scan=scan, application=CHECKS).results

        assert result.id == "loom.etl.E001"
        assert [part.partition(":")[0] for part in result.message.split(" | ")] == [
            "_BrokenDaily",
            "_BrokenMonthly",
            "_WithoutParams",
        ]
        assert "_CopyMisnamed.execute: source(s) ['products'] declared in sources" in result.message

    @pytest.mark.parametrize(
        ("config", "classes", "ids"),
        [
            pytest.param(_STORAGE, (_SharedBase, _Sound), [], id="sound"),
            pytest.param(_STORAGE, (), ["loom.etl.W001"], id="storage-without-pipelines"),
            pytest.param(_STORAGE, (_SharedBase,), ["loom.etl.W001"], id="storage-with-a-base"),
            pytest.param(_NO_STORAGE, (), [], id="no-storage"),
        ],
    )
    def test_only_storage_without_a_pipeline_warns(
        self,
        deploy_report: DeployReportFactory,
        config: ConfigContext,
        classes: tuple[type[Any], ...],
        ids: list[str],
    ) -> None:
        scan = partial(AppComponents.from_classes, classes)

        report = deploy_report(config, scan=scan, application=CHECKS)

        assert [result.id for result in report.results] == ids
