"""The ETL check set: ``loom check`` compiles the pipelines ``app.packages`` discovers."""

from __future__ import annotations

from functools import partial
from typing import Any

import polars as pl
import pytest

from loom.core.config import ConfigContext
from loom.core.discovery.base import AppComponents
from loom.etl.declarative.source import FromTable
from loom.etl.declarative.target import IntoTable
from loom.etl.pipeline import ETLParams, ETLPipeline, ETLProcess, ETLStep
from tests.helpers.deploy_checks import DeployReportFactory

_STORAGE = ConfigContext.from_dict({"storage": {}})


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


class _SharedBase(ETLPipeline[Any]):
    """Declares no process, so there is nothing to compile."""


class _Sound(ETLPipeline[_RunParams]):
    processes = [_Prices]


class _BrokenDaily(ETLPipeline[_RunParams]):
    processes = [_Misnamed]


class _BrokenMonthly(ETLPipeline[_RunParams]):
    processes = [_Prices, _Misnamed]


class TestPipelineChecks:
    def test_every_pipeline_that_does_not_compile_is_named(
        self, deploy_report: DeployReportFactory
    ) -> None:
        scan = partial(AppComponents.from_classes, (_BrokenDaily, _Sound, _BrokenMonthly))

        (result,) = deploy_report(_STORAGE, scan=scan).results

        error = "_CopyMisnamed.execute: source(s) ['products'] declared in sources but missing"
        assert result.id == "loom.etl.E001"
        assert [part.partition(" as ")[0] for part in result.message.split(" | ")] == [
            f"_BrokenDaily: {error}",
            f"_BrokenMonthly: {error}",
        ]

    def test_pipelines_that_compile_report_nothing(
        self, deploy_report: DeployReportFactory
    ) -> None:
        scan = partial(AppComponents.from_classes, (_SharedBase, _Sound))

        assert deploy_report(_STORAGE, scan=scan).results == ()

    @pytest.mark.parametrize("classes", [(), (_SharedBase,)], ids=["none", "only-a-base"])
    def test_storage_without_a_pipeline_warns_that_none_was_checked(
        self, deploy_report: DeployReportFactory, classes: tuple[type[Any], ...]
    ) -> None:
        scan = partial(AppComponents.from_classes, classes)

        assert [r.id for r in deploy_report(_STORAGE, scan=scan).results] == ["loom.etl.W001"]
