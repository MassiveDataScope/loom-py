"""Tests for MaintenanceRunner.run() and run_from_config()."""

from __future__ import annotations

from typing import Literal

import msgspec
import pytest

from loom.core.config import ConfigError
from loom.core.errors import InvalidUse
from loom.core.model.redaction import Dsn, Secret
from loom.etl.maintenance._builder import MaintainSchema, MaintainTable
from loom.etl.maintenance._ops import VacuumSpec
from loom.etl.maintenance._protocol import LogResult
from loom.etl.maintenance._runner import MaintenanceError, MaintenanceReport, MaintenanceRunner
from loom.etl.maintenance._step import MaintenanceStep
from loom.etl.storage._config import (
    CatalogConnection,
    MaintenanceConfig,
    MaintenanceVacuumConfig,
    StorageConfig,
    StorageDefaults,
    TablePathConfig,
    TableRoute,
)
from tests.unit.etl.maintenance.conftest import StubMaintainer


class _VacuumOrders(MaintenanceStep[None]):
    operations = [MaintainTable("raw.orders").vacuum()]


def _with_catalog_route(engine: str) -> StorageConfig:
    """Tables under ``/lake``, except ``raw.orders``, a catalog table of ``unity``."""
    return StorageConfig(
        engine=engine,  # type: ignore[arg-type]
        catalogs={"unity": CatalogConnection(workspace=Dsn("https://dbc"), token=Secret("t"))},
        defaults=StorageDefaults(table_path=TablePathConfig(uri=Dsn("/lake"))),
        tables=(TableRoute(name="raw.orders", ref="raw.orders", catalog="unity"),),
    )


class TestRunnerBasicRun:
    def test_vacuum_called_once(
        self, stub_maintainer: StubMaintainer, routed_config: StorageConfig
    ) -> None:
        class Step(MaintenanceStep[None]):
            operations = [MaintainTable("raw.events").vacuum()]

        report = MaintenanceRunner(stub_maintainer, routed_config).run(Step)

        assert len(stub_maintainer.vacuum_calls) == 1
        assert stub_maintainer.vacuum_calls[0]["location"].uri.endswith("raw/events")
        assert not report.has_errors

    def test_compact_called(
        self, stub_maintainer: StubMaintainer, routed_config: StorageConfig
    ) -> None:
        class Step(MaintenanceStep[None]):
            operations = [MaintainTable("raw.events").compact()]

        MaintenanceRunner(stub_maintainer, routed_config).run(Step)

        assert len(stub_maintainer.compact_calls) == 1

    def test_z_order_called(
        self, stub_maintainer: StubMaintainer, routed_config: StorageConfig
    ) -> None:
        class Step(MaintenanceStep[None]):
            operations = [MaintainTable("raw.events").z_order_by(["date"])]

        MaintenanceRunner(stub_maintainer, routed_config).run(Step)

        assert len(stub_maintainer.z_order_calls) == 1
        assert stub_maintainer.z_order_calls[0]["spec"].columns == ["date"]

    def test_all_ops_chained(
        self, stub_maintainer: StubMaintainer, routed_config: StorageConfig
    ) -> None:
        class Step(MaintenanceStep[None]):
            operations = [MaintainTable("raw.events").vacuum().compact()]

        MaintenanceRunner(stub_maintainer, routed_config).run(Step)

        assert len(stub_maintainer.vacuum_calls) == 1
        assert len(stub_maintainer.compact_calls) == 1
        assert len(stub_maintainer.z_order_calls) == 0

    def test_checkpoint_and_clean_log_results_are_keyed_after_the_commits(
        self, stub_maintainer: StubMaintainer, routed_config: StorageConfig
    ) -> None:
        class Step(MaintenanceStep[None]):
            operations = [MaintainTable("raw.events").vacuum().checkpoint().clean_log()]

        (result,) = MaintenanceRunner(stub_maintainer, routed_config).run(Step).results

        assert list(result.op_results) == ["vacuum", "checkpoint", "clean_log"]
        assert result.checkpoint == LogResult(version=7)
        assert result.clean_log == LogResult(version=7)
        (location,) = stub_maintainer.checkpoint_calls
        assert location.uri.endswith("/raw/events")
        assert stub_maintainer.clean_log_calls == [location]

    def test_schema_expand(
        self, stub_maintainer: StubMaintainer, routed_config: StorageConfig
    ) -> None:
        class Step(MaintenanceStep[None]):
            operations = [MaintainSchema("raw").vacuum()]

        MaintenanceRunner(stub_maintainer, routed_config).run(Step)

        assert len(stub_maintainer.vacuum_calls) == 2

    def test_empty_operations_returns_empty_report(
        self, stub_maintainer: StubMaintainer, simple_config: StorageConfig
    ) -> None:
        class Step(MaintenanceStep[None]):
            operations = []

        report = MaintenanceRunner(stub_maintainer, simple_config).run(Step)

        assert report.results == []
        assert not report.has_errors


class TestRunnerErrorIsolation:
    def test_error_on_one_table_does_not_abort_others(
        self, stub_maintainer: StubMaintainer, routed_config: StorageConfig, tmp_path: object
    ) -> None:
        stub_maintainer.raise_on = {str(tmp_path) + "/raw/events"}

        class Step(MaintenanceStep[None]):
            operations = [
                MaintainTable("raw.events").vacuum(),
                MaintainTable("raw.snapshots").vacuum(),
            ]

        report = MaintenanceRunner(stub_maintainer, routed_config).run(Step)

        assert [(r.table_ref, r.ok) for r in report.results] == [
            ("raw.events", False),
            ("raw.snapshots", True),
        ]

    def test_a_failed_checkpoint_is_the_table_error_and_skips_clean_log(
        self, stub_maintainer: StubMaintainer, routed_config: StorageConfig, tmp_path: object
    ) -> None:
        stub_maintainer.raise_on = {str(tmp_path) + "/raw/events"}

        class Step(MaintenanceStep[None]):
            operations = [MaintainTable("raw.events").checkpoint().clean_log()]

        (result,) = MaintenanceRunner(stub_maintainer, routed_config).run(Step).results

        assert isinstance(result.error, RuntimeError)
        assert "stub error on checkpoint" in str(result.error)
        assert len(stub_maintainer.checkpoint_calls) == 1
        assert stub_maintainer.clean_log_calls == []

    def test_raise_if_errors_raises_maintenance_error(
        self, stub_maintainer: StubMaintainer, routed_config: StorageConfig, tmp_path: object
    ) -> None:
        stub_maintainer.raise_on = {str(tmp_path) + "/raw/events"}

        class Step(MaintenanceStep[None]):
            operations = [MaintainTable("raw.events").vacuum()]

        report = MaintenanceRunner(stub_maintainer, routed_config).run(Step)

        with pytest.raises(MaintenanceError, match="raw.events"):
            report.raise_if_errors()

    def test_raise_if_errors_no_exception_when_clean(self) -> None:
        MaintenanceReport(results=[]).raise_if_errors()


class TestMissingTablePolicy:
    @pytest.mark.parametrize(
        "config",
        [
            pytest.param(StorageConfig(), id="unlocatable"),
            pytest.param(_with_catalog_route("spark"), id="spark_catalog_table"),
        ],
    )
    def test_skip_leaves_a_table_it_cannot_open_by_path_alone(
        self, stub_maintainer: StubMaintainer, config: StorageConfig
    ) -> None:
        report = MaintenanceRunner(stub_maintainer, config).run(_VacuumOrders)

        assert [(r.table_ref, r.error) for r in report.results] == [("raw.orders", None)]
        assert stub_maintainer.vacuum_calls == []

    @pytest.mark.parametrize(
        ("config", "error", "match"),
        [
            pytest.param(StorageConfig(), ConfigError, "raw.orders", id="unlocatable"),
            pytest.param(
                _with_catalog_route("spark"),
                InvalidUse,
                "'unity.raw.orders'",
                id="spark_catalog_table",
            ),
        ],
    )
    def test_error_policy_raises_for_a_table_it_cannot_open_by_path(
        self,
        stub_maintainer: StubMaintainer,
        config: StorageConfig,
        error: type[Exception],
        match: str,
    ) -> None:
        runner = MaintenanceRunner(stub_maintainer, config, missing_table_policy="error")

        with pytest.raises(error, match=match):
            runner.run(_VacuumOrders)

    @pytest.mark.parametrize("policy", ["skip", "error"])
    def test_a_declared_catalog_without_credentials_is_a_config_error_under_any_policy(
        self, stub_maintainer: StubMaintainer, policy: Literal["skip", "error"]
    ) -> None:
        config = StorageConfig(engine="polars", catalogs={"default": CatalogConnection()})
        runner = MaintenanceRunner(stub_maintainer, config, missing_table_policy=policy)

        with pytest.raises(ConfigError, match="workspace and token"):
            runner.run(_VacuumOrders)

    def test_a_polars_catalog_table_is_maintained_at_its_catalog_uri_not_under_the_root(
        self, stub_maintainer: StubMaintainer
    ) -> None:
        MaintenanceRunner(stub_maintainer, _with_catalog_route("polars")).run(_VacuumOrders)

        uris = [call["location"].uri for call in stub_maintainer.vacuum_calls]
        assert uris == ["uc://unity.raw.orders"]


class TestRunFromConfig:
    def test_discovers_tables_by_schema(
        self, stub_maintainer: StubMaintainer, maintenance_config: StorageConfig
    ) -> None:
        report = MaintenanceRunner(stub_maintainer, maintenance_config).run_from_config()

        assert len(stub_maintainer.vacuum_calls) == 2
        assert len(stub_maintainer.compact_calls) == 2
        assert not report.has_errors

    def test_vacuum_config_full_reaches_the_maintainer(
        self, stub_maintainer: StubMaintainer, maintenance_config: StorageConfig
    ) -> None:
        config = msgspec.structs.replace(
            maintenance_config,
            maintenance=MaintenanceConfig(
                schemas=("raw",),
                vacuum=MaintenanceVacuumConfig(retention_hours=168, dry_run=False, full=True),
            ),
        )

        MaintenanceRunner(stub_maintainer, config).run_from_config()

        specs = {call["spec"] for call in stub_maintainer.vacuum_calls}
        assert specs == {VacuumSpec(retention_hours=168, dry_run=False, full=True)}

    def test_checkpoint_and_clean_log_config_run_last_in_that_order(
        self, stub_maintainer: StubMaintainer, maintenance_config: StorageConfig
    ) -> None:
        config = msgspec.structs.replace(
            maintenance_config,
            maintenance=MaintenanceConfig(
                schemas=("raw",),
                vacuum=MaintenanceVacuumConfig(dry_run=False),
                compact=True,
                checkpoint=True,
                clean_log=True,
            ),
        )

        report = MaintenanceRunner(stub_maintainer, config).run_from_config()

        assert [list(r.op_results) for r in report.results] == [
            ["vacuum", "compact", "checkpoint", "clean_log"]
        ] * 2

    def test_checkpoint_alone_is_a_configured_maintenance(
        self, stub_maintainer: StubMaintainer, maintenance_config: StorageConfig
    ) -> None:
        config = msgspec.structs.replace(
            maintenance_config, maintenance=MaintenanceConfig(checkpoint=True)
        )

        report = MaintenanceRunner(stub_maintainer, config).run_from_config()

        assert len(report.results) == 3
        assert len(stub_maintainer.checkpoint_calls) == 3

    def test_empty_maintenance_config_returns_empty_report(
        self, stub_maintainer: StubMaintainer, simple_config: StorageConfig
    ) -> None:
        report = MaintenanceRunner(stub_maintainer, simple_config).run_from_config()

        assert report.results == []
        assert not stub_maintainer.vacuum_calls
