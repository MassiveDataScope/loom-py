"""Tests for MaintenanceRunner.run() and run_from_config()."""

from __future__ import annotations

import msgspec
import pytest

from loom.core.config import ConfigError
from loom.core.errors import InvalidUse
from loom.core.model.redaction import Dsn, Secret
from loom.etl.maintenance._builder import MaintainSchema, MaintainTable
from loom.etl.maintenance._ops import VacuumSpec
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

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_runner(
    config: StorageConfig,
    maintainer: StubMaintainer | None = None,
    *,
    missing_table_policy: str = "skip",
) -> MaintenanceRunner:
    return MaintenanceRunner(
        maintainer or StubMaintainer(),
        config,
        missing_table_policy=missing_table_policy,  # type: ignore[arg-type]
    )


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


# ---------------------------------------------------------------------------
# Basic run()
# ---------------------------------------------------------------------------


class TestRunnerBasicRun:
    def test_vacuum_called_once(self, routed_config: StorageConfig) -> None:
        stub = StubMaintainer()
        runner = _make_runner(routed_config, stub)

        class Step(MaintenanceStep[None]):
            operations = [MaintainTable("raw.events").vacuum()]

        report = runner.run(Step)
        assert len(stub.vacuum_calls) == 1
        assert stub.vacuum_calls[0]["uri"].endswith("raw/events")
        assert not report.has_errors

    def test_compact_called(self, routed_config: StorageConfig) -> None:
        stub = StubMaintainer()
        runner = _make_runner(routed_config, stub)

        class Step(MaintenanceStep[None]):
            operations = [MaintainTable("raw.events").compact()]

        runner.run(Step)
        assert len(stub.compact_calls) == 1

    def test_z_order_called(self, routed_config: StorageConfig) -> None:
        stub = StubMaintainer()
        runner = _make_runner(routed_config, stub)

        class Step(MaintenanceStep[None]):
            operations = [MaintainTable("raw.events").z_order_by(["date"])]

        runner.run(Step)
        assert len(stub.z_order_calls) == 1
        assert stub.z_order_calls[0]["spec"].columns == ["date"]

    def test_all_ops_chained(self, routed_config: StorageConfig) -> None:
        stub = StubMaintainer()
        runner = _make_runner(routed_config, stub)

        class Step(MaintenanceStep[None]):
            operations = [MaintainTable("raw.events").vacuum().compact()]

        runner.run(Step)
        assert len(stub.vacuum_calls) == 1
        assert len(stub.compact_calls) == 1
        assert len(stub.z_order_calls) == 0

    def test_schema_expand(self, routed_config: StorageConfig) -> None:
        stub = StubMaintainer()
        runner = _make_runner(routed_config, stub)

        class Step(MaintenanceStep[None]):
            operations = [MaintainSchema("raw").vacuum()]

        runner.run(Step)
        assert len(stub.vacuum_calls) == 2  # raw.events + raw.snapshots

    def test_empty_operations_returns_empty_report(self, simple_config: StorageConfig) -> None:
        class Step(MaintenanceStep[None]):
            operations = []

        stub = StubMaintainer()
        runner = _make_runner(simple_config, stub)
        report = runner.run(Step)
        assert report.results == []
        assert not report.has_errors


# ---------------------------------------------------------------------------
# Error isolation
# ---------------------------------------------------------------------------


class TestRunnerErrorIsolation:
    def test_error_on_one_table_does_not_abort_others(
        self, routed_config: StorageConfig, tmp_path: object
    ) -> None:
        stub = StubMaintainer()
        failing_uri = str(tmp_path) + "/raw/events"
        stub.raise_on = {failing_uri}
        runner = MaintenanceRunner(stub, routed_config)

        class Step(MaintenanceStep[None]):
            operations = [
                MaintainTable("raw.events").vacuum(),
                MaintainTable("raw.snapshots").vacuum(),
            ]

        report = runner.run(Step)
        assert report.has_errors
        errors = [r for r in report.results if not r.ok]
        ok = [r for r in report.results if r.ok]
        assert len(errors) == 1
        assert len(ok) == 1
        assert errors[0].table_ref == "raw.events"

    def test_raise_if_errors_raises_maintenance_error(
        self, routed_config: StorageConfig, tmp_path: object
    ) -> None:
        stub = StubMaintainer()
        stub.raise_on = {str(tmp_path) + "/raw/events"}
        runner = MaintenanceRunner(stub, routed_config)

        class Step(MaintenanceStep[None]):
            operations = [MaintainTable("raw.events").vacuum()]

        report = runner.run(Step)
        with pytest.raises(MaintenanceError) as exc_info:
            report.raise_if_errors()
        assert "raw.events" in str(exc_info.value)

    def test_raise_if_errors_no_exception_when_clean(self, simple_config: StorageConfig) -> None:
        report = MaintenanceReport(results=[])
        report.raise_if_errors()  # should not raise


# ---------------------------------------------------------------------------
# missing_table_policy
# ---------------------------------------------------------------------------


class TestMissingTablePolicy:
    def test_skip_returns_an_empty_result_for_an_unlocatable_table(self) -> None:
        stub = StubMaintainer()

        report = _make_runner(StorageConfig(), stub, missing_table_policy="skip").run(_VacuumOrders)

        assert [(r.table_ref, r.error) for r in report.results] == [("raw.orders", None)]

    def test_error_policy_propagates_locator_miss(self) -> None:
        runner = _make_runner(StorageConfig(), missing_table_policy="error")

        with pytest.raises(ConfigError, match="raw.orders"):
            runner.run(_VacuumOrders)

    def test_skip_leaves_a_spark_catalog_table_alone(self) -> None:
        stub = StubMaintainer()

        _make_runner(_with_catalog_route("spark"), stub).run(_VacuumOrders)

        assert stub.vacuum_calls == []

    def test_error_policy_refuses_a_spark_catalog_table(self) -> None:
        runner = _make_runner(_with_catalog_route("spark"), missing_table_policy="error")

        with pytest.raises(InvalidUse, match="'unity.raw.orders'"):
            runner.run(_VacuumOrders)

    def test_a_polars_catalog_table_is_maintained_at_its_catalog_uri_not_under_the_root(
        self,
    ) -> None:
        stub = StubMaintainer()

        _make_runner(_with_catalog_route("polars"), stub).run(_VacuumOrders)

        assert [call["uri"] for call in stub.vacuum_calls] == ["uc://unity.raw.orders"]


# ---------------------------------------------------------------------------
# run_from_config()
# ---------------------------------------------------------------------------


class TestRunFromConfig:
    def test_discovers_tables_by_schema(self, maintenance_config: StorageConfig) -> None:
        stub = StubMaintainer()
        runner = MaintenanceRunner(stub, maintenance_config)

        report = runner.run_from_config()
        # maintenance_config has schemas=("raw",) → raw.events + raw.snapshots
        assert len(stub.vacuum_calls) == 2
        assert len(stub.compact_calls) == 2
        assert not report.has_errors

    def test_vacuum_config_full_reaches_the_maintainer(
        self, maintenance_config: StorageConfig
    ) -> None:
        config = msgspec.structs.replace(
            maintenance_config,
            maintenance=MaintenanceConfig(
                schemas=("raw",),
                vacuum=MaintenanceVacuumConfig(retention_hours=168, dry_run=False, full=True),
            ),
        )
        stub = StubMaintainer()
        MaintenanceRunner(stub, config).run_from_config()

        specs = {call["spec"] for call in stub.vacuum_calls}
        assert specs == {VacuumSpec(retention_hours=168, dry_run=False, full=True)}

    def test_empty_maintenance_config_returns_empty_report(
        self, simple_config: StorageConfig
    ) -> None:
        stub = StubMaintainer()
        runner = MaintenanceRunner(stub, simple_config)

        report = runner.run_from_config()
        assert report.results == []
        assert not stub.vacuum_calls
