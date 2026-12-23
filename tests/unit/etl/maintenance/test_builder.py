"""Tests for MaintainTable and MaintainSchema fluent builders."""

from __future__ import annotations

from collections.abc import Callable

import pytest

from loom.core.errors import InvalidType, InvalidValue
from loom.core.model.redaction import Dsn
from loom.etl.maintenance._builder import MaintainSchema, MaintainTable
from loom.etl.maintenance._ops import (
    CheckpointSpec,
    CleanLogSpec,
    CompactSpec,
    MaintenanceSpec,
    VacuumSpec,
    ZOrderSpec,
)
from loom.etl.storage._config import StorageConfig, StorageDefaults, TablePathConfig, TableRoute


class TestMaintainTable:
    def test_empty_ref_raises(self) -> None:
        with pytest.raises(ValueError, match="table_ref"):
            MaintainTable("")

    def test_vacuum_defaults_dry_run_true(self) -> None:
        spec = MaintainTable("raw.events").vacuum()._to_spec()
        assert spec.ops == (VacuumSpec(retention_hours=None, dry_run=True),)

    def test_vacuum_explicit_params(self) -> None:
        spec = MaintainTable("raw.events").vacuum(retention_hours=48, dry_run=False)._to_spec()
        assert spec.ops == (VacuumSpec(retention_hours=48, dry_run=False),)

    def test_vacuum_full(self) -> None:
        spec = MaintainTable("raw.events").vacuum(dry_run=False, full=True)._to_spec()
        assert spec.ops == (VacuumSpec(dry_run=False, full=True),)

    def test_compact_default(self) -> None:
        spec = MaintainTable("raw.events").compact()._to_spec()
        assert spec.ops == (CompactSpec(target_size=None),)

    def test_compact_with_target_size(self) -> None:
        spec = MaintainTable("raw.events").compact(target_size=128 * 1024 * 1024)._to_spec()
        assert spec.ops == (CompactSpec(target_size=128 * 1024 * 1024),)

    def test_z_order_by(self) -> None:
        spec = MaintainTable("raw.events").z_order_by("date", "id")._to_spec()
        assert spec.ops == (ZOrderSpec(columns=["date", "id"]),)

    @pytest.mark.parametrize("builder", [MaintainTable("raw.events"), MaintainSchema("raw")])
    def test_z_order_without_columns_raises(self, builder: MaintainTable | MaintainSchema) -> None:
        with pytest.raises(InvalidValue, match="at least one column"):
            builder.z_order_by()

    @pytest.mark.parametrize("columns", [[], ["date"]])
    @pytest.mark.parametrize("builder", [MaintainTable("raw.events"), MaintainSchema("raw")])
    def test_z_order_with_a_list_raises(
        self, builder: MaintainTable | MaintainSchema, columns: list[str]
    ) -> None:
        with pytest.raises(InvalidType, match="column names as strings"):
            builder.z_order_by(columns)  # type: ignore[arg-type]

    @pytest.mark.parametrize(
        "call",
        [
            lambda table: table.vacuum(168),
            lambda table: table.compact(128),
            lambda table: table.z_order_by("date", 128),
        ],
    )
    def test_options_are_refused_by_position(self, call: Callable[[MaintainTable], object]) -> None:
        with pytest.raises((TypeError, InvalidType)):
            call(MaintainTable("raw.events"))

    def test_compact_and_z_order_mutually_exclusive(self) -> None:
        builder = MaintainTable("raw.events").compact().z_order_by("date")
        with pytest.raises(InvalidValue, match="mutually exclusive"):
            builder._to_spec()

    def test_chain_vacuum_and_compact(self) -> None:
        spec = (
            MaintainTable("raw.events")
            .vacuum(retention_hours=168, dry_run=False)
            .compact()
            ._to_spec()
        )
        assert spec.ops == (
            VacuumSpec(retention_hours=168, dry_run=False),
            CompactSpec(),
        )

    def test_checkpoint_and_clean_log_run_in_declared_order_after_the_commits(self) -> None:
        spec = MaintainTable("raw.events").vacuum().compact().checkpoint().clean_log()._to_spec()

        assert spec.ops == (VacuumSpec(), CompactSpec(), CheckpointSpec(), CleanLogSpec())

    def test_clean_log_before_checkpoint_raises(self) -> None:
        builder = MaintainTable("raw.events").clean_log().checkpoint()

        with pytest.raises(InvalidValue, match=r"MaintainTable\('raw.events'\): clean_log\(\)"):
            builder._to_spec()

    def test_clean_log_without_checkpoint_relies_on_an_earlier_one(self) -> None:
        spec = MaintainTable("raw.events").vacuum().clean_log()._to_spec()

        assert spec.ops == (VacuumSpec(), CleanLogSpec())

    def test_table_ref_preserved(self) -> None:
        spec = MaintainTable("staging.events").vacuum()._to_spec()
        assert spec.table_ref == "staging.events"

    def test_repr(self) -> None:
        assert repr(MaintainTable("raw.events")) == "MaintainTable('raw.events')"


class TestMaintainSchema:
    def test_empty_prefix_raises(self) -> None:
        with pytest.raises(ValueError, match="schema_prefix"):
            MaintainSchema("")

    def test_expand_matches_prefix(self) -> None:
        config = StorageConfig(
            defaults=StorageDefaults(table_path=TablePathConfig(uri=Dsn("/lake/"))),
            tables=(
                TableRoute(name="raw.events", path=TablePathConfig(uri=Dsn("/lake/raw/events"))),
                TableRoute(
                    name="raw.snapshots", path=TablePathConfig(uri=Dsn("/lake/raw/snapshots"))
                ),
                TableRoute(
                    name="staging.events", path=TablePathConfig(uri=Dsn("/lake/staging/events"))
                ),
            ),
        )
        specs = MaintainSchema("raw").vacuum()._expand(config)
        refs = [s.table_ref for s in specs]
        assert refs == ["raw.events", "raw.snapshots"]

    def test_expand_no_match_returns_empty(self) -> None:
        config = StorageConfig(
            defaults=StorageDefaults(table_path=TablePathConfig(uri=Dsn("/lake/"))),
            tables=(
                TableRoute(
                    name="staging.events", path=TablePathConfig(uri=Dsn("/lake/staging/events"))
                ),
            ),
        )
        specs = MaintainSchema("raw").vacuum()._expand(config)
        assert specs == []

    def test_expand_propagates_ops(self) -> None:
        config = StorageConfig(
            defaults=StorageDefaults(table_path=TablePathConfig(uri=Dsn("/lake/"))),
            tables=(
                TableRoute(name="raw.events", path=TablePathConfig(uri=Dsn("/lake/raw/events"))),
            ),
        )
        specs = (
            MaintainSchema("raw")
            .vacuum(retention_hours=72, dry_run=False)
            .compact()
            ._expand(config)
        )
        assert len(specs) == 1
        assert specs[0].ops == (
            VacuumSpec(retention_hours=72, dry_run=False),
            CompactSpec(),
        )

    def test_expand_propagates_checkpoint_and_clean_log(self) -> None:
        config = StorageConfig(
            defaults=StorageDefaults(table_path=TablePathConfig(uri=Dsn("/lake/"))),
            tables=(
                TableRoute(name="raw.events", path=TablePathConfig(uri=Dsn("/lake/raw/events"))),
            ),
        )

        (spec,) = MaintainSchema("raw").vacuum().checkpoint().clean_log()._expand(config)

        assert spec.ops == (VacuumSpec(), CheckpointSpec(), CleanLogSpec())

    def test_expand_propagates_full_vacuum(self) -> None:
        config = StorageConfig(
            defaults=StorageDefaults(table_path=TablePathConfig(uri=Dsn("/lake/"))),
            tables=(
                TableRoute(name="raw.events", path=TablePathConfig(uri=Dsn("/lake/raw/events"))),
            ),
        )
        specs = MaintainSchema("raw").vacuum(dry_run=False, full=True)._expand(config)
        assert specs[0].ops == (VacuumSpec(dry_run=False, full=True),)

    def test_compact_and_z_order_mutually_exclusive(self) -> None:
        config = StorageConfig(
            defaults=StorageDefaults(table_path=TablePathConfig(uri=Dsn("/lake/"))),
            tables=(
                TableRoute(name="raw.events", path=TablePathConfig(uri=Dsn("/lake/raw/events"))),
            ),
        )
        builder = MaintainSchema("raw").compact().z_order_by("date")
        with pytest.raises(InvalidValue, match="mutually exclusive"):
            builder._expand(config)

    def test_clean_log_before_checkpoint_raises_even_with_no_matching_table(self) -> None:
        config = StorageConfig(
            defaults=StorageDefaults(table_path=TablePathConfig(uri=Dsn("/lake/"))),
        )
        builder = MaintainSchema("raw").clean_log().checkpoint()

        with pytest.raises(InvalidValue, match=r"MaintainSchema\('raw'\): clean_log\(\)"):
            builder._expand(config)

    def test_repr(self) -> None:
        assert repr(MaintainSchema("raw")) == "MaintainSchema('raw')"


class TestMaintenanceSpec:
    def test_clean_log_before_checkpoint_raises_on_a_spec_built_directly(self) -> None:
        ops = (CleanLogSpec(), CheckpointSpec())

        with pytest.raises(InvalidValue, match=r"MaintenanceSpec\('raw.events'\): clean_log\(\)"):
            MaintenanceSpec("raw.events", ops)

    def test_compact_and_z_order_raise_on_a_spec_built_directly(self) -> None:
        ops = (CompactSpec(), ZOrderSpec(columns=["day"]))

        with pytest.raises(InvalidValue, match="mutually exclusive"):
            MaintenanceSpec("raw.events", ops)
