from __future__ import annotations

import datetime as dt

import pytest
from alembic.autogenerate import render_python_code
from alembic.operations import ops

from loom.core.config import ConfigError
from loom.core.errors import InvalidValue
from loom.core.model import BaseModel, ColumnFieldSpec, Privilege, RowScoped
from loom.core.model.types import DateTime, String, Text
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.migrations.hook import scope_protection_hook
from loom.stores.sqlalchemy.migrations.operations import (
    DetachRangePartitionsOp,
    DropPartitionsOp,
    EnsureRangePartitionsOp,
    OpenHatchOp,
    ProtectScopedTableOp,
    UnprotectScopedTableOp,
)
from tests.unit.core.repository.sqlalchemy.migrations.conftest import StoreBuilder


class Event(BaseModel, RowScoped):
    __tablename__ = "events"
    __scope_privileges__ = frozenset({Privilege.SELECT})
    __partition_by__ = ("RANGE", "at")
    owner_id: str = ColumnFieldSpec.scoped(String(36), primary_key=True, scope="owner")
    at: dt.datetime = ColumnFieldSpec.column(DateTime(), primary_key=True)
    kind: str = ColumnFieldSpec.column(Text)


@pytest.fixture
def application(build_store: StoreBuilder) -> StoreSchema:
    return build_store(Event, scope_sources={"owner": "identity.subject"})


def _rewritten(
    application: StoreSchema,
    upgrade: list[ops.MigrateOperation],
    downgrade: list[ops.MigrateOperation],
) -> ops.MigrationScript:
    script = ops.MigrationScript(
        "abc123", ops.UpgradeOps(upgrade), ops.DowngradeOps(downgrade), message="t"
    )
    scope_protection_hook(application)(None, ("head",), [script])
    return script


def _kinds(operations: list[ops.MigrateOperation]) -> list[type]:
    return [type(op) for op in operations]


class TestPartitionOperations:
    @pytest.mark.parametrize(
        "operation", [EnsureRangePartitionsOp, DetachRangePartitionsOp], ids=["ensure", "detach"]
    )
    def test_interval_has_an_enum_repr_and_string_equality(self, operation: type) -> None:
        interval = operation("events", "2026-01-01", "2026-01-02", "day").interval
        assert (repr(interval), interval) == ("<PartitionInterval.DAY: 'day'>", "day")

    def test_creating_a_partitioned_table_renders_its_partitioning_under_the_hatch(
        self, application: StoreSchema
    ) -> None:
        table = application.metadata.tables["events"]

        script = _rewritten(
            application, [ops.CreateTableOp.from_table(table)], [ops.DropTableOp.from_table(table)]
        )

        assert _kinds(script.upgrade_ops.ops) == [
            OpenHatchOp,
            ops.CreateTableOp,
            ProtectScopedTableOp,
        ]
        assert "postgresql_partition_by='RANGE (at)'" in render_python_code(script.upgrade_ops)

    def test_dropping_a_partitioned_table_drops_its_partitions_through_the_guard_first(
        self, application: StoreSchema
    ) -> None:
        table = application.metadata.tables["events"]

        script = _rewritten(
            application, [ops.CreateTableOp.from_table(table)], [ops.DropTableOp.from_table(table)]
        )

        assert _kinds(script.downgrade_ops.ops) == [
            OpenHatchOp,
            DropPartitionsOp,
            UnprotectScopedTableOp,
            ops.DropTableOp,
        ]
        code = render_python_code(script.downgrade_ops)
        assert "op.drop_partitions('events')" in code

    def test_partition_operations_render_as_loom_operations(self) -> None:
        upgrade = ops.UpgradeOps(
            [
                EnsureRangePartitionsOp("events", dt.date(2026, 1, 1), "2027-01-01"),
                DetachRangePartitionsOp("events", "2025-01-01", "2025-02-01", "month", drop=True),
            ]
        )

        code = render_python_code(upgrade)

        assert (
            "op.ensure_range_partitions('events', '2026-01-01', '2027-01-01', interval='month')"
            in code
        )
        assert (
            "op.detach_range_partitions('events', '2025-01-01', '2025-02-01', interval='month', "
            "drop=True)" in code
        )
        assert "op.execute" not in code

    def test_ensuring_partitions_has_no_reverse_because_it_cannot_tell_which_it_created(
        self,
    ) -> None:
        ensure = EnsureRangePartitionsOp("events", "2026-01-01", "2026-03-01", "day")

        with pytest.raises(ConfigError, match=r"op\.detach_range_partitions\('events'"):
            ensure.reverse()

    @pytest.mark.parametrize(
        "operation", [EnsureRangePartitionsOp, DetachRangePartitionsOp], ids=["ensure", "detach"]
    )
    @pytest.mark.parametrize("interval", ["week", []], ids=["unknown", "unhashable"])
    def test_an_invalid_interval_is_refused_when_the_operation_is_built(
        self, operation: type[EnsureRangePartitionsOp | DetachRangePartitionsOp], interval: object
    ) -> None:
        message = r"^interval is not one of \('day', 'month', 'year'\)$"
        with pytest.raises(InvalidValue, match=message) as refused:
            operation("events", "2026-01-01", "2026-03-01", interval)  # type: ignore[arg-type]
        assert type(refused.value) is InvalidValue
