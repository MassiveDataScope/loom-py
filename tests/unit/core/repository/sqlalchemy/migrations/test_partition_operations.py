from __future__ import annotations

import datetime as dt
from collections.abc import Awaitable, Callable

import pytest
from alembic.autogenerate import render_python_code
from alembic.operations import ops

from loom.core.config import ConfigError
from loom.core.errors import InvalidValue
from loom.core.model import BaseModel, ColumnField, Privilege, RowScoped, ScopedField
from loom.core.model.types import DateTime, String, Text
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.migrations.hook import ScopeProtectionRewriter
from loom.stores.sqlalchemy.migrations.operations import (
    DetachRangePartitionsOp,
    DropPartitionsOp,
    EnsureRangePartitionsOp,
    OpenHatchOp,
    ProtectScopedTableOp,
    UnprotectScopedTableOp,
)
from loom.stores.sqlalchemy.rls import PartitionRun
from loom.testing import make
from tests.unit.core.repository.sqlalchemy.migrations.conftest import StoreBuilder


class _UnhashableText(str):
    __hash__ = None  # type: ignore[assignment]


class Event(BaseModel, RowScoped):
    __tablename__ = "events"
    __scope_privileges__ = frozenset({Privilege.SELECT})
    __partition_by__ = ("RANGE", "at")
    owner_id: str = ScopedField(String(36), primary_key=True, scope="owner")
    at: dt.datetime = ColumnField(DateTime(), primary_key=True)
    kind: str = ColumnField(Text)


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
    ScopeProtectionRewriter(application)(None, ("head",), [script])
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

    def test_partitioned_table_lifecycle_is_guarded(self, application: StoreSchema) -> None:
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
        assert _kinds(script.downgrade_ops.ops) == [
            OpenHatchOp,
            DropPartitionsOp,
            UnprotectScopedTableOp,
            ops.DropTableOp,
        ]
        assert "op.drop_partitions('events')" in render_python_code(script.downgrade_ops)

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

    def test_ensure_requires_a_hand_written_reverse(self) -> None:
        operation = EnsureRangePartitionsOp("events", "2026-01-01", "2026-03-01", "day")
        with pytest.raises(ConfigError, match=r"op\.detach_range_partitions\('events'"):
            operation.reverse()

    @pytest.mark.parametrize(
        "operation", [EnsureRangePartitionsOp, DetachRangePartitionsOp], ids=["ensure", "detach"]
    )
    @pytest.mark.parametrize(
        "interval",
        ["week", [], _UnhashableText("month")],
        ids=["unknown", "unhashable", "unhashable-member-text"],
    )
    def test_an_invalid_interval_is_refused_when_the_operation_is_built(
        self, operation: type[EnsureRangePartitionsOp | DetachRangePartitionsOp], interval: object
    ) -> None:
        message = r"^interval is not one of \('day', 'month', 'year'\)$"
        with pytest.raises(InvalidValue, match=message) as refused:
            operation("events", "2026-01-01", "2026-03-01", interval)  # type: ignore[arg-type]
        assert type(refused.value) is InvalidValue


class TestRangePartitionRefusal:
    @pytest.mark.parametrize(
        "operation",
        [PartitionRun.ensure_range_partitions, PartitionRun.detach_range_partitions],
        ids=["ensure", "detach"],
    )
    async def test_refuses_an_unhashable_interval_before_connecting(
        self, operation: Callable[..., Awaitable[tuple[str, ...]]], application: StoreSchema
    ) -> None:
        store = make(
            StoreSchema,
            models=(),
            metadata=application.metadata,
            scoped=application.scoped,
            bootstrap=None,
        )
        start, end = dt.date(2026, 1, 1), dt.date(2026, 2, 1)
        with pytest.raises(InvalidValue, match="interval is not one of"):
            await operation("invalid-url", store, "events", start, end, interval=[])
