from __future__ import annotations

import datetime as dt
from collections.abc import Awaitable, Callable

import pytest
from sqlalchemy import MetaData

from loom.core.errors import InvalidValue
from loom.core.model.scoped import ScopedTable, ScopedTables
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.rls import PartitionRun
from loom.testing import make


class TestRangePartitions:
    @pytest.mark.parametrize(
        "operation",
        [PartitionRun.ensure_range_partitions, PartitionRun.detach_range_partitions],
        ids=["ensure", "detach"],
    )
    async def test_refuses_an_unhashable_interval_before_connecting(
        self, operation: Callable[..., Awaitable[tuple[str, ...]]]
    ) -> None:
        table = make(ScopedTable, name="events", partition_by="at")
        scoped = make(ScopedTables, tables=(table,))
        store = make(StoreSchema, models=(), scoped=scoped, metadata=MetaData(), bootstrap=None)
        with pytest.raises(InvalidValue, match="interval is not one of"):
            await operation(
                "invalid-url",
                store,
                "events",
                dt.date(2026, 1, 1),
                dt.date(2026, 2, 1),
                interval=[],
            )
