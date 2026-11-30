"""Partial replaces and partitioned MERGEs, the same on every engine."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime

import pytest

from loom.etl import col
from loom.etl.declarative.expr._params import params as p
from loom.etl.declarative.target import IntoTable
from loom.etl.event import EtlEvent, EtlKey
from loom.etl.schema import LoomDtype
from tests.helpers.loggers import CapturedLog
from tests.unit.etl.engines.doubles import ModelEngine

_KEYED = "staging.keyed"
_INTS = {"k": LoomDtype.INT64, "v": LoomDtype.INT64}
_MERGED = {"id": LoomDtype.INT64, "k": LoomDtype.INT64, "v": LoomDtype.INT64}

_BY = IntoTable(_KEYED).replace_by("k")
_BY_STREAMING = IntoTable(_KEYED).replace_by("k", streaming=True)
_PARTITIONS = IntoTable(_KEYED).replace_partitions("k")
_PARTITIONS_STREAMING = IntoTable(_KEYED).replace_partitions("k", streaming=True)
_VALUES = IntoTable(_KEYED).replace_partitions(values={"k": p.key})
_WHERE = IntoTable(_KEYED).replace_where(col("k") == p.key)


@dataclass(frozen=True)
class _KeyParams:
    """Run params naming the key a run replaces."""

    key: object


class TestPartialReplace:
    @pytest.mark.parametrize(
        ("declared", "partition_by", "dtype", "keys"),
        [
            pytest.param(_BY, (), LoomDtype.INT64, (2023, 2024), id="by-int"),
            pytest.param(_BY, (), LoomDtype.UTF8, ("eu", "us"), id="by-str"),
            pytest.param(_BY, (), LoomDtype.BOOLEAN, (False, True), id="by-bool"),
            pytest.param(
                _BY, (), LoomDtype.DATE, (date(2024, 1, 1), date(2024, 1, 2)), id="by-date"
            ),
            pytest.param(
                _BY,
                (),
                LoomDtype.DATETIME,
                (datetime(2024, 1, 1, 10, 0), datetime(2024, 1, 1, 11, 30, 15, 123456)),
                id="by-timestamp",
            ),
            pytest.param(_BY, (), LoomDtype.INT64, (2023, None), id="by-null"),
            pytest.param(_BY_STREAMING, (), LoomDtype.INT64, (2023, None), id="by-streaming"),
            pytest.param(_PARTITIONS, ("k",), LoomDtype.INT64, (2023, 2024), id="partitions"),
            pytest.param(
                _PARTITIONS,
                ("k",),
                LoomDtype.DATE,
                (date(2024, 1, 1), date(2024, 1, 2)),
                id="partitions-date",
            ),
            pytest.param(_PARTITIONS, ("k",), LoomDtype.INT64, (2023, None), id="partitions-null"),
            pytest.param(_VALUES, ("k",), LoomDtype.INT64, (2023, 2024), id="values"),
            pytest.param(_VALUES, ("k",), LoomDtype.INT64, (2023, None), id="values-null"),
            pytest.param(_WHERE, (), LoomDtype.INT64, (2023, 2024), id="where"),
        ],
    )
    def test_a_partial_replace_overwrites_only_the_matching_rows(
        self,
        engine: ModelEngine,
        declared: IntoTable,
        partition_by: tuple[str, ...],
        dtype: LoomDtype,
        keys: tuple[object, object],
    ) -> None:
        kept, replaced = keys
        schema = {"k": dtype, "v": LoomDtype.INT64}
        engine.seed(_KEYED, {"k": [kept, replaced], "v": [10, 20]}, schema, partition_by)
        frame = engine.frame({"k": [replaced], "v": [99]}, schema)

        engine.writer.write(frame, declared._to_spec(), _KeyParams(replaced))

        assert sorted(row["v"] for row in engine.stored(_KEYED)) == [10, 99]

    @pytest.mark.parametrize(
        ("declared", "partition_columns"),
        [
            pytest.param(_PARTITIONS, ["k"], id="partitions"),
            pytest.param(_VALUES, ["k"], id="values"),
            pytest.param(_BY, [], id="by"),
            pytest.param(_WHERE, [], id="where"),
        ],
    )
    def test_a_first_partial_replace_creates_the_table_partitioned_by_its_physical_partitions(
        self, engine: ModelEngine, declared: IntoTable, partition_columns: list[str]
    ) -> None:
        frame = engine.frame({"k": [2024], "v": [99]}, _INTS)

        engine.writer.write(frame, declared._to_spec(), _KeyParams(2024))

        assert engine.partition_columns(_KEYED) == partition_columns

    @pytest.mark.parametrize(
        "declared",
        [
            pytest.param(_PARTITIONS, id="partitions"),
            pytest.param(_PARTITIONS_STREAMING, id="partitions-streaming"),
            pytest.param(_VALUES, id="values"),
        ],
    )
    def test_a_partition_replace_refuses_an_unpartitioned_table(
        self, engine: ModelEngine, declared: IntoTable
    ) -> None:
        engine.seed(_KEYED, {"k": [2023, 2024], "v": [10, 20]}, _INTS)
        frame = engine.frame({"k": [2024], "v": [99]}, _INTS)

        with pytest.raises(ValueError, match="partitioned by nothing but the write asked"):
            engine.writer.write(frame, declared._to_spec(), _KeyParams(2024))


class TestPartitionedMerge:
    def test_a_second_upsert_updates_the_row_of_a_null_partition(self, engine: ModelEngine) -> None:
        spec = IntoTable(_KEYED).upsert(keys=("id",), partitions=("k",))._to_spec()
        engine.writer.write(engine.frame({"id": [1], "k": [None], "v": [10]}, _MERGED), spec, None)

        engine.writer.write(engine.frame({"id": [1], "k": [None], "v": [99]}, _MERGED), spec, None)

        assert engine.stored(_KEYED) == [{"id": 1, "k": None, "v": 99}]

    def test_a_merge_without_partitions_warns_that_it_cannot_prune(
        self, engine: ModelEngine, caplog: pytest.LogCaptureFixture
    ) -> None:
        engine.seed(_KEYED, {"id": [1], "k": [2024], "v": [10]}, _MERGED)
        spec = IntoTable(_KEYED).upsert(keys=("id",))._to_spec()

        engine.writer.write(engine.frame({"id": [1], "k": [2024], "v": [99]}, _MERGED), spec, None)

        assert CapturedLog(caplog).named(EtlEvent.MERGE_PARTITIONS_UNDECLARED)

    def test_a_partitioned_merge_counts_the_distinct_partitions_of_its_source(
        self, engine: ModelEngine, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level("DEBUG")
        engine.seed(_KEYED, {"id": [1], "k": [2024], "v": [10]}, _MERGED, ("k",))
        spec = IntoTable(_KEYED).upsert(keys=("id",), partitions=("k",))._to_spec()
        frame = engine.frame({"id": [1, 2, 3], "k": [2024, 2024, 2025], "v": [7, 8, 9]}, _MERGED)

        engine.writer.write(frame, spec, None)

        [fields] = CapturedLog(caplog).named(EtlEvent.MERGE_PARTITIONS_FOUND)
        assert fields[EtlKey.PARTITIONS] == 2
