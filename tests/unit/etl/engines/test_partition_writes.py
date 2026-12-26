"""Partial replaces and partitioned MERGEs: what every engine does alike, and the policy logs."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime
from operator import itemgetter

import pytest

from loom.core.errors import InvalidValue
from loom.etl.declarative.expr import col
from loom.etl.declarative.expr._params import params as p
from loom.etl.declarative.source import FromTable
from loom.etl.declarative.target import IntoHistory, IntoTable
from loom.etl.event import ETLEvent, ETLKey
from loom.etl.schema import LoomDtype
from tests.helpers.loggers import CapturedLog
from tests.unit.etl.engines.conftest import VisitColumns
from tests.unit.etl.engines.doubles import ModelEngine, PolarsEngine, RunDateParams
from tests.unit.etl.models import Visit

_KEYED = "staging.keyed"
_INTS = {"k": LoomDtype.INT64, "v": LoomDtype.INT64}
_MERGED = {"id": LoomDtype.INT64, "k": LoomDtype.INT64, "v": LoomDtype.INT64}
_TEXT_KEYED = _MERGED | {"k": LoomDtype.UTF8}

_BY = IntoTable(_KEYED).replace_by("k")
_BY_STREAMING = IntoTable(_KEYED).replace_by("k", streaming=True)
_PARTITIONS = IntoTable(_KEYED).replace_partitions("k")
_UPSERT = IntoTable(_KEYED).upsert(keys=("id",))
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
        spec = declared._to_spec()
        params = _KeyParams(2024)

        with pytest.raises(ValueError, match="partitioned by nothing but the write asked"):
            engine.writer.write(frame, spec, params)

    @pytest.mark.parametrize(
        "declared",
        [
            pytest.param(_BY, id="by"),
            pytest.param(_VALUES, id="values"),
            pytest.param(_WHERE, id="where"),
            pytest.param(IntoTable(_KEYED).upsert(keys=("id",), partitions=("k",)), id="upsert"),
        ],
    )
    @pytest.mark.parametrize(
        ("replaced", "stored"),
        [
            pytest.param("O'Brien", [99, 20, 30, 40], id="apostrophe"),
            pytest.param("a\\b", [10, 20, 99, 40], id="backslash"),
            pytest.param("${x}", [10, 20, 30, 99], id="variable"),
        ],
    )
    def test_a_partition_is_matched_by_the_exact_text_of_its_value(
        self, engine: ModelEngine, declared: IntoTable, replaced: str, stored: list[int]
    ) -> None:
        keys = ["O'Brien", "OBrien", "a\\b", "${x}"]
        seeded = {"id": [1, 2, 3, 4], "k": keys, "v": [10, 20, 30, 40]}
        engine.seed(_KEYED, seeded, _TEXT_KEYED, ("k",))
        row = {"id": [keys.index(replaced) + 1], "k": [replaced], "v": [99]}

        engine.writer.write(
            engine.frame(row, _TEXT_KEYED), declared._to_spec(), _KeyParams(replaced)
        )

        rows = sorted(engine.stored(_KEYED), key=itemgetter("id"))
        assert [(r["k"], r["v"]) for r in rows] == list(zip(keys, stored, strict=True))

    @pytest.mark.parametrize("column", ["1", "Season", 'q"x'])
    @pytest.mark.parametrize(
        "declare",
        [
            pytest.param(lambda name: IntoTable(_KEYED).replace_partitions(name), id="partitions"),
            pytest.param(
                lambda name: IntoTable(_KEYED).replace_partitions(values={name: p.key}),
                id="values",
            ),
            pytest.param(
                lambda name: IntoTable(_KEYED).replace_where(col(name) == p.key), id="where"
            ),
            pytest.param(
                lambda name: IntoTable(_KEYED).upsert(keys=("id",), partitions=(name,)),
                id="upsert",
            ),
        ],
    )
    def test_a_partition_column_is_named_exactly(
        self, engine: ModelEngine, declare: Callable[[str], IntoTable], column: str
    ) -> None:
        value = f"{column}_v"
        schema = {"id": LoomDtype.INT64, column: LoomDtype.INT64, value: LoomDtype.INT64}
        seeded = {"id": [1, 2], column: [1, 2], value: [10, 20]}
        engine.seed(_KEYED, seeded, schema, (column,))
        frame = engine.frame({"id": [1, 3], column: [1, 1], value: [99, 30]}, schema)

        engine.writer.write(frame, declare(column)._to_spec(), _KeyParams(1))

        rows = sorted(engine.stored(_KEYED), key=itemgetter("id"))
        assert [(r[column], r[value]) for r in rows] == [(1, 99), (2, 20), (1, 30)]

    @pytest.mark.parametrize(
        "key", ["O'Brien", "a\\b", "${x}"], ids=["apostrophe", "backslash", "variable"]
    )
    def test_a_read_filter_matches_the_exact_text_of_its_value(
        self, engine: ModelEngine, key: str
    ) -> None:
        engine.seed(_KEYED, {"k": ["O'Brien", "OBrien", "a\\b", "${x}"]}, {"k": LoomDtype.UTF8})
        source = FromTable(_KEYED).where(col("k") == p.key)._to_spec("keyed")

        frame = engine.reader.read(source, _KeyParams(key))

        assert engine.rows(frame) == [{"k": key}]

    def test_a_streaming_replace_by_two_columns_replaces_only_their_combinations(
        self, engine: ModelEngine
    ) -> None:
        schema = {"k": LoomDtype.INT64, "j": LoomDtype.INT64, "v": LoomDtype.INT64}
        seed = {"k": [2025, 2026, 2026, 2026], "j": [1, 1, 2, 3], "v": [10, 20, 30, 40]}
        engine.seed(_KEYED, seed, schema)
        frame = engine.frame({"k": [2026, 2026], "j": [1, 2], "v": [99, 98]}, schema)
        spec = IntoTable(_KEYED).replace_by("k", "j", streaming=True)._to_spec()

        engine.writer.write(frame, spec, None)

        assert sorted(row["v"] for row in engine.stored(_KEYED)) == [10, 40, 98, 99]

    @pytest.mark.parametrize(
        ("declared", "mode"),
        [
            pytest.param(_BY, "replace_by", id="by"),
            pytest.param(_BY_STREAMING, "replace_by", id="by-streaming"),
            pytest.param(_PARTITIONS, "replace_partitions", id="partitions"),
            pytest.param(_VALUES, "replace_partitions", id="values"),
            pytest.param(_WHERE, "replace_where", id="where"),
        ],
    )
    def test_a_partial_replace_logs_the_method_that_declares_it(
        self,
        engine: ModelEngine,
        caplog: pytest.LogCaptureFixture,
        declared: IntoTable,
        mode: str,
    ) -> None:
        engine.seed(_KEYED, {"k": [2024], "v": [1]}, _INTS, ("k",))

        engine.writer.write(
            engine.frame({"k": [2024], "v": [2]}, _INTS), declared._to_spec(), _KeyParams(2024)
        )

        [fields] = CapturedLog(caplog).named(ETLEvent.DELTA_WRITE_STARTED)
        assert fields[ETLKey.MODE] == mode


_VISIT = "sales.visit"
_VISIT_SCHEMA = {
    "visit_id": LoomDtype.UTF8,
    "year": LoomDtype.INT64,
    "region": LoomDtype.UTF8,
    "valid_from": LoomDtype.DATE,
    "valid_to": LoomDtype.DATE,
}
_RUN = RunDateParams(date(2026, 1, 5))
_HISTORY = IntoHistory(Visit, keys=("visit_id",), effective_date=p.run_date)
_CREATING_MODES = {
    "append": IntoTable(Visit).append(),
    "replace": IntoTable(Visit).replace(),
    "replace-by": IntoTable(Visit).replace_by("visit_id"),
    "replace-by-streaming": IntoTable(Visit).replace_by("visit_id", streaming=True),
    "partitions": IntoTable(Visit).replace_partitions(),
    "some-partitions": IntoTable(Visit).replace_partitions("year"),
    "values": IntoTable(Visit).replace_partitions(values={"year": p.run_date.year}),
    "where": IntoTable(Visit).replace_where(col("year") == p.run_date.year),
    "upsert": IntoTable(Visit).upsert(),
    "upsert-other-partitions": IntoTable(Visit).upsert(partitions=("year",)),
    "historify": _HISTORY,
}
_EXISTING_TABLE_MODES = _CREATING_MODES | {"update": IntoTable(Visit).update()}


class TestModelPartitions:
    @pytest.mark.parametrize("target", _CREATING_MODES.values(), ids=list(_CREATING_MODES))
    def test_a_missing_table_is_created_with_the_partitions_of_the_model(
        self, engine: ModelEngine, visits: VisitColumns, target: IntoTable | IntoHistory
    ) -> None:
        frame = engine.frame(visits(("a", 2026, "eu")), _VISIT_SCHEMA)

        engine.writer.write(frame, target._to_spec(), _RUN)

        assert engine.partition_columns(_VISIT) == ["year", "region"]

    def test_an_upsert_with_a_delete_flag_creates_the_model_partitions(
        self, polars_engine: PolarsEngine, visits: VisitColumns
    ) -> None:
        target = IntoTable(Visit).upsert(delete_flag="void")
        schema = _VISIT_SCHEMA | {"void": LoomDtype.BOOLEAN}
        frame = polars_engine.frame(visits(("a", 2026, "eu")) | {"void": [False]}, schema)

        polars_engine.writer.write(frame, target._to_spec(), None)

        assert polars_engine.partition_columns(_VISIT) == ["year", "region"]

    @pytest.mark.parametrize(
        "target", _EXISTING_TABLE_MODES.values(), ids=list(_EXISTING_TABLE_MODES)
    )
    def test_a_table_partitioned_by_other_columns_is_refused_and_keeps_its_rows(
        self, engine: ModelEngine, visits: VisitColumns, target: IntoTable | IntoHistory
    ) -> None:
        engine.seed(_VISIT, visits(("a", 2025, "us")), _VISIT_SCHEMA, ("region",))
        frame = engine.frame(visits(("b", 2026, "eu")), _VISIT_SCHEMA)
        spec = target._to_spec()

        with pytest.raises(
            InvalidValue,
            match=r"sales.visit: .*by \['region'\] .*\['year', 'region'\]\. Recreate",
        ):
            engine.writer.write(frame, spec, _RUN)

        assert [row["visit_id"] for row in engine.stored(_VISIT)] == ["a"]

    @pytest.mark.parametrize(
        "target",
        [
            pytest.param(IntoTable(Visit).upsert(), id="upsert"),
            pytest.param(IntoTable(Visit).update(), id="update"),
        ],
    )
    def test_a_merge_moves_a_row_to_another_partition(
        self, engine: ModelEngine, visits: VisitColumns, target: IntoTable
    ) -> None:
        engine.seed(_VISIT, visits(("a", 2026, "us")), _VISIT_SCHEMA, ("year", "region"))
        frame = engine.frame(visits(("a", 2026, "eu")), _VISIT_SCHEMA)

        engine.writer.write(frame, target._to_spec(), None)

        assert [(row["visit_id"], row["region"]) for row in engine.stored(_VISIT)] == [("a", "eu")]

    def test_the_order_of_the_stored_partitions_is_irrelevant(
        self, engine: ModelEngine, visits: VisitColumns
    ) -> None:
        engine.seed(_VISIT, visits(("a", 2025, "us")), _VISIT_SCHEMA, ("region", "year"))
        frame = engine.frame(visits(("b", 2026, "eu")), _VISIT_SCHEMA)

        engine.writer.write(frame, IntoTable(Visit).append()._to_spec(), None)

        assert sorted(row["visit_id"] for row in engine.stored(_VISIT)) == ["a", "b"]

    def test_the_model_partitions_replace_only_the_partitions_of_the_batch(
        self, engine: ModelEngine, visits: VisitColumns
    ) -> None:
        seeded = visits(("a", 2025, "eu"), ("b", 2026, "eu"), ("c", 2026, "us"))
        engine.seed(_VISIT, seeded, _VISIT_SCHEMA, ("year", "region"))
        frame = engine.frame(visits(("d", 2026, "eu")), _VISIT_SCHEMA)

        engine.writer.write(frame, IntoTable(Visit).replace_partitions()._to_spec(), None)

        assert sorted(row["visit_id"] for row in engine.stored(_VISIT)) == ["a", "c", "d"]


class TestPartitionedMerge:
    def test_a_second_upsert_updates_the_row_of_a_null_partition(self, engine: ModelEngine) -> None:
        spec = IntoTable(_KEYED).upsert(keys=("id",), partitions=("k",))._to_spec()
        engine.writer.write(engine.frame({"id": [1], "k": [None], "v": [10]}, _MERGED), spec, None)

        engine.writer.write(engine.frame({"id": [1], "k": [None], "v": [99]}, _MERGED), spec, None)

        assert engine.stored(_KEYED) == [{"id": 1, "k": None, "v": 99}]

    @pytest.mark.parametrize(
        ("target", "carried", "expected"),
        [
            pytest.param(_UPSERT, ("id", "k"), [(1, 7, 10), (2, 7, None)], id="upsert"),
            pytest.param(_UPSERT, ("id",), [(1, 5, 10), (2, None, None)], id="upsert-only-keys"),
            pytest.param(
                IntoTable(_KEYED).update(keys=("id",)), ("id", "k"), [(1, 7, 10)], id="update"
            ),
        ],
    )
    def test_a_column_the_frame_lacks_keeps_its_stored_value(
        self,
        engine: ModelEngine,
        target: IntoTable,
        carried: tuple[str, ...],
        expected: list[tuple[int | None, ...]],
    ) -> None:
        engine.seed(_KEYED, {"id": [1], "k": [5], "v": [10]}, _MERGED)
        batch = {"id": [1, 2], "k": [7, 7]}
        frame = engine.frame({name: batch[name] for name in carried})

        engine.writer.write(frame, target._to_spec(), None)

        stored = sorted(engine.stored(_KEYED), key=itemgetter("id"))
        assert [(row["id"], row["k"], row["v"]) for row in stored] == expected

    def test_a_merge_without_partitions_warns_that_it_cannot_prune(
        self, polars_engine: PolarsEngine, caplog: pytest.LogCaptureFixture
    ) -> None:
        polars_engine.seed(_KEYED, {"id": [1], "k": [2024], "v": [10]}, _MERGED)
        spec = IntoTable(_KEYED).upsert(keys=("id",))._to_spec()
        frame = polars_engine.frame({"id": [1], "k": [2024], "v": [99]}, _MERGED)

        polars_engine.writer.write(frame, spec, None)

        assert CapturedLog(caplog).named(ETLEvent.MERGE_PARTITIONS_UNDECLARED)

    def test_a_partitioned_merge_counts_the_distinct_partitions_of_its_source(
        self, polars_engine: PolarsEngine, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level("DEBUG")
        polars_engine.seed(_KEYED, {"id": [1], "k": [2024], "v": [10]}, _MERGED, ("k",))
        spec = IntoTable(_KEYED).upsert(keys=("id",), partitions=("k",))._to_spec()
        rows = {"id": [1, 2, 3], "k": [2024, 2024, 2025], "v": [7, 8, 9]}

        polars_engine.writer.write(polars_engine.frame(rows, _MERGED), spec, None)

        [fields] = CapturedLog(caplog).named(ETLEvent.MERGE_PARTITIONS_FOUND)
        assert fields[ETLKey.PARTITIONS] == 2
