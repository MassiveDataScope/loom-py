"""When a Spark write reads the Delta detail of its table: once, only to check partitions."""

from __future__ import annotations

from datetime import date
from typing import Any

import pytest
from delta.tables import DeltaTable

from loom.core.model import BaseModel
from loom.etl.declarative.expr import col
from loom.etl.declarative.expr._params import params as p
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.target import IntoTable, TargetSpec
from loom.etl.schema import LoomDtype
from tests.unit.etl.doubles import RunDateETLParams
from tests.unit.etl.engines.doubles import SparkEngine

_REF = TableRef("staging.yearly")
_COLUMNS: dict[str, list[Any]] = {"year": [2023, 2024], "v": [10, 20]}
_INTO = IntoTable(_REF)


class Yearly(BaseModel):
    __tablename__ = "staging.yearly"
    __partition_by__ = ("year",)
    year: int
    v: int


class TestPartitionDetail:
    @pytest.mark.parametrize(
        ("spec", "details"),
        [
            (_INTO.replace_where(col("year") == p.run_date.year)._to_spec(), 0),
            (_INTO.replace_partitions(values={"year": p.run_date.year})._to_spec(), 1),
            (IntoTable(Yearly).append()._to_spec(), 1),
            (IntoTable(Yearly).replace_partitions()._to_spec(), 1),
        ],
        ids=["unchecked", "partition_checked", "model_checked", "model_and_partition_checked"],
    )
    def test_only_a_partition_check_reads_the_delta_detail_once(
        self,
        spec: TargetSpec,
        details: int,
        spark_engine: SparkEngine,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        schema = dict.fromkeys(_COLUMNS, LoomDtype.INT64)
        spark_engine.seed(_REF.ref, _COLUMNS, schema, partition_by=("year",))
        reads: list[DeltaTable] = []
        read_detail = DeltaTable.detail

        def _recording_detail(table: DeltaTable) -> Any:
            reads.append(table)
            return read_detail(table)

        monkeypatch.setattr(DeltaTable, "detail", _recording_detail)

        spark_engine.writer.write(
            spark_engine.frame({"year": [2024], "v": [30]}, schema),
            spec,
            RunDateETLParams(run_date=date(2024, 1, 1)),
        )

        assert len(reads) == details
