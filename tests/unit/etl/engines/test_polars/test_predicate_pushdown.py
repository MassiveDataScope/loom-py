"""Tests for predicate pushdown — _predicate.py converter and reader integration."""

from __future__ import annotations

from collections.abc import Callable
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from loom.etl import col
from loom.etl.declarative.expr._params import params as p
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.source import FromTable
from loom.etl.engines.polars._predicate import PolarsPredicateDialect
from loom.etl.engines.polars._reader import PolarsSourceReader
from loom.testing import make
from tests.unit.etl.doubles import RunDateETLParams, lake

_PARAMS = make(RunDateETLParams, run_date=date(2024, 3, 15))
_DIALECT = PolarsPredicateDialect(_PARAMS)
_SOURCE = FromTable("raw.facts")


class TestPolarsPredicateDialect:
    def test_eq_col_literal(self) -> None:
        expr = _DIALECT.render(col("year") == 2024)
        df = pl.DataFrame({"year": [2023, 2024, 2025]})
        assert df.filter(expr)["year"].to_list() == [2024]

    def test_ne_col_literal(self) -> None:
        expr = _DIALECT.render(col("year") != 2024)
        df = pl.DataFrame({"year": [2023, 2024, 2025]})
        assert df.filter(expr)["year"].to_list() == [2023, 2025]

    def test_gt_col_literal(self) -> None:
        expr = _DIALECT.render(col("v") > 10)
        df = pl.DataFrame({"v": [5, 10, 15]})
        assert df.filter(expr)["v"].to_list() == [15]

    def test_ge_col_literal(self) -> None:
        expr = _DIALECT.render(col("v") >= 10)
        df = pl.DataFrame({"v": [5, 10, 15]})
        assert df.filter(expr)["v"].to_list() == [10, 15]

    def test_lt_col_literal(self) -> None:
        expr = _DIALECT.render(col("v") < 10)
        df = pl.DataFrame({"v": [5, 10, 15]})
        assert df.filter(expr)["v"].to_list() == [5]

    def test_le_col_literal(self) -> None:
        expr = _DIALECT.render(col("v") <= 10)
        df = pl.DataFrame({"v": [5, 10, 15]})
        assert df.filter(expr)["v"].to_list() == [5, 10]

    def test_and_pred(self) -> None:
        expr = _DIALECT.render((col("year") == 2024) & (col("month") == 3))
        df = pl.DataFrame({"year": [2024, 2024, 2023], "month": [3, 1, 3]})
        assert df.filter(expr).shape[0] == 1

    def test_or_pred(self) -> None:
        expr = _DIALECT.render((col("year") == 2024) | (col("year") == 2023))
        df = pl.DataFrame({"year": [2022, 2023, 2024, 2025]})
        assert df.filter(expr)["year"].to_list() == [2023, 2024]

    def test_not_pred(self) -> None:
        expr = _DIALECT.render(~(col("year") == 2024))
        df = pl.DataFrame({"year": [2023, 2024, 2025]})
        assert df.filter(expr)["year"].to_list() == [2023, 2025]

    def test_isin_pred(self) -> None:
        expr = _DIALECT.render(col("year").isin([2023, 2024]))
        df = pl.DataFrame({"year": [2022, 2023, 2024, 2025]})
        assert df.filter(expr)["year"].to_list() == [2023, 2024]

    def test_param_expr_resolved(self) -> None:
        expr = _DIALECT.render(col("year") == p.run_date.year)
        df = pl.DataFrame({"year": [2023, 2024, 2025]})
        assert df.filter(expr)["year"].to_list() == [2024]

    def test_between_shorthand(self) -> None:
        expr = _DIALECT.render(col("v").between(10, 20))
        df = pl.DataFrame({"v": [5, 10, 15, 20, 25]})
        assert df.filter(expr)["v"].to_list() == [10, 15, 20]

    def test_unsupported_node_raises(self) -> None:
        with pytest.raises(TypeError, match="unsupported node type"):
            _DIALECT.render(object())  # type: ignore[arg-type]


class TestReaderPredicatePushdown:
    def test_reader_applies_eq_predicate(
        self, tmp_path: Path, seed_table: Callable[[str | TableRef, pl.DataFrame], Path]
    ) -> None:
        data = pl.DataFrame({"year": [2023, 2024, 2024], "v": [1, 2, 3]})
        seed_table(_SOURCE.table_ref, data)
        reader = PolarsSourceReader(lake(tmp_path))
        result = reader.read(_SOURCE.where(col("year") == 2024)._to_spec("data"), _PARAMS).collect()
        assert result["year"].to_list() == [2024, 2024]
        assert result["v"].to_list() == [2, 3]

    def test_reader_applies_param_predicate(
        self, tmp_path: Path, seed_table: Callable[[str | TableRef, pl.DataFrame], Path]
    ) -> None:
        data = pl.DataFrame({"year": [2023, 2024, 2025], "v": [10, 20, 30]})
        seed_table(_SOURCE.table_ref, data)
        reader = PolarsSourceReader(lake(tmp_path))
        result = reader.read(
            _SOURCE.where(col("year") == p.run_date.year)._to_spec("data"), _PARAMS
        ).collect()
        assert result["year"].to_list() == [2024]

    def test_reader_applies_compound_predicate(
        self, tmp_path: Path, seed_table: Callable[[str | TableRef, pl.DataFrame], Path]
    ) -> None:
        data = pl.DataFrame({"year": [2024, 2024, 2023], "month": [1, 3, 3], "v": [1, 2, 3]})
        seed_table(_SOURCE.table_ref, data)
        reader = PolarsSourceReader(lake(tmp_path))
        pred = (col("year") == p.run_date.year) & (col("month") == p.run_date.month)
        result = reader.read(_SOURCE.where(pred)._to_spec("data"), _PARAMS).collect()
        assert result["v"].to_list() == [2]

    def test_reader_no_predicate_returns_full_table(
        self, tmp_path: Path, seed_table: Callable[[str | TableRef, pl.DataFrame], Path]
    ) -> None:
        data = pl.DataFrame({"year": [2023, 2024], "v": [1, 2]})
        seed_table(_SOURCE.table_ref, data)
        reader = PolarsSourceReader(lake(tmp_path))
        spec = _SOURCE._to_spec("data")
        result = reader.read(spec, _PARAMS).collect()
        assert result.height == 2
