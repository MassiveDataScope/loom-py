"""Tests for file path template resolution (FromFile/IntoFile ``{field}``)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import msgspec
import polars as pl
import pytest

from loom.etl.declarative._format import Format
from loom.etl.declarative._path_template import PathTemplate
from loom.etl.declarative.source import FileSourceSpec
from loom.etl.declarative.target._file import FileSpec
from loom.etl.engines.polars._reader import PolarsSourceReader
from loom.etl.engines.polars._writer import PolarsTargetWriter
from tests.unit.etl.doubles import lake


class RunDateCountryParams(msgspec.Struct, frozen=True):
    run_date: date
    country: str


PARAMS = RunDateCountryParams(run_date=date(2026, 8, 3), country="es")


class TestPathTemplateFields:
    def test_plain_path_has_no_fields(self) -> None:
        assert PathTemplate("s3://bucket/plain.csv").fields == ()

    def test_named_fields_deduplicated_in_order(self) -> None:
        path = "s3://raw/{country}/{run_date:%Y}/{country}.csv"
        assert PathTemplate(path).fields == ("country", "run_date")

    def test_attribute_access_resolves_to_root_field(self) -> None:
        assert PathTemplate("s3://raw/{run_date.month}/f.csv").fields == ("run_date",)

    def test_positional_placeholder_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="positional"):
            _ = PathTemplate("s3://raw/{}.csv").fields

    def test_escaped_braces_are_not_fields(self) -> None:
        assert PathTemplate("s3://raw/{{literal}}.csv").fields == ()


class TestPathTemplateResolve:
    def test_plain_path_passes_through_without_params(self) -> None:
        assert PathTemplate("s3://bucket/plain.csv").resolve(None) == "s3://bucket/plain.csv"

    def test_substitutes_fields_with_format_spec_and_attribute(self) -> None:
        path = "s3://raw/{country}/{run_date:%Y%m%d}/m{run_date.month}.csv"
        assert PathTemplate(path).resolve(PARAMS) == "s3://raw/es/20260803/m8.csv"

    def test_missing_field_raises_with_available_fields(self) -> None:
        template = PathTemplate("s3://raw/{nope}.csv")

        with pytest.raises(ValueError, match="unknown params field.*nope"):
            template.resolve(PARAMS)

    def test_template_without_params_instance_raises(self) -> None:
        template = PathTemplate("s3://raw/{run_date}.csv")

        with pytest.raises(ValueError, match="no params instance"):
            template.resolve(None)


class TestPolarsFileTemplating:
    def test_reader_resolves_template_from_params(self, tmp_path: Path) -> None:
        csv_path = tmp_path / "orders_20260803_es.csv"
        csv_path.write_text("id,amount\n1,9.99\n")
        spec = FileSourceSpec(
            alias="orders",
            path=str(tmp_path / "orders_{run_date:%Y%m%d}_{country}.csv"),
            format=Format.CSV,
        )
        reader = PolarsSourceReader(lake(tmp_path))
        df = reader.read(spec, PARAMS).collect()
        assert df.shape == (1, 2)

    def test_writer_resolves_template_from_params(self, tmp_path: Path) -> None:
        frame = pl.DataFrame({"id": [1, 2]}).lazy()
        writer = PolarsTargetWriter(lake(tmp_path))
        spec = FileSpec(path=str(tmp_path / "out_{run_date:%Y%m%d}.csv"), format=Format.CSV)
        writer.write(frame, spec, PARAMS)
        assert (tmp_path / "out_20260803.csv").exists()

    def test_writer_missing_template_field_raises(self, tmp_path: Path) -> None:
        frame = pl.DataFrame({"id": [1]}).lazy()
        writer = PolarsTargetWriter(lake(tmp_path))
        spec = FileSpec(path=str(tmp_path / "out_{nope}.csv"), format=Format.CSV)
        with pytest.raises(ValueError, match="unknown params field"):
            writer.write(frame, spec, PARAMS)
