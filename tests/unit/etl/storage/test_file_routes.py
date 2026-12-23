"""Tests for the physical URI of the files a step declares."""

from __future__ import annotations

from datetime import date

import pytest

from loom.core.config import ConfigError
from loom.etl.declarative._format import Format
from loom.etl.declarative.source import FileSourceSpec
from loom.etl.declarative.target import FileSpec
from loom.etl.storage._file_locator import FileLocation, FileRoutes, MappingFileLocator
from loom.testing import make
from tests.unit.etl.doubles import RunDateETLParams

PARAMS = make(RunDateETLParams, run_date=date(2026, 8, 3))
SOURCE = make(FileSourceSpec, alias="orders", path="exports", format=Format.CSV, is_alias=True)
TARGET = make(FileSpec, path="exports", format=Format.CSV, is_alias=True)


class TestFileRoutes:
    @pytest.mark.parametrize(
        ("spec", "declaration"),
        [(SOURCE, r"FromFile\.from_alias"), (TARGET, r"IntoFile\.from_alias")],
        ids=["source", "target"],
    )
    def test_alias_without_file_routes_names_the_declaration(
        self, spec: FileSourceSpec | FileSpec, declaration: str
    ) -> None:
        routes = FileRoutes(None)

        with pytest.raises(ConfigError, match=rf"{declaration}\(\) requires storage\.files"):
            routes.uri(spec, PARAMS)

    def test_an_alias_is_looked_up_and_its_uri_template_resolved(self) -> None:
        locator = MappingFileLocator({"exports": FileLocation("s3://raw/{run_date:%Y}.csv")})

        assert FileRoutes(locator).uri(TARGET, PARAMS) == "s3://raw/2026.csv"
