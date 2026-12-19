"""Spark refuses a format it cannot write with the coded error."""

from __future__ import annotations

import pytest

from loom.etl.declarative._errors import UnsupportedFormatError
from loom.etl.declarative._format import Format
from loom.etl.engines._format_registry import resolve_format_handler
from tests.helpers.version_limited_extras import require_pyspark

require_pyspark()

from loom.etl.engines.spark import _writer as spark_writer  # noqa: E402


class TestUnsupportedFormatContract:
    def test_spark_refuses_a_format_it_cannot_write_with_the_coded_error(self) -> None:
        with pytest.raises(UnsupportedFormatError) as excinfo:
            resolve_format_handler(Format.XLSX, spark_writer._FILE_WRITERS)

        assert excinfo.value.format is Format.XLSX
        assert "xlsx" not in str(excinfo.value).split("Supported here:")[1]
