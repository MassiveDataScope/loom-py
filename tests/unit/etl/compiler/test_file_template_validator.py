"""Unit tests for compile-time validation of file path templates."""

from __future__ import annotations

from datetime import date
from functools import partial

import pytest

from loom.etl.compiler import ETLCompilationError
from loom.etl.compiler._errors import ETLErrorCode
from loom.etl.compiler._plan import SourceBinding, TargetBinding
from loom.etl.compiler._validators_step import StepCompilationContext
from loom.etl.declarative._format import Format
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.source import FileSourceSpec
from loom.etl.declarative.target._file import FileSpec
from loom.etl.declarative.target._table import AppendSpec
from loom.etl.pipeline import ETLParams
from tests.unit.etl.compiler.doubles import AppendOutStep
from tests.unit.etl.doubles import RunDateETLParams

_CONTEXT = partial(StepCompilationContext, step_type=AppendOutStep, params_type=RunDateETLParams)


def _file_source(path: str, *, is_alias: bool = False) -> SourceBinding:
    return SourceBinding(
        alias="data",
        spec=FileSourceSpec(alias="data", path=path, format=Format.CSV, is_alias=is_alias),
    )


def _table_target() -> TargetBinding:
    return TargetBinding(spec=AppendSpec(table_ref=TableRef("t.out")))


class TestLiteralFilePathTemplates:
    def test_known_field_in_source_path_passes(self) -> None:
        _CONTEXT(
            source_bindings=(_file_source("s3://raw/{run_date:%Y%m%d}.csv"),),
            target_binding=_table_target(),
        ).check_file_path_templates()

    def test_unknown_field_in_source_path_raises(self) -> None:
        sources = (_file_source("s3://raw/{nope}.csv"),)
        target = _table_target()
        context = _CONTEXT(source_bindings=sources, target_binding=target)

        with pytest.raises(ETLCompilationError) as excinfo:
            context.check_file_path_templates()
        assert excinfo.value.code is ETLErrorCode.UNKNOWN_TEMPLATE_FIELD
        assert excinfo.value.field == "nope"

    def test_unknown_field_in_target_path_raises(self) -> None:
        target = TargetBinding(spec=FileSpec(path="s3://out/{nope}.csv", format=Format.CSV))
        context = _CONTEXT(source_bindings=(), target_binding=target)

        with pytest.raises(ETLCompilationError) as excinfo:
            context.check_file_path_templates()
        assert excinfo.value.code is ETLErrorCode.UNKNOWN_TEMPLATE_FIELD

    def test_known_field_in_target_path_passes(self) -> None:
        target = TargetBinding(spec=FileSpec(path="s3://out/{run_date}.csv", format=Format.CSV))
        _CONTEXT(source_bindings=(), target_binding=target).check_file_path_templates()

    def test_alias_paths_are_not_validated_at_compile_time(self) -> None:
        """Alias URIs live in storage config; template check happens at runtime."""
        target = TargetBinding(
            spec=FileSpec(path="exports_daily", format=Format.CSV, is_alias=True)
        )
        _CONTEXT(
            source_bindings=(_file_source("events_raw", is_alias=True),), target_binding=target
        ).check_file_path_templates()


class PartitionDayParams(ETLParams):
    run_date: date

    @property
    def partition_day(self) -> date:
        return self.run_date


class TestPropertyFilePathTemplates:
    def test_property_in_source_path_passes(self) -> None:
        _CONTEXT(
            params_type=PartitionDayParams,
            source_bindings=(_file_source("s3://raw/{partition_day}.csv"),),
            target_binding=_table_target(),
        ).check_file_path_templates()

    def test_unknown_field_still_raises_with_property_params(self) -> None:
        sources = (_file_source("s3://raw/{nope}.csv"),)
        target = _table_target()
        context = _CONTEXT(
            params_type=PartitionDayParams, source_bindings=sources, target_binding=target
        )

        with pytest.raises(ETLCompilationError) as excinfo:
            context.check_file_path_templates()
        assert excinfo.value.code is ETLErrorCode.UNKNOWN_TEMPLATE_FIELD
        assert excinfo.value.field == "nope"
