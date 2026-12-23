"""Unit tests for compiler._validators_step — execute signature and params compat."""

from __future__ import annotations

from functools import partial
from typing import Any

import pytest

from loom.etl.compiler import ETLCompilationError
from loom.etl.compiler._errors import ETLErrorCode
from loom.etl.compiler._validators_step import ExecuteSignature, validate_params_compat
from loom.etl.declarative.source import FromTable
from loom.etl.declarative.target import IntoTable
from loom.etl.pipeline import ETLParams, ETLStep
from tests.unit.etl.compiler.doubles import RunDateCountryETLParams
from tests.unit.etl.doubles import RunDateETLParams

_SIGNATURE = partial(ExecuteSignature, params_type=RunDateETLParams)


class OnlyFieldParams(ETLParams):
    only_field: str


class TestParamsCompat:
    def test_params_compat_same_type_passes(self) -> None:
        validate_params_compat(object, RunDateETLParams, RunDateETLParams)

    def test_params_compat_subclass_passes(self) -> None:
        validate_params_compat(object, RunDateETLParams, RunDateCountryETLParams)

    def test_params_compat_missing_field_raises_naming_the_field_and_the_type(self) -> None:
        with pytest.raises(ETLCompilationError, match="run_date") as exc_info:
            validate_params_compat(object, RunDateETLParams, OnlyFieldParams)

        assert exc_info.value.code is ETLErrorCode.MISSING_PARAMS_FIELDS
        assert "OnlyFieldParams" in str(exc_info.value)


class _ValidStep(ETLStep[RunDateETLParams]):
    orders = FromTable("raw.orders")
    target = IntoTable("staging.out").replace()

    def execute(self, params: RunDateETLParams, *, orders: Any) -> Any:
        return orders


class TestValidExecuteSignature:
    def test_valid_execute_signature_passes(self) -> None:
        _SIGNATURE(_ValidStep, source_aliases=frozenset({"orders"})).check()


class EmptyNoSourceStep(ETLStep[RunDateETLParams]):
    target = IntoTable("staging.out").replace()

    def execute(self, params: RunDateETLParams) -> Any:
        return None


class TestNoSourceExecuteSignature:
    def test_no_source_step_passes(self) -> None:
        _SIGNATURE(EmptyNoSourceStep).check()


class _MissingFrameStep(ETLStep[RunDateETLParams]):
    orders = FromTable("raw.orders")
    target = IntoTable("staging.out").replace()

    def execute(self, params: RunDateETLParams) -> Any:
        return None


class TestMissingSourceParam:
    def test_missing_frame_raises(self) -> None:
        signature = _SIGNATURE(_MissingFrameStep, source_aliases=frozenset({"orders"}))

        with pytest.raises(ETLCompilationError, match="orders") as exc_info:
            signature.check()

        assert exc_info.value.code is ETLErrorCode.MISSING_SOURCE_PARAMS


class _ExtraFrameStep(ETLStep[RunDateETLParams]):
    target = IntoTable("staging.out").replace()

    def execute(self, params: RunDateETLParams, *, ghost: Any) -> Any:
        return None


class TestExtraSourceParam:
    def test_extra_frame_raises(self) -> None:
        signature = _SIGNATURE(_ExtraFrameStep)

        with pytest.raises(ETLCompilationError, match="ghost") as exc_info:
            signature.check()

        assert exc_info.value.code is ETLErrorCode.EXTRA_SOURCE_PARAMS


class _WrongParamNameStep(ETLStep[RunDateETLParams]):
    target = IntoTable("staging.out").replace()

    def execute(self, context: RunDateETLParams) -> Any:
        return None


class TestWrongParamsName:
    def test_wrong_params_name_raises(self) -> None:
        signature = _SIGNATURE(_WrongParamNameStep)

        with pytest.raises(ETLCompilationError, match="named 'params'") as exc_info:
            signature.check()

        assert exc_info.value.code is ETLErrorCode.INVALID_PARAMS_NAME
