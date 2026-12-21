"""Tests for StepCompilationContext."""

from __future__ import annotations

from dataclasses import FrozenInstanceError, replace

import pytest

from loom.etl.compiler import ETLCompilationError
from loom.etl.compiler._errors import ETLErrorCode
from loom.etl.compiler._plan import ConfigValueBinding, SourceBinding, TargetBinding
from loom.etl.compiler._validators_step import StepCompilationContext
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.source import TableSourceSpec
from loom.etl.declarative.target._table import ReplaceSpec
from loom.etl.pipeline import ETLStep
from tests.unit.etl.doubles import UPSERT


def _build_context() -> StepCompilationContext:
    source_spec = TableSourceSpec(
        alias="orders",
        table_ref=TableRef("raw.orders"),
    )
    return StepCompilationContext(
        step_type=type("DummyStep", (), {}),
        params_type=type("DummyParams", (), {}),
        source_bindings=(SourceBinding(alias="orders", spec=source_spec),),
        target_binding=TargetBinding(spec=ReplaceSpec(table_ref=TableRef("staging.orders"))),
        config_bindings=(ConfigValueBinding(alias="token", key="api.token", value_type=str),),
    )


class TestStepCompilationContext:
    def test_step_compilation_context_is_frozen(self) -> None:
        ctx = _build_context()

        with pytest.raises((FrozenInstanceError, AttributeError)):
            ctx.params_type = int  # type: ignore[misc]

    def test_the_signature_is_checked_before_the_merge_target(self) -> None:
        class WrongParamNameStep(ETLStep[object]):
            def execute(self, context: object) -> None: ...

        ctx = StepCompilationContext(
            step_type=WrongParamNameStep,
            params_type=object,
            source_bindings=(),
            target_binding=TargetBinding(spec=replace(UPSERT, declared_keys=())),
        )

        with pytest.raises(ETLCompilationError) as exc_info:
            ctx.validate()

        assert exc_info.value.code is ETLErrorCode.INVALID_PARAMS_NAME
