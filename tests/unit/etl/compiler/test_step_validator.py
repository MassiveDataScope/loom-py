"""Tests for compiler._validators.validate_step."""

from __future__ import annotations

from dataclasses import FrozenInstanceError

import pytest

from loom.etl.compiler import _validators
from loom.etl.compiler import _validators_step as step_validator
from loom.etl.compiler._plan import ConfigValueBinding, SourceBinding, TargetBinding
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.source import TableSourceSpec
from loom.etl.declarative.target._table import ReplaceSpec

StepCompilationContext = step_validator.StepCompilationContext
validate_step = step_validator.validate_step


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


class TestValidateStep:
    def test_validate_step_has_one_implementation(self) -> None:
        assert _validators.validate_step is step_validator.validate_step

    def test_step_compilation_context_is_frozen(self) -> None:
        ctx = _build_context()

        with pytest.raises((FrozenInstanceError, AttributeError)):
            ctx.params_type = int  # type: ignore[misc]
