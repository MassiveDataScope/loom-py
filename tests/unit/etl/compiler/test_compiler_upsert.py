"""Compiler-time validation tests for UPSERT target specs."""

from __future__ import annotations

from typing import Any

import pytest

from loom.etl.compiler import ETLCompilationError, ETLCompiler, ETLErrorCode
from loom.etl.declarative.target import IntoTable
from loom.etl.pipeline import ETLParams, ETLStep


class EmptyIgnoredParams(ETLParams):  # type: ignore[misc]
    pass


class OrdersValidUpsert(ETLStep[EmptyIgnoredParams]):
    target = IntoTable("test.orders").upsert(keys=("order_id",))

    def execute(self, params: EmptyIgnoredParams) -> Any:  # type: ignore[override]
        return None


class _UpsertWithPartitions(ETLStep[EmptyIgnoredParams]):
    target = IntoTable("test.orders").upsert(
        keys=("order_id",),
        partitions=("year", "month"),
    )

    def execute(self, params: EmptyIgnoredParams) -> Any:  # type: ignore[override]
        return None


class OrdersUpsertNeverUpdatingCreatedAt(ETLStep[EmptyIgnoredParams]):
    target = IntoTable("test.orders").upsert(
        keys=("order_id",),
        never_update=("created_at",),
    )

    def execute(self, params: EmptyIgnoredParams) -> Any:  # type: ignore[override]
        return None


class OrdersUpsertUpdatingOnlyStatus(ETLStep[EmptyIgnoredParams]):
    target = IntoTable("test.orders").upsert(
        keys=("order_id",),
        update_only=("status", "updated_at"),
    )

    def execute(self, params: EmptyIgnoredParams) -> Any:  # type: ignore[override]
        return None


class _EmptyKeys(ETLStep[EmptyIgnoredParams]):
    target = IntoTable("test.orders").upsert(keys=())

    def execute(self, params: EmptyIgnoredParams) -> Any:  # type: ignore[override]
        return None


class _NoParamsAndNoKeys(ETLStep[EmptyIgnoredParams]):
    target = IntoTable("test.orders").upsert(keys=())

    def execute(self) -> Any:  # type: ignore[override]
        return None


class _NeverUpdateAndUpdateOnly(ETLStep[EmptyIgnoredParams]):
    target = IntoTable("test.orders").upsert(
        keys=("id",),
        never_update=("created_at",),
        update_only=("status",),
    )

    def execute(self, params: EmptyIgnoredParams) -> Any:  # type: ignore[override]
        return None


class _NeverUpdateOverlapsKeys(ETLStep[EmptyIgnoredParams]):
    target = IntoTable("test.orders").upsert(
        keys=("order_id",),
        never_update=("order_id", "created_at"),
    )

    def execute(self, params: EmptyIgnoredParams) -> Any:  # type: ignore[override]
        return None


class TestCompileUpsertSpecs:
    @pytest.mark.parametrize(
        "step_type",
        [
            pytest.param(OrdersValidUpsert, id="keys"),
            pytest.param(_UpsertWithPartitions, id="partitions"),
            pytest.param(OrdersUpsertNeverUpdatingCreatedAt, id="never-update"),
            pytest.param(OrdersUpsertUpdatingOnlyStatus, id="update-only"),
        ],
    )
    def test_a_valid_upsert_passes_its_declared_spec_through(
        self, step_type: type[ETLStep[EmptyIgnoredParams]]
    ) -> None:
        spec = ETLCompiler().compile_step(step_type).target_binding.spec

        assert spec == step_type.target._to_spec()

    @pytest.mark.parametrize(
        ("step_type", "error", "code"),
        [
            (_EmptyKeys, "requires at least one key", ETLErrorCode.UPSERT_NO_KEYS),
            (
                _NeverUpdateAndUpdateOnly,
                "mutually exclusive",
                ETLErrorCode.UPSERT_UPDATE_COLUMNS_CONFLICT,
            ),
            (
                _NeverUpdateOverlapsKeys,
                "overlaps with upsert keys",
                ETLErrorCode.UPSERT_KEY_IN_NEVER_UPDATE,
            ),
        ],
    )
    def test_invalid_specs_raise(
        self,
        step_type: type[ETLStep[EmptyIgnoredParams]],
        error: str,
        code: ETLErrorCode,
    ) -> None:
        compiler = ETLCompiler()
        with pytest.raises(ETLCompilationError, match=error) as exc_info:
            compiler.compile_step(step_type)

        assert exc_info.value.code is code

    def test_a_bad_signature_is_reported_before_a_merge_rule(self) -> None:
        compiler = ETLCompiler()

        with pytest.raises(ETLCompilationError) as exc_info:
            compiler.compile_step(_NoParamsAndNoKeys)

        assert exc_info.value.code is ETLErrorCode.INVALID_PARAMS_TYPE
