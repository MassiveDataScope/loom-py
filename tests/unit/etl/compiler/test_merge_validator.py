"""Tests for check_merge_spec: the checks an upsert() or update() target must pass."""

from __future__ import annotations

from dataclasses import replace
from functools import partial

import pytest

from loom.etl.compiler import ETLCompilationError
from loom.etl.compiler._errors import ETLErrorCode
from loom.etl.compiler._plan import TargetBinding
from loom.etl.compiler._validators_step import StepCompilationContext
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.target import TargetSpec
from loom.etl.declarative.target._table import AppendSpec
from tests.unit.etl.compiler.doubles import AppendOutStep
from tests.unit.etl.doubles import UPDATE, UPSERT

_REF = TableRef("t.out")
_CONTEXT = partial(
    StepCompilationContext, step_type=AppendOutStep, params_type=object, source_bindings=()
)


class TestValidateMergeSpec:
    @pytest.mark.parametrize(
        "spec",
        [
            pytest.param(UPSERT, id="upsert"),
            pytest.param(
                replace(UPSERT, never_update=("created_at",)), id="upsert-with-never-update"
            ),
            pytest.param(replace(UPSERT, update_only=("amount",)), id="upsert-with-update-only"),
            pytest.param(replace(UPSERT, update_only=("id",)), id="upsert-update-only-absorbed"),
            pytest.param(replace(UPSERT, delete_flag="_deleted"), id="upsert-with-free-flag"),
            pytest.param(UPDATE, id="update"),
            pytest.param(
                replace(UPDATE, update_only=("id", "status")), id="update-writing-a-column"
            ),
        ],
    )
    def test_a_valid_merge_spec_passes(self, spec: TargetSpec) -> None:
        _CONTEXT(target_binding=TargetBinding(spec=spec)).check_merge_spec()

    def test_a_spec_that_is_not_a_merge_passes_unchecked(self) -> None:
        _CONTEXT(target_binding=TargetBinding(spec=AppendSpec(table_ref=_REF))).check_merge_spec()

    @pytest.mark.parametrize(
        ("spec", "code", "match"),
        [
            pytest.param(
                replace(UPSERT, declared_keys=()),
                ETLErrorCode.UPSERT_NO_KEYS,
                r"upsert\(\) requires at least one key",
                id="upsert-without-keys",
            ),
            pytest.param(
                replace(UPDATE, declared_keys=()),
                ETLErrorCode.UPSERT_NO_KEYS,
                r"update\(\) requires at least one key",
                id="update-without-keys",
            ),
            pytest.param(
                replace(UPSERT, never_update=("x",), update_only=("y",)),
                ETLErrorCode.UPSERT_UPDATE_COLUMNS_CONFLICT,
                r"upsert\(\) never_update= and update_only= are mutually exclusive",
                id="upsert-never-update-and-update-only",
            ),
            pytest.param(
                replace(UPDATE, never_update=("x",), update_only=("y",)),
                ETLErrorCode.UPSERT_UPDATE_COLUMNS_CONFLICT,
                r"update\(\) never_update= and update_only= are mutually exclusive",
                id="update-never-update-and-update-only",
            ),
            pytest.param(
                replace(UPSERT, never_update=("id", "amount")),
                ETLErrorCode.UPSERT_KEY_IN_NEVER_UPDATE,
                r"upsert\(\) never_update=\['id'\] overlaps",
                id="never-update-overlaps-a-key",
            ),
            pytest.param(
                replace(UPSERT, delete_flag="id"),
                ETLErrorCode.UPSERT_DELETE_FLAG_CONFLICT,
                r"upsert\(\) delete_flag='id' conflicts with keys",
                id="delete-flag-is-a-key",
            ),
            pytest.param(
                replace(UPDATE, partitions=("year",), update_only=("id", "year")),
                ETLErrorCode.UPDATE_EMPTY_UPDATE_SET,
                "guaranteed no-op",
                id="update-only-names-only-match-columns",
            ),
        ],
    )
    def test_a_spec_breaking_a_merge_rule_is_refused(
        self, spec: TargetSpec, code: ETLErrorCode, match: str
    ) -> None:
        context = _CONTEXT(target_binding=TargetBinding(spec=spec))

        with pytest.raises(ETLCompilationError, match=match) as refused:
            context.check_merge_spec()

        assert refused.value.code is code
