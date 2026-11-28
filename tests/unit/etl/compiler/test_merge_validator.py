"""Tests for validate_merge_spec: the checks an upsert() or update() target must pass."""

from __future__ import annotations

from dataclasses import replace

import pytest

from loom.etl.compiler import ETLCompilationError
from loom.etl.compiler._errors import ETLErrorCode
from loom.etl.compiler._validators import validate_merge_spec
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.target import TargetSpec
from loom.etl.declarative.target._table import AppendSpec, UpdateSpec, UpsertSpec
from tests.unit.etl.compiler.doubles import AppendOutStep

_REF = TableRef("t.out")
_UPSERT = UpsertSpec(table_ref=_REF, declared_keys=("id",))
_UPDATE = UpdateSpec(table_ref=_REF, declared_keys=("id",))


class TestValidateMergeSpec:
    @pytest.mark.parametrize(
        "spec",
        [
            pytest.param(_UPSERT, id="upsert"),
            pytest.param(replace(_UPSERT, exclude=("created_at",)), id="upsert-with-exclude"),
            pytest.param(replace(_UPSERT, include=("amount",)), id="upsert-with-include"),
            pytest.param(replace(_UPSERT, include=("id",)), id="upsert-include-absorbed"),
            pytest.param(replace(_UPSERT, delete_flag="_deleted"), id="upsert-with-free-flag"),
            pytest.param(_UPDATE, id="update"),
            pytest.param(replace(_UPDATE, include=("id", "status")), id="update-writing-a-column"),
        ],
    )
    def test_a_valid_merge_spec_passes(self, spec: TargetSpec) -> None:
        validate_merge_spec(AppendOutStep, spec)

    def test_a_spec_that_is_not_a_merge_passes_unchecked(self) -> None:
        validate_merge_spec(AppendOutStep, AppendSpec(table_ref=_REF))

    @pytest.mark.parametrize(
        ("spec", "code", "match"),
        [
            pytest.param(
                replace(_UPSERT, declared_keys=()),
                ETLErrorCode.UPSERT_NO_KEYS,
                r"upsert\(\) requires at least one key",
                id="upsert-without-keys",
            ),
            pytest.param(
                replace(_UPDATE, declared_keys=()),
                ETLErrorCode.UPSERT_NO_KEYS,
                r"update\(\) requires at least one key",
                id="update-without-keys",
            ),
            pytest.param(
                replace(_UPSERT, exclude=("x",), include=("y",)),
                ETLErrorCode.UPSERT_EXCLUDE_INCLUDE_CONFLICT,
                r"upsert\(\) exclude= and include= are mutually exclusive",
                id="upsert-exclude-and-include",
            ),
            pytest.param(
                replace(_UPDATE, exclude=("x",), include=("y",)),
                ETLErrorCode.UPSERT_EXCLUDE_INCLUDE_CONFLICT,
                r"update\(\) exclude= and include= are mutually exclusive",
                id="update-exclude-and-include",
            ),
            pytest.param(
                replace(_UPSERT, exclude=("id", "amount")),
                ETLErrorCode.UPSERT_KEY_IN_EXCLUDE,
                r"upsert\(\) exclude=\['id'\] overlaps",
                id="exclude-overlaps-a-key",
            ),
            pytest.param(
                replace(_UPSERT, delete_flag="id"),
                ETLErrorCode.UPSERT_DELETE_FLAG_CONFLICT,
                r"upsert\(\) delete_flag='id' conflicts with keys",
                id="delete-flag-is-a-key",
            ),
            pytest.param(
                replace(_UPDATE, partition_cols=("year",), include=("id", "year")),
                ETLErrorCode.UPDATE_EMPTY_UPDATE_SET,
                "guaranteed no-op",
                id="update-include-only-match-columns",
            ),
        ],
    )
    def test_a_spec_breaking_a_merge_rule_is_refused(
        self, spec: TargetSpec, code: ETLErrorCode, match: str
    ) -> None:
        with pytest.raises(ETLCompilationError, match=match) as refused:
            validate_merge_spec(AppendOutStep, spec)

        assert refused.value.code is code
