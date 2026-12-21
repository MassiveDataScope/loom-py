"""Unit tests for the temp folder layout."""

from __future__ import annotations

import pytest

from loom.core.errors import InvalidValue
from loom.etl.runner import RunAttempt
from loom.etl.temp import TempScope
from loom.etl.temp._paths import TempRoot


class TestTempRoot:
    @pytest.mark.parametrize(
        ("scope", "folder"),
        [
            pytest.param(TempScope.ATTEMPT, "attempts/attempt-1", id="attempt"),
            pytest.param(TempScope.RUN_KEY, "run-keys/sales-2026", id="run_key"),
        ],
    )
    def test_every_scope_has_its_folder(self, scope: TempScope, folder: str) -> None:
        attempt = RunAttempt(run_id="run-1", attempt_id="attempt-1", run_key="sales-2026")

        assert TempRoot("s3://bucket/tmp/").folder(scope, attempt) == f"s3://bucket/tmp/{folder}"

    @pytest.mark.parametrize("run_key", ["sales-2026_12", "sales.v2", "2026-12-19"])
    def test_a_plain_run_key_names_its_folder(self, run_key: str) -> None:
        folder = TempRoot("s3://bucket/tmp").run_key(run_key)

        assert folder == f"s3://bucket/tmp/run-keys/{run_key}"

    @pytest.mark.parametrize(
        "run_key",
        [
            "",
            ".",
            "..",
            "sales/2026",
            "sales::file",
            "*",
            "sale?",
            "[s]ales",
            "sales\\2026",
            "sales\n",
            ".hidden",
            "año",
            "Sales",
        ],
    )
    def test_a_run_key_that_could_reach_other_runs_is_refused(self, run_key: str) -> None:
        root = TempRoot("s3://bucket/tmp")

        with pytest.raises(InvalidValue, match="temp folder"):
            root.run_key(run_key)
