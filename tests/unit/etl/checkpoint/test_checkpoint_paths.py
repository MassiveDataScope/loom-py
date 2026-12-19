"""Unit tests for the checkpoint folder layout."""

from __future__ import annotations

import pytest

from loom.core.errors import InvalidValue
from loom.etl import CheckpointScope, RunAttempt
from loom.etl.checkpoint._paths import CheckpointRoot


class TestCheckpointRoot:
    @pytest.mark.parametrize(
        ("scope", "folder"),
        [
            pytest.param(CheckpointScope.ATTEMPT, "attempts/attempt-1", id="attempt"),
            pytest.param(CheckpointScope.RUN_KEY, "run-keys/sales-2026", id="run_key"),
        ],
    )
    def test_every_scope_has_its_folder(self, scope: CheckpointScope, folder: str) -> None:
        attempt = RunAttempt(run_id="run-1", attempt_id="attempt-1", run_key="sales-2026")

        assert (
            CheckpointRoot("s3://bucket/tmp/").folder(scope, attempt) == f"s3://bucket/tmp/{folder}"
        )

    @pytest.mark.parametrize("run_key", ["", ".", "..", "sales/2026", "sales::file"])
    def test_a_run_key_that_could_reach_other_runs_is_refused(self, run_key: str) -> None:
        with pytest.raises(InvalidValue, match="checkpoint folder"):
            CheckpointRoot("s3://bucket/tmp").run_key(run_key)
