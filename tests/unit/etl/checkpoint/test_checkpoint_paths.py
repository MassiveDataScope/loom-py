"""Unit tests for the checkpoint folder layout."""

from __future__ import annotations

from loom.etl.checkpoint._paths import CheckpointRoot


class TestCheckpointRoot:
    def test_run_folder(self) -> None:
        assert CheckpointRoot("s3://bucket/tmp").run("run-1") == "s3://bucket/tmp/runs/run-1"

    def test_correlation_folder(self) -> None:
        root = CheckpointRoot("s3://bucket/tmp/")

        assert root.correlation("job-1") == "s3://bucket/tmp/correlations/job-1"
