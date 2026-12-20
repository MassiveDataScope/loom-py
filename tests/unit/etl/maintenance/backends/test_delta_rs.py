"""Integration tests for DeltaRsMaintainer against real local Delta tables."""

from __future__ import annotations

import logging
import os
import time
from pathlib import Path

import polars as pl
import pytest
from deltalake import PostCommitHookProperties, write_deltalake
from deltalake.exceptions import DeltaError

from loom.etl.event import ETLEvent
from loom.etl.maintenance._ops import CompactSpec, VacuumSpec, ZOrderSpec
from loom.etl.maintenance.backends._delta_rs import DeltaRsMaintainer
from loom.etl.storage import PathLocation

_RETENTION_HOURS = 168


@pytest.fixture
def delta_table_uri(tmp_path: object) -> str:
    """Create a small Delta table and return its URI."""
    uri = str(tmp_path) + "/test_table"
    df = pl.DataFrame({"id": [1, 2, 3], "date": ["2024-01-01", "2024-01-02", "2024-01-03"]})
    write_deltalake(uri, df.to_arrow(), mode="overwrite")
    return uri


@pytest.fixture
def delta_location(delta_table_uri: str) -> PathLocation:
    return PathLocation(uri=delta_table_uri)


def _orphan_older_than_retention(table_uri: str) -> Path:
    orphan = Path(table_uri) / "part-00000-orphan-from-aborted-write.parquet"
    pl.DataFrame({"id": [99]}).write_parquet(orphan)
    aged = time.time() - (_RETENTION_HOURS + 24) * 3600
    os.utime(orphan, (aged, aged))
    return orphan


class TestDeltaRsMaintainerVacuum:
    def test_vacuum_dry_run_returns_file_list(
        self, delta_table_uri: str, delta_location: PathLocation
    ) -> None:
        maintainer = DeltaRsMaintainer()
        spec = VacuumSpec(dry_run=True)
        result = maintainer.vacuum(delta_location, spec)
        assert isinstance(result.files_deleted, list)

    def test_vacuum_dry_run_true_does_not_delete(
        self, delta_table_uri: str, delta_location: PathLocation
    ) -> None:
        maintainer = DeltaRsMaintainer()
        spec = VacuumSpec(dry_run=True)
        before = set(os.listdir(delta_table_uri))
        maintainer.vacuum(delta_location, spec)
        after = set(os.listdir(delta_table_uri))
        assert before == after


class TestDeltaRsMaintainerVacuumOrphans:
    def test_full_vacuum_deletes_an_orphan_older_than_the_retention(
        self, delta_table_uri: str, delta_location: PathLocation
    ) -> None:
        orphan = _orphan_older_than_retention(delta_table_uri)
        spec = VacuumSpec(retention_hours=_RETENTION_HOURS, dry_run=False, full=True)

        result = DeltaRsMaintainer().vacuum(delta_location, spec)

        assert not orphan.exists()
        assert [Path(f).name for f in result.files_deleted] == [orphan.name]
        assert pl.read_delta(delta_table_uri).height == 3

    def test_lite_vacuum_keeps_an_orphan_older_than_the_retention(
        self, delta_table_uri: str, delta_location: PathLocation
    ) -> None:
        orphan = _orphan_older_than_retention(delta_table_uri)
        spec = VacuumSpec(retention_hours=_RETENTION_HOURS, dry_run=False)

        result = DeltaRsMaintainer().vacuum(delta_location, spec)

        assert orphan.exists()
        assert result.files_deleted == []

    def test_full_vacuum_dry_run_lists_the_orphan_without_deleting_it(
        self, delta_table_uri: str, delta_location: PathLocation
    ) -> None:
        orphan = _orphan_older_than_retention(delta_table_uri)
        spec = VacuumSpec(retention_hours=_RETENTION_HOURS, dry_run=True, full=True)

        result = DeltaRsMaintainer().vacuum(delta_location, spec)

        assert orphan.exists()
        assert [Path(f).name for f in result.files_deleted] == [orphan.name]


class TestDeltaRsMaintainerCompact:
    def test_compact_returns_optimize_result(
        self, delta_table_uri: str, delta_location: PathLocation
    ) -> None:
        maintainer = DeltaRsMaintainer()
        spec = CompactSpec()
        result = maintainer.compact(delta_location, spec)
        assert result.num_files_added >= 0
        assert result.num_files_removed >= 0


class ExpiringLogTable:
    """A local Delta table whose log entries expire as soon as they are written.

    Writes skip delta-rs's own cleanup after each commit, so only the
    maintainer under test deletes log entries.
    """

    def __init__(self, uri: str, **configuration: str) -> None:
        self.location = PathLocation(uri=uri)
        self._configuration = {"delta.logRetentionDuration": "interval 0 seconds", **configuration}
        self._commits = 0

    def commit(self, times: int = 1) -> None:
        for _ in range(times):
            write_deltalake(
                self.location.uri,
                pl.DataFrame({"id": [self._commits]}).to_arrow(),
                mode="append",
                configuration=self._configuration if self._commits == 0 else None,
                post_commithook_properties=PostCommitHookProperties(cleanup_expired_logs=False),
            )
            self._commits += 1

    def log_entries(self) -> list[str]:
        return sorted(os.listdir(Path(self.location.uri) / "_delta_log"))

    def rows(self) -> int:
        return pl.read_delta(self.location.uri).height


@pytest.fixture
def expiring_table(tmp_path: Path) -> ExpiringLogTable:
    return ExpiringLogTable(str(tmp_path / "t"))


class TestDeltaRsMaintainerLog:
    def test_checkpoint_writes_one_at_the_current_version(
        self, expiring_table: ExpiringLogTable, caplog: pytest.LogCaptureFixture
    ) -> None:
        expiring_table.commit(3)

        with caplog.at_level(logging.INFO):
            result = DeltaRsMaintainer().checkpoint(expiring_table.location)

        assert result.version == 2
        assert "00000000000000000002.checkpoint.parquet" in expiring_table.log_entries()
        assert ETLEvent.TABLE_CHECKPOINTED in caplog.messages

    def test_clean_log_deletes_the_expired_entries_a_checkpoint_covers(
        self, expiring_table: ExpiringLogTable, caplog: pytest.LogCaptureFixture
    ) -> None:
        expiring_table.commit(4)
        maintainer = DeltaRsMaintainer()
        maintainer.checkpoint(expiring_table.location)

        with caplog.at_level(logging.INFO):
            result = maintainer.clean_log(expiring_table.location)

        assert result.version == 3
        assert expiring_table.log_entries() == [
            "00000000000000000003.checkpoint.parquet",
            "00000000000000000003.json",
            "_last_checkpoint",
        ]
        assert expiring_table.rows() == 4
        assert ETLEvent.TABLE_LOG_CLEANED in caplog.messages

    def test_clean_log_keeps_the_entries_no_checkpoint_covers(
        self, expiring_table: ExpiringLogTable
    ) -> None:
        expiring_table.commit(3)
        before = expiring_table.log_entries()

        DeltaRsMaintainer().clean_log(expiring_table.location)

        assert expiring_table.log_entries() == before

    def test_clean_log_keeps_the_commits_after_an_old_checkpoint(
        self, expiring_table: ExpiringLogTable
    ) -> None:
        expiring_table.commit(3)
        maintainer = DeltaRsMaintainer()
        maintainer.checkpoint(expiring_table.location)
        expiring_table.commit(2)

        maintainer.clean_log(expiring_table.location)

        assert expiring_table.log_entries() == [
            "00000000000000000002.checkpoint.parquet",
            "00000000000000000002.json",
            "00000000000000000003.json",
            "00000000000000000004.json",
            "_last_checkpoint",
        ]
        assert expiring_table.rows() == 5

    def test_clean_log_leaves_a_table_that_disables_expired_log_cleanup(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        table = ExpiringLogTable(str(tmp_path / "t"), **{"delta.enableExpiredLogCleanup": "false"})
        table.commit(3)
        maintainer = DeltaRsMaintainer()
        maintainer.checkpoint(table.location)
        before = table.log_entries()

        with caplog.at_level(logging.INFO):
            result = maintainer.clean_log(table.location)

        assert table.log_entries() == before
        assert result.version == 2
        assert ETLEvent.TABLE_LOG_CLEANUP_DISABLED in caplog.messages
        assert ETLEvent.TABLE_LOG_CLEANED not in caplog.messages


class TestDeltaRsMaintainerZOrder:
    def test_z_order_returns_optimize_result(
        self, delta_table_uri: str, delta_location: PathLocation
    ) -> None:
        maintainer = DeltaRsMaintainer()
        spec = ZOrderSpec(columns=["id"])
        result = maintainer.z_order(delta_location, spec)
        assert result.num_files_added >= 0
        assert result.num_files_removed >= 0

    def test_z_order_nonexistent_column_raises(
        self, delta_table_uri: str, delta_location: PathLocation
    ) -> None:
        maintainer = DeltaRsMaintainer()
        spec = ZOrderSpec(columns=["nonexistent_col"])
        with pytest.raises(DeltaError):
            maintainer.z_order(delta_location, spec)
