"""The audit log's partition horizon: verify fails short of it, startup only warns."""

from __future__ import annotations

import logging

import pytest

from loom.core.stores.event import StoresKey
from loom.stores.sqlalchemy.event import SqlalchemyEvent
from loom.stores.sqlalchemy.rls.audit_verify import AuditState
from loom.testing import make
from tests.helpers.persistence import CheckStoreAt


class TestAuditHorizon:
    @pytest.mark.parametrize(
        ("covered", "finding"),
        [
            (0, ("audit.partition", "a partition for this month", "none")),
            (1, ("audit.partition", "a partition for next month", "none")),
            (2, ("audit.horizon", "at least 3 months of partitions", "2 months")),
        ],
        ids=["current-month-missing", "next-month-missing", "short-horizon"],
    )
    def test_reports_a_short_horizon(self, covered: int, finding: tuple[str, str, str]) -> None:
        state = make(
            AuditState, supported=True, relations=frozenset({"audit_log"}), months_covered=covered
        )

        assert [(f.check, f.expected, f.actual) for f in state.findings({})] == [finding]

    def test_verify_accepts_three_months_or_more(self) -> None:
        state = make(
            AuditState, supported=True, relations=frozenset({"audit_log"}), months_covered=3
        )

        assert state.findings({}) == []

    @pytest.mark.parametrize(
        ("covered", "level", "event"),
        [
            (0, logging.ERROR, SqlalchemyEvent.AUDIT_PARTITION_MISSING),
            (2, logging.WARNING, SqlalchemyEvent.AUDIT_PARTITIONS_NEARLY_EXHAUSTED),
        ],
    )
    def test_startup_logs_a_short_horizon(
        self,
        caplog: pytest.LogCaptureFixture,
        covered: int,
        level: int,
        event: SqlalchemyEvent,
        check_store: CheckStoreAt,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            check_store().warn_audit_horizon(covered)

        assert [(record.levelno, record.msg) for record in caplog.records] == [(level, event)]
        assert caplog.records[0].__dict__[StoresKey.STORE] == "default"

    @pytest.mark.parametrize("covered", [None, 3, 13])
    def test_startup_is_silent_without_a_log_or_with_margin(
        self, caplog: pytest.LogCaptureFixture, covered: int | None, check_store: CheckStoreAt
    ) -> None:
        with caplog.at_level(logging.WARNING):
            check_store().warn_audit_horizon(covered)

        assert caplog.records == []
