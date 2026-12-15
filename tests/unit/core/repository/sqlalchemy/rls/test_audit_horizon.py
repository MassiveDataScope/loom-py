"""The audit log's partition horizon: verify fails short of it, startup only warns."""

from __future__ import annotations

import logging

import pytest

from loom.core.model.audited import AuditedTable
from loom.core.stores.event import StoresKey
from loom.stores.sqlalchemy.event import SqlalchemyEvent
from loom.stores.sqlalchemy.rls.audit_verify import AuditState
from loom.testing import make
from tests.helpers.persistence import CheckStoreAt


class TestAuditHorizon:
    @pytest.mark.parametrize(
        ("covered", "check", "expected"),
        [
            (0, "audit.partition", "a partition for this month"),
            (1, "audit.partition", "a partition for next month"),
            (2, "audit.horizon", "at least 3 months of partitions"),
        ],
    )
    def test_verify_reports_a_short_horizon(self, covered: int, check: str, expected: str) -> None:
        state = make(
            AuditState, supported=True, relations=frozenset({"audit_log"}), months_covered=covered
        )

        findings = state.findings({})

        assert [(f.check, f.expected) for f in findings] == [(check, expected)]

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


class TestAuditFindings:
    def test_an_unsupported_guard_is_silent_when_nothing_is_audited(self) -> None:
        assert make(AuditState).findings({}) == []

    def test_an_unsupported_guard_names_the_audit_revision_when_tables_must_be_audited(
        self,
    ) -> None:
        table = make(AuditedTable, name="ledger")

        [finding] = make(AuditState).findings({(None, "ledger"): table})

        assert (finding.check, finding.expected, finding.actual) == (
            "audit.guard_revision",
            "revision 3 or later",
            "older",
        )

    def test_registry_tables_must_match_the_model(self) -> None:
        table = make(AuditedTable, name="ledger")
        state = make(AuditState, supported=True, months_covered=3, registry={"orders": frozenset()})

        [finding] = state.findings({(None, "ledger"): table})

        assert finding.check == "audit.registry"
