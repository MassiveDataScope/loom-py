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
        ("covered", "findings"),
        [
            (0, [("audit.partition", "a partition for this month", "none")]),
            (1, [("audit.partition", "a partition for next month", "none")]),
            (2, [("audit.horizon", "at least 3 months of partitions", "2 months")]),
            (3, []),
        ],
        ids=["current-month-missing", "next-month-missing", "short-horizon", "enough-months"],
    )
    def test_verifies_the_horizon(self, covered: int, findings: list[tuple[str, str, str]]) -> None:
        state = make(
            AuditState,
            is_supported=True,
            relations=frozenset({"audit_log"}),
            months_covered=covered,
        )

        assert [(f.check, f.expected, f.actual) for f in state.findings({})] == findings

    @pytest.mark.parametrize(
        ("covered", "records"),
        [
            (0, [(logging.ERROR, SqlalchemyEvent.AUDIT_PARTITION_MISSING, "default")]),
            (2, [(logging.WARNING, SqlalchemyEvent.AUDIT_PARTITIONS_NEARLY_EXHAUSTED, "default")]),
            (None, []),
            (3, []),
            (13, []),
        ],
        ids=["current-month-missing", "short-horizon", "absent", "minimum", "margin"],
    )
    def test_startup_logs_the_horizon(
        self,
        caplog: pytest.LogCaptureFixture,
        covered: int | None,
        records: list[tuple[int, SqlalchemyEvent, str]],
        check_store: CheckStoreAt,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            check_store().warn_audit_horizon(covered)

        assert [
            (record.levelno, record.msg, record.__dict__[StoresKey.STORE])
            for record in caplog.records
        ] == records
