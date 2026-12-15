"""The audit log's pinned shape and the revision an audited application needs (FR-018)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import cast

import pytest
from sqlalchemy.ext.asyncio import AsyncConnection

from loom.core.errors import InvalidUse
from loom.stores.sqlalchemy.rls.guard_manifest import AUDIT_LOG_SHAPE
from loom.stores.sqlalchemy.rls.integrity import (
    EXPIRED_AUDIT_PARTITIONS,
    OLDEST_EXPIRED_AUDIT_PARTITION,
    AuditLog,
    audit_shape_problems,
)


class TestIntegrityAudit:
    def test_the_pinned_shape_has_no_problem(self) -> None:
        assert audit_shape_problems(AUDIT_LOG_SHAPE) == []

    def test_a_missing_log_names_the_log(self) -> None:
        [problem] = audit_shape_problems(())

        assert (problem.check, problem.subject, problem.actual) == (
            "audit.shape",
            "audit_log",
            "missing",
        )

    def test_a_changed_column_names_the_column(self) -> None:
        changed = tuple(
            "subject text" if line.startswith("subject ") else line for line in AUDIT_LOG_SHAPE
        )

        [problem] = audit_shape_problems(changed)

        assert problem.check == "audit.shape"
        assert "subject text not null" in problem.expected
        assert "subject text" in problem.actual

    def test_an_added_column_is_a_problem(self) -> None:
        assert audit_shape_problems((*AUDIT_LOG_SHAPE, "note text")) != []

    def test_a_dropped_index_names_the_index(self) -> None:
        dropped = tuple(line for line in AUDIT_LOG_SHAPE if "audit_log_trace_idx" not in line)

        [problem] = audit_shape_problems(dropped)

        assert "audit_log_trace_idx" in problem.expected
        assert problem.actual == "none"

    def test_a_changed_primary_key_is_a_problem(self) -> None:
        changed = tuple(
            "constraint PRIMARY KEY (id)" if line == "constraint PRIMARY KEY (at, id)" else line
            for line in AUDIT_LOG_SHAPE
        )

        [problem] = audit_shape_problems(changed)

        assert problem.expected == "constraint PRIMARY KEY (at, id)"
        assert problem.actual == "constraint PRIMARY KEY (id)"

    def test_drop_expired_takes_the_oldest_of_the_partitions_verify_lists(self) -> None:
        assert OLDEST_EXPIRED_AUDIT_PARTITION == EXPIRED_AUDIT_PARTITIONS + " LIMIT 1"

    @pytest.mark.parametrize(
        "check",
        [
            lambda log: log.startup_problems(audited=False, guard="g"),
            lambda log: log.trigger_problems(()),
            lambda log: log.state("g"),
            lambda log: log.shape_findings(),
        ],
        ids=["startup", "triggers of nothing recorded", "state", "shape findings"],
    )
    async def test_a_startup_check_of_a_log_without_a_schema_is_refused_before_any_statement(
        self, check: Callable[[AuditLog], Awaitable[object]]
    ) -> None:
        log = AuditLog.on(cast(AsyncConnection, object()))

        with pytest.raises(InvalidUse, match=r"AuditLog\.on\(connection, schema=\.\.\.\)"):
            await check(log)
