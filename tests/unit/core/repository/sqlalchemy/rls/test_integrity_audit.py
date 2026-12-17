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
        assert (problem.check, problem.subject, problem.expected, problem.actual) == (
            "audit.shape",
            "audit_log",
            "the pinned shape",
            "missing",
        )

    @pytest.mark.parametrize(
        ("remove", "add"),
        [
            ("subject text not null", "subject text"),
            ("", "note text"),
            ("index CREATE INDEX audit_log_trace_idx ON ONLY audit_log USING btree (trace_id)", ""),
            ("constraint PRIMARY KEY (at, id)", "constraint PRIMARY KEY (id)"),
        ],
        ids=["changed-column", "added-column", "dropped-index", "changed-key"],
    )
    def test_shape_differences(self, remove: str, add: str) -> None:
        shape = list(AUDIT_LOG_SHAPE)
        if remove:
            index = shape.index(remove)
            shape[index : index + 1] = [add] if add else []
        else:
            shape.append(add)

        [problem] = audit_shape_problems(shape)
        assert (problem.check, problem.subject, problem.expected, problem.actual) == (
            "audit.shape",
            "audit_log",
            remove or "nothing else",
            add or "none",
        )

    def test_drop_expired_takes_the_oldest_of_the_partitions_verify_lists(self) -> None:
        assert OLDEST_EXPIRED_AUDIT_PARTITION == EXPIRED_AUDIT_PARTITIONS + " LIMIT 1"

    @pytest.mark.parametrize(
        ("check", "allows_revision_read"),
        [
            (lambda log: log.startup_problems(audited=False, guard="g"), False),
            (lambda log: log.trigger_problems(()), False),
            (lambda log: log.state("g"), True),
            (lambda log: log.shape_findings(), False),
        ],
        ids=["startup", "triggers", "state-on-supported-guard", "shape"],
    )
    async def test_schema_reads_refuse_an_unnamed_log(
        self,
        check: Callable[[AuditLog], Awaitable[object]],
        allows_revision_read: bool,
        unnamed_audit_log: AuditLog,
    ) -> None:
        log = (
            unnamed_audit_log
            if allows_revision_read
            else AuditLog.on(cast(AsyncConnection, object()))
        )
        with pytest.raises(InvalidUse) as raised:
            await check(log)
        assert str(raised.value) == (
            "the audit log's startup checks name their schema: "
            "build it with AuditLog.on(connection, schema=...)"
        )
