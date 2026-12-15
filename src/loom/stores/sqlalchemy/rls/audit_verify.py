"""``verify``'s checks of the audit log, read as the database holds it.

The guard audits exactly the model's tables with the model's exclusions;
this month's and the next month's partitions exist on the database's clock;
the log and its partitions grant SELECT to the auditor alone; and its shape
is the pinned one. Partitions past the retention are listed, not drift; they
are the same ones ``loom schema audit drop-expired`` would drop.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from loom.stores.sqlalchemy.rls.findings import Acl, Finding, diff
from loom.stores.sqlalchemy.rls.guard_manifest import GUARD_REVISIONS
from loom.stores.sqlalchemy.rls.integrity import AUDIT_HORIZON_WARNING_MONTHS, AUDIT_LOG

if TYPE_CHECKING:
    from loom.core.model.audited import AuditedTables
    from loom.stores.sqlalchemy.rls.config import BootstrapConfig


@dataclass(frozen=True, slots=True)
class AuditState:
    """The audit log as the database holds it; empty on a guard without one."""

    supported: bool = False
    relations: frozenset[str] = frozenset()
    sequences: frozenset[str] = frozenset()
    registry: Mapping[str, frozenset[str]] = field(default_factory=dict)
    months_covered: int = 0
    expired: tuple[str, ...] = ()

    def findings(self, active: AuditedTables) -> list[Finding]:
        """The audited tables and exclusions are the model's, and the log can take its rows."""
        declared = {table.name: table.excluded for table in active.values()}
        if not self.supported:
            return _older_guard(declared)
        findings = _registry_findings(self.registry, declared)
        if self.relations or declared:
            findings += self.missing_partitions()
        return findings

    def missing_partitions(self) -> list[Finding]:
        """A finding when this month or the next has no partition, or the horizon is short.

        Partitions are created :data:`AUDIT_HORIZON_MONTHS` months ahead on every
        deploy and every ``loom schema audit ensure-partitions``; fewer than
        :data:`AUDIT_HORIZON_WARNING_MONTHS` covered months means neither has run
        for most of a year, and the pipeline should fail before writes do.
        """
        covered = self.months_covered
        if covered == 0:
            return [Finding(AUDIT_LOG, "audit.partition", "a partition for this month", "none")]
        if covered == 1:
            return [Finding(AUDIT_LOG, "audit.partition", "a partition for next month", "none")]
        if covered < AUDIT_HORIZON_WARNING_MONTHS:
            return [
                Finding(
                    AUDIT_LOG,
                    "audit.horizon",
                    f"at least {AUDIT_HORIZON_WARNING_MONTHS} months of partitions",
                    f"{covered} months",
                )
            ]
        return []


def _older_guard(declared: Mapping[str, frozenset[str]]) -> list[Finding]:
    """On a guard without the audit log, a finding only when tables must be audited."""
    if not declared:
        return []
    return [
        Finding(
            None,
            "audit.guard_revision",
            f"revision {GUARD_REVISIONS.audit_revision} or later",
            "older",
        )
    ]


def _registry_findings(
    registry: Mapping[str, frozenset[str]], declared: Mapping[str, frozenset[str]]
) -> list[Finding]:
    """The guard audits exactly the declared tables, each leaving out the declared columns."""
    findings: list[Finding] = []
    if set(registry) != set(declared):
        findings.append(
            diff(None, "audit.registry", "audited tables", set(declared), set(registry))
        )
    findings += [
        diff(name, "audit.excluded", name, declared[name], registry[name])
        for name in sorted(set(registry) & set(declared))
        if registry[name] != declared[name]
    ]
    return findings


@dataclass(frozen=True, slots=True)
class SchemaPrivileges:
    """Compare the schema's granted privileges with its bootstrap configuration."""

    acl: Acl
    bootstrap: BootstrapConfig

    def audit_findings(self, state: AuditState) -> list[Finding]:
        """Only the auditor reads the log and its partitions; its sequence grants nothing."""
        reader = {f"{self.bootstrap.auditor_role}:SELECT"}
        findings: list[Finding] = []
        for relname in sorted(state.relations):
            wanted = set() if relname in state.sequences else reader
            held = {
                f"{grantee}:{privilege}"
                for grantee, privileges in self.acl.get(relname, {}).items()
                for privilege in privileges
            }
            if held != wanted:
                findings.append(diff(relname, "audit.privileges", relname, wanted, held))
        return findings
