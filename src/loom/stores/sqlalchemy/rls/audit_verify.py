"""Audit log and schema privilege checks for ``verify``.

The guard audits exactly the model's tables with the model's exclusions;
this month's and the next month's partitions exist on the database's clock;
the log and its partitions grant SELECT to the auditor alone; and its shape
is the pinned one. Partitions past the retention are listed, not drift; they
are the same ones ``loom schema audit drop-expired`` would drop.
"""

from __future__ import annotations

import operator
from collections import defaultdict
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final

from sqlalchemy import Connection, text

from loom.core.model.introspection import ModelDeclaration
from loom.core.model.privilege import READ_WRITE, Privilege
from loom.stores.sqlalchemy.rls.config import ALL_ROWS_GRANTS, VERSION_TABLE_PRIVILEGES
from loom.stores.sqlalchemy.rls.findings import Acl, Finding, diff
from loom.stores.sqlalchemy.rls.guard_manifest import GUARD_REVISIONS
from loom.stores.sqlalchemy.rls.integrity import AUDIT_HORIZON_WARNING_MONTHS, AUDIT_LOG

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncConnection

    from loom.core.model.audited import AuditedTables
    from loom.core.model.scoped import ScopedTables
    from loom.stores.sqlalchemy.rls.config import Access, BootstrapConfig


WRITES: Final = frozenset({Privilege.INSERT, Privilege.UPDATE, Privilege.DELETE})
USAGE: Final = frozenset({"USAGE"})

RELATION_ACL: Final = (
    "SELECT c.relname, c.relkind::text AS relkind, coalesce(r.rolname, 'PUBLIC') AS grantee, "
    "a.privilege_type "
    "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace, "
    "LATERAL aclexplode(coalesce(c.relacl, "
    "acldefault((CASE c.relkind WHEN 'S' THEN 's' ELSE 'r' END)::\"char\", c.relowner))) a "
    "LEFT JOIN pg_roles r ON r.oid = a.grantee "
    "WHERE n.nspname = :schema AND c.relkind IN ('r', 'p', 'S') AND a.grantee <> c.relowner"
)
SERIALS: Final = (
    "SELECT t.relname AS table_name, s.relname AS sequence_name "
    "FROM pg_depend d JOIN pg_class s ON s.oid = d.objid AND s.relkind = 'S' "
    "JOIN pg_class t ON t.oid = d.refobjid JOIN pg_namespace n ON n.oid = t.relnamespace "
    "WHERE n.nspname = :schema AND d.deptype = 'a'"
)
FOREIGN_KEYS: Final = (
    "SELECT c.relname AS child, p.relname AS parent, "
    "con.confdeltype::text AS on_delete, con.confupdtype::text AS on_update "
    "FROM pg_constraint con JOIN pg_class c ON c.oid = con.conrelid "
    "JOIN pg_class p ON p.oid = con.confrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
    "WHERE con.contype = 'f' AND n.nspname = :schema"
)
COLUMN_ACL: Final = (
    "SELECT c.relname, coalesce(r.rolname, 'PUBLIC') AS grantee, "
    "x.privilege_type || '(' || a.attname || ')' AS privilege "
    "FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid "
    "JOIN pg_namespace n ON n.oid = c.relnamespace "
    "CROSS JOIN LATERAL aclexplode(a.attacl) x "
    "LEFT JOIN pg_roles r ON r.oid = x.grantee "
    "WHERE n.nspname = :schema AND NOT a.attisdropped"
)
_RELATION_ACL: Final = text(RELATION_ACL)
_COLUMN_ACL: Final = text(COLUMN_ACL)
_SERIALS: Final = text(SERIALS)
_FOREIGN_KEYS: Final = text(FOREIGN_KEYS)
_GROUP_PRIVILEGES: Final = "group.privileges"


@dataclass(frozen=True, slots=True)
class AuditState:
    """The audit log as the database holds it; empty on a guard without one."""

    is_supported: bool = False
    relations: frozenset[str] = frozenset()
    sequences: frozenset[str] = frozenset()
    registry: Mapping[str, frozenset[str]] = field(default_factory=dict)
    months_covered: int = 0
    expired: tuple[str, ...] = ()

    def findings(self, active: AuditedTables) -> list[Finding]:
        """The audited tables and exclusions are the model's, and the log can take its rows."""
        declared = {table.name: table.excluded for table in active.values()}
        if not self.is_supported:
            return self._older_guard(declared)
        findings = self._registry_findings(declared)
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

    @staticmethod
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

    def _registry_findings(self, declared: Mapping[str, frozenset[str]]) -> list[Finding]:
        """The guard audits exactly the declared tables, each leaving out the declared columns."""
        registry = self.registry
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
    sequences: frozenset[str] = frozenset()
    column_acl: Acl = field(default_factory=dict)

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

    @classmethod
    def read(cls, connection: Connection, bootstrap: BootstrapConfig) -> SchemaPrivileges:
        """Read the relation grants and identify sequences in the application schema.

        Without a guard the column grants are read too.
        """
        acl: Acl = defaultdict(lambda: defaultdict(set))
        sequences: set[str] = set()
        rows = connection.execute(_RELATION_ACL, {"schema": bootstrap.schema})
        for row in rows:
            acl[str(row.relname)][str(row.grantee)].add(str(row.privilege_type))
            if row.relkind == "S":
                sequences.add(str(row.relname))
        column_acl: Acl = defaultdict(lambda: defaultdict(set))
        if not bootstrap.is_guarded:
            for row in connection.execute(_COLUMN_ACL, {"schema": bootstrap.schema}):
                column_acl[str(row.relname)][str(row.grantee)].add(str(row.privilege))
        return cls(acl, bootstrap, frozenset(sequences), column_acl)

    def group_findings(self, scoped: ScopedTables) -> list[Finding]:
        """Compare reader and writer grants on scoped tables with the declaration."""
        names = self.bootstrap.names
        findings: list[Finding] = []
        for table in scoped.values():
            expected = {
                names.readers: {p.value for p in table.privileges if p is Privilege.SELECT},
                names.writers: {p.value for p in table.privileges if p in WRITES},
            }
            for group, wanted in expected.items():
                actual = self.acl.get(table.name, {}).get(group, set())
                if actual != wanted:
                    findings.append(diff(table.name, _GROUP_PRIVILEGES, group, wanted, actual))
        return findings

    def closed_findings(self, relations: Collection[str]) -> list[Finding]:
        """Report what the groups or ``PUBLIC`` hold on tables that grant them nothing."""
        names = self.bootstrap.names
        holders = (
            (names.readers, _GROUP_PRIVILEGES),
            (names.writers, _GROUP_PRIVILEGES),
            ("PUBLIC", "grant.undeclared"),
        )
        return [
            diff(relname, check, grantee, set(), held)
            for relname in sorted(relations)
            for grantee, check in holders
            if (held := self.acl.get(relname, {}).get(grantee, set()))
        ]

    def undeclared_findings(self, scoped: ScopedTables) -> list[Finding]:
        """Report the grants on scoped tables that no declaration allows.

        The groups' grants are compared exactly by :meth:`group_findings` and the
        all-rows users' by :meth:`all_rows_findings`; a bypass user holds at most
        the row privileges, and nobody else any.
        """
        names = self.bootstrap.names
        judged = {names.readers, names.writers, *self.bootstrap.all_rows_users}
        rows_only = {privilege.value for privilege in READ_WRITE}
        findings: list[Finding] = []
        for table in sorted(scoped.names):
            for grantee, held in sorted(self.acl.get(table, {}).items()):
                allowed = rows_only if grantee in self.bootstrap.bypass_users else set()
                if grantee not in judged and not held <= allowed:
                    findings.append(diff(table, "grant.undeclared", grantee, allowed, held))
        return findings

    async def sequence_findings(
        self, connection: AsyncConnection, scoped: ScopedTables, models: tuple[type, ...] = ()
    ) -> list[Finding]:
        """Check that writers can use the sequences owned by tables they insert into.

        Args:
            connection: The connection that reads the catalogue.
            scoped: The scoped tables, judged by their declaration.
            models: The models whose unscoped tables are judged too.
        """
        declarations = map(ModelDeclaration, models)
        inserting = scoped.names_granting(Privilege.INSERT) | {
            declared.table_name
            for declared in declarations
            if not declared.is_row_scoped
            and Privilege.INSERT in declared.privileges.get("writers", frozenset())
        }
        writers = self.bootstrap.names.writers
        findings: list[Finding] = []
        for row in await connection.execute(_SERIALS, {"schema": self.bootstrap.schema}):
            table_name, sequence = str(row.table_name), str(row.sequence_name)
            if table_name not in inserting:
                continue
            actual = self.acl.get(sequence, {}).get(writers, set())
            if actual != USAGE:
                findings.append(diff(table_name, "sequence.usage", writers, USAGE, actual))
        return findings

    def bypass_findings(self, audit_relations: frozenset[str]) -> list[Finding]:
        """Compare bypass grants on non-audit relations with their required grants."""
        findings: list[Finding] = []
        for relname, grants in self.acl.items():
            if relname in audit_relations:
                continue
            check, wanted, accepts = self._bypass_expectation(relname)
            for user in self.bootstrap.bypass_users:
                actual = grants.get(user, set())
                if not accepts(wanted, actual):
                    findings.append(diff(relname, check, user, wanted, actual))
        return findings

    def _bypass_expectation(
        self, relname: str
    ) -> tuple[str, set[str], Callable[[set[str], set[str]], bool]]:
        """The check a bypass user's grants on *relname* answer, what it wants, and how to compare.

        The version table wants exactly its privileges; a sequence and any other
        relation want at least theirs.
        """
        if relname == self.bootstrap.names.version_table:
            return "bypass.version_table", set(VERSION_TABLE_PRIVILEGES), operator.eq
        if relname in self.sequences:
            return "bypass.sequence_usage", set(USAGE), operator.le
        return "bypass.privileges", {p.value for p in READ_WRITE}, operator.le

    def all_rows_findings(self, relations: Mapping[str, str]) -> list[Finding]:
        """Each all-rows user holds exactly its privileges on each table and sequence.

        Args:
            relations: The kind of each of the schema's relations, by name, as
                ``pg_class.relkind`` writes it.
        """
        checked = sorted(name for name, kind in relations.items() if kind in ("r", "p", "S"))
        findings: list[Finding] = []
        for user, access in self.bootstrap.all_rows_users.items():
            for relname in checked:
                wanted = self._all_rows_privileges(access, relname, relations[relname])
                held = self.acl.get(relname, {}).get(user, set()) | self.column_acl.get(
                    relname, {}
                ).get(user, set())
                if held != wanted:
                    findings.append(diff(relname, "all_rows.privileges", user, wanted, held))
        return findings

    def _all_rows_privileges(self, access: Access, relname: str, kind: str) -> set[str]:
        grants = ALL_ROWS_GRANTS[access]
        if kind == "S":
            return set(grants.sequences)
        if relname == self.bootstrap.names.version_table:
            return set(grants.version_table)
        return set(grants.tables)

    def global_findings(self, models: tuple[type, ...]) -> list[Finding]:
        """Compare reader and writer grants on global tables with the model.

        A column grant the groups hold, read without a guard, is a difference too.
        """
        groups = {"readers": self.bootstrap.names.readers, "writers": self.bootstrap.names.writers}
        findings: list[Finding] = []
        for model in models:
            declaration = ModelDeclaration(model)
            if declaration.is_row_scoped:
                continue
            table = declaration.table_name
            declared = declaration.privileges
            for group, role in groups.items():
                wanted = {p.value for p in declared.get(group, frozenset())}
                actual = self.acl.get(table, {}).get(role, set())
                if actual != wanted:
                    findings.append(diff(table, "global.privileges", role, wanted, actual))
                if columns := self.column_acl.get(table, {}).get(role, set()):
                    check = "global.column_privileges"
                    findings.append(diff(table, check, role, set(), columns))
        return findings

    async def global_parent_findings(
        self, connection: AsyncConnection, scoped: ScopedTables
    ) -> list[Finding]:
        """Check foreign-key actions and grants on global parents of scoped tables."""
        scoped_names = scoped.names
        groups = (self.bootstrap.names.readers, self.bootstrap.names.writers)
        findings: list[Finding] = []
        for row in await connection.execute(_FOREIGN_KEYS, {"schema": self.bootstrap.schema}):
            child, parent = str(row.child), str(row.parent)
            if child in scoped_names and parent not in scoped_names:
                actions = (str(row.on_delete), str(row.on_update))
                findings.extend(self._action_findings(child, actions))
                findings.extend(self._parent_write_findings(parent, groups))
        return findings

    @staticmethod
    def _action_findings(child: str, actions: tuple[str, str]) -> list[Finding]:
        return [
            Finding(child, "c9.action", "RESTRICT or NO ACTION", action)
            for action in actions
            if action not in ("r", "a")
        ]

    def _parent_write_findings(self, parent: str, groups: tuple[str, str]) -> list[Finding]:
        return [
            diff(parent, "c9.group_write", group, set(), held)
            for group in groups
            if (held := self.acl.get(parent, {}).get(group, set()) & {"UPDATE", "DELETE"})
        ]
