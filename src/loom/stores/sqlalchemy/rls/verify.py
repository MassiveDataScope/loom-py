"""Verify what the guard's assertion cannot require: presence, not only absence.

The assertion forbids excess at every DDL; ``StoreSchema.verify`` adds
:class:`~loom.stores.sqlalchemy.rls.schema_review.SchemaReview`, which compares
the catalogue with the models, and requires that every group, bypass user and
global table holds exactly what the model and the declaration say, that
memberships match each user's access and no undeclared role is a member of a
group, that every scoped model table is registered and protected canonically,
and that the guard installed in the database is one this release of loom
shipped: same catalogue, owners, grants and settings, and the configuration the
declaration describes.

The audit log, when it exists, must be readable by the auditor role alone,
its audited tables and exclusions must be the model's, this month's and the
next month's partitions must exist, and only declared operators may be
members of the auditor role. Partitions past the retention are listed in
:attr:`Report.expired_audit_partitions`; they are not drift.
"""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection

from loom.core.model.introspection import ModelDeclaration
from loom.stores.sqlalchemy.engine import StoreEngine
from loom.stores.sqlalchemy.rls.config import Access, BootstrapConfig
from loom.stores.sqlalchemy.rls.findings import Finding, diff
from loom.stores.sqlalchemy.rls.integrity import AuditLog, GuardCatalog
from loom.stores.sqlalchemy.rls.registry import GuardRegistry
from loom.stores.sqlalchemy.rls.schema_review import SchemaReview
from loom.stores.sqlalchemy.scoped_ddl import GuardSearchPath

if TYPE_CHECKING:
    from loom.stores.sqlalchemy.alembic import StoreSchema

GUARD_CONFIG: Final = (
    "SELECT app_schema, owner_role, migrator_role, readers_role, writers_role, version_table, "
    "data_version_table, installer, users::text AS users, "
    "to_jsonb(config) -> 'auditor_role' AS auditor_role, "
    "to_jsonb(config) -> 'retention_months' AS retention_months FROM config"
)
MEMBERS: Final = (
    "SELECT m.rolname AS member, r.rolname AS role, r.rolbypassrls, m.rolsuper, "
    "COALESCE((to_jsonb(am) ->> 'inherit_option')::boolean, m.rolinherit) AS inherits, "
    "COALESCE(m.rolcreaterole AND NOT (to_jsonb(am) ->> 'inherit_option')::boolean "
    "AND NOT (to_jsonb(am) ->> 'set_option')::boolean, false) AS only_administers "
    "FROM pg_auth_members am JOIN pg_roles m ON m.oid = am.member "
    "JOIN pg_roles r ON r.oid = am.roleid"
)
_GUARD_CONFIG: Final = text(GUARD_CONFIG)
_MEMBERS: Final = text(MEMBERS)
_UNREVIEWED_PROTECTION: Final = frozenset({"table.missing", "table.owner_trigger"})


@dataclass(frozen=True, slots=True)
class Report:
    """The outcome of ``StoreSchema.verify``; ``ok`` when nothing differs.

    ``expired_audit_partitions`` names the audit log's partitions past the
    configured retention, which ``loom schema audit drop-expired`` may drop.
    """

    ok: bool
    findings: tuple[Finding, ...]
    expired_audit_partitions: tuple[str, ...] = ()

    @property
    def failed_checks(self) -> frozenset[str]:
        """The names of the checks that found a difference."""
        return frozenset(finding.check for finding in self.findings)


@dataclass(frozen=True, slots=True)
class _StoreVerifier:
    """Compare a connected store with its declaration and bootstrap policy."""

    connection: AsyncConnection
    schema: StoreSchema
    bootstrap: BootstrapConfig
    path: GuardSearchPath

    @classmethod
    async def verify(cls, url: str, schema: StoreSchema) -> Report:
        """Compare the database with the application's declaration.

        The privileged reader's URL uses the store's driver arguments.

        Raises:
            ConfigError: When the URL does not fit the store section.
        """
        bootstrap = schema.bootstrap
        if bootstrap is None:
            return Report(ok=True, findings=())
        database = schema.database_at(url, source="url")
        async with StoreEngine(database).connect() as connection:
            if not bootstrap.is_guarded:
                return await _OwnerVerifier(connection, schema, bootstrap).inspect()
            path = GuardSearchPath.from_bootstrap(bootstrap)
            return await cls(connection, schema, bootstrap, path)._inspect()

    async def _inspect(self) -> Report:
        await self.connection.run_sync(self.path.put_guard_first)
        row = (await self.connection.execute(_GUARD_CONFIG)).one_or_none()
        catalog = await GuardCatalog.read(self.connection, self.bootstrap.require_guard())
        findings = self._guard_integrity(row, catalog)
        log = AuditLog.on(self.connection, schema=self.bootstrap.schema)
        audit = await log.state(self.bootstrap.require_guard())
        findings += audit.findings(self.schema.recording_audit_tables)
        if audit.relations or self.schema.audited:
            findings += await log.shape_findings()
        findings += await self._registry()
        findings += await self._protection(catalog)
        findings += await self._assertion()
        review = await self.connection.run_sync(SchemaReview.read, self.schema)
        findings += review.findings()
        privileges = review.privileges
        findings += await privileges.sequence_findings(self.connection, self.schema.scoped)
        findings += privileges.audit_findings(audit)
        findings += privileges.bypass_findings(audit.relations)
        findings += privileges.global_findings(self.schema.models)
        findings += await privileges.global_parent_findings(self.connection, self.schema.scoped)
        memberships = await _RoleMemberships.read(self.connection, self.bootstrap)
        findings += memberships.findings()
        return Report(
            ok=not findings, findings=tuple(findings), expired_audit_partitions=audit.expired
        )

    def _guard_integrity(self, row: Any, catalog: GuardCatalog) -> list[Finding]:
        installer = None if row is None else str(row.installer)
        problems = catalog.problems(owner=self.bootstrap.roles.owner, installer=installer)
        return [Finding.from_problem(problem) for problem in problems] + self._config_findings(row)

    def _config_findings(self, row: Any) -> list[Finding]:
        names = self.bootstrap.names
        expected = (
            self.bootstrap.schema,
            self.bootstrap.roles.owner,
            self.bootstrap.roles.migrator,
            names.readers,
            names.writers,
            names.version_table,
            names.data_version_table,
            self._users(self.bootstrap.document()["users"]),
        )
        actual = None if row is None else (*row[:7], self._users(json.loads(row.users)))
        findings: list[Finding] = []
        if actual != expected:
            findings.append(Finding(None, "guard.config", str(expected), str(actual)))
        return findings + self._audit_config_findings(row)

    @staticmethod
    def _users(users: Any) -> list[tuple[str, bool, str]]:
        return sorted((str(u["name"]), bool(u["login"]), str(u["access"])) for u in users)

    def _audit_config_findings(self, row: Any) -> list[Finding]:
        """The guard's auditor role and retention are the declared ones; nothing without a row."""
        if row is None:
            return []
        audit = (self.bootstrap.auditor_role, self.bootstrap.audit_retention_months)
        held = (row.auditor_role, row.retention_months)
        if held == audit:
            return []
        return [Finding(None, "guard.audit_config", str(audit), str(held))]

    async def _registry(self) -> list[Finding]:
        """Every scoped model table is registered, and nothing else but their partitions.

        A partition is not in the model: it counts when its parent is a
        partitioned scoped table of the model, and must carry its parent's scopes
        and privileges.
        """
        registry = await self.connection.run_sync(GuardRegistry.read, schema=self.bootstrap.schema)
        drift = registry.drift(self.schema.scoped)
        findings = [
            Finding(table.name, "partition.registration", f"scopes of {table.parent}", "different")
            for table in registry.tables
            if table.name not in drift.registered and not table.as_parent
        ]
        if drift:
            findings.append(
                diff(None, "registry", "registered tables", drift.expected, drift.registered)
            )
        return findings

    async def _protection(self, catalog: GuardCatalog) -> list[Finding]:
        problems = await catalog.table_problems(
            self.connection, schema=self.bootstrap.schema, scoped=self.schema.scoped
        )
        return [
            Finding.from_problem(problem, table=problem.subject)
            for problem in problems
            if problem.check in _UNREVIEWED_PROTECTION
        ]

    async def _assertion(self) -> list[Finding]:
        try:
            await self.connection.run_sync(self.path.assert_schema)
        except DBAPIError as exc:
            await self.connection.rollback()
            return [Finding(None, "assertion", "passes", str(exc.orig))]
        return []


@dataclass(frozen=True, slots=True)
class _OwnerVerifier:
    """Compare a store without a guard with its declaration; nothing of a guard is read."""

    connection: AsyncConnection
    schema: StoreSchema
    bootstrap: BootstrapConfig

    async def inspect(self) -> Report:
        review = await self.connection.run_sync(SchemaReview.read, self.schema)
        findings = self._missing_tables(review) + review.findings()
        privileges = review.privileges
        findings += await privileges.sequence_findings(self.connection, self.schema.scoped)
        findings += privileges.global_findings(self._absent_models(review))
        findings += await privileges.global_parent_findings(self.connection, self.schema.scoped)
        memberships = await _RoleMemberships.read(self.connection, self.bootstrap)
        findings += memberships.findings()
        return Report(ok=not findings, findings=tuple(findings))

    def _missing_tables(self, review: SchemaReview) -> list[Finding]:
        """The declared scoped tables the database lacks, which the review does not judge."""
        return [
            Finding(name, "table.missing", f"{name}: present", f"{name}: missing")
            for name in sorted(set(self.schema.scoped.names) - review.table_names)
        ]

    def _absent_models(self, review: SchemaReview) -> tuple[type, ...]:
        """The models whose table the database lacks, whose grants the review does not judge."""
        present = review.table_names
        return tuple(
            model
            for model in self.schema.models
            if ModelDeclaration(model).table_name not in present
        )


@dataclass(frozen=True, slots=True)
class _RoleMemberships:
    """Role memberships and inheritance compared against one bootstrap policy."""

    rows: list[Any]
    roles_by_member: dict[str, set[str]]
    inheritance: dict[tuple[str, str], bool]
    bypassrls_roles: set[str]
    bootstrap: BootstrapConfig

    @classmethod
    async def read(
        cls, connection: AsyncConnection, bootstrap: BootstrapConfig
    ) -> _RoleMemberships:
        rows = list(await connection.execute(_MEMBERS))
        roles_by_member: dict[str, set[str]] = defaultdict(set)
        inheritance: dict[tuple[str, str], bool] = {}
        for row in rows:
            member, role = str(row.member), str(row.role)
            roles_by_member[member].add(role)
            inheritance[member, role] = bool(row.inherits)
        bypassrls_roles = {str(row.role) for row in rows if row.rolbypassrls}
        return cls(rows, roles_by_member, inheritance, bypassrls_roles, bootstrap)

    def findings(self) -> list[Finding]:
        """Report access, undeclared roles, inheritance, bypass and auditor drift in order."""
        return (
            self._access_memberships()
            + self._undeclared_members()
            + self._migrator_inherits()
            + self._privileged_bypassrls()
            + self._auditor_members()
        )

    def _groups_of(self, access: Access) -> set[str]:
        """The schema groups a user of ``access`` is a member of."""
        readers, writers = self.bootstrap.names.readers, self.bootstrap.names.writers
        by_access: Mapping[Access, set[str]] = {"read": {readers}, "write": {readers, writers}}
        return by_access.get(access, set())

    def _access_memberships(self) -> list[Finding]:
        """Each user is in its groups; the schema review judges the all-rows users."""
        groups = {self.bootstrap.names.readers, self.bootstrap.names.writers}
        findings: list[Finding] = []
        for user, spec in self.bootstrap.database_users.items():
            if spec.reaches_all_rows:
                continue
            wanted = self._groups_of(spec.access)
            actual = self.roles_by_member[user] & groups
            if actual != wanted:
                findings.append(diff(None, "membership.access", user, wanted, actual))
        return findings

    def _undeclared_members(self) -> list[Finding]:
        """Nobody undeclared is in a group.

        From Postgres 16 whoever creates a role is recorded as a member that
        administers it without its privileges, which is not reported.
        """
        groups = {self.bootstrap.names.readers, self.bootstrap.names.writers}
        declared = {
            user
            for user, spec in self.bootstrap.database_users.items()
            if spec.reaches_all_rows or self._groups_of(spec.access)
        }
        undeclared = {
            f"{row.member} in {row.role}"
            for row in self.rows
            if str(row.role) in groups
            and str(row.member) not in declared
            and not (row.rolsuper or row.only_administers)
        }
        if undeclared:
            return [diff(None, "membership.undeclared", "group members", set(), undeclared)]
        return []

    def _migrator_inherits(self) -> list[Finding]:
        """The migrator acts as the schema's owner only through SET ROLE, never by inheritance."""
        owner, migrator = self.bootstrap.roles.owner, self.bootstrap.roles.migrator
        if not self.inheritance.get((migrator, owner), False):
            return []
        return [
            Finding(
                None, "migrator.inherit", f"{migrator} inherits nothing from {owner}", "inherits"
            )
        ]

    def _privileged_bypassrls(self) -> list[Finding]:
        """Neither the schema's owner nor the migrator belongs to a role that bypasses RLS."""
        return [
            diff(None, "bypass.membership", role, set(), held)
            for role in (self.bootstrap.roles.owner, self.bootstrap.roles.migrator)
            if (held := self.roles_by_member[role] & self.bypassrls_roles)
        ]

    def _auditor_members(self) -> list[Finding]:
        """No login the application or the deploy uses can read the audit log."""
        auditor = self.bootstrap.auditor_role
        forbidden = {
            self.bootstrap.roles.owner,
            self.bootstrap.roles.migrator,
            *self.bootstrap.database_users,
        }
        members = {
            member for member, roles in self.roles_by_member.items() if auditor in roles
        } & forbidden
        if not members:
            return []
        return [diff(None, "auditor.membership", auditor, set(), members)]
