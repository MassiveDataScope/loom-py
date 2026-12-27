"""Checks that the guard in the database is one this release of loom shipped, unaltered.

Everything here reads the catalogue, which every role can read, so the
application user runs it at startup, the bootstrap runs it inside its own
transaction and ``verify`` runs it with any connection. The catalogue of the
guard is compared, category by category, with the digests pinned for the
revision its functions identify; owners are compared exactly with the guard
schema's owner, which must also own both event triggers; every grant and every
function setting is compared exactly. Only the configuration row needs a
privileged reader; ``verify`` checks it.

:class:`GuardCatalog` and :class:`AuditLog` are the reads.
:func:`audit_shape_problems` stays a pure comparison of lines with the
pinned shape.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from loom.core.errors import InvalidUse
from loom.core.model.scoped import ScopedTable, ScopedTables
from loom.stores.sqlalchemy.rls.catalog import (
    CATALOG,
    catalog_lines,
    catalog_parameters,
    guard_parameters,
)
from loom.stores.sqlalchemy.rls.findings import Finding
from loom.stores.sqlalchemy.rls.guard_manifest import (
    AUDIT_LOG_SHAPE,
    CATALOG_CHECKS,
    FUNCTIONS,
    GUARD_REVISIONS,
    OWNER_FUNCTIONS,
    OWNER_TABLES,
    PINNED_SETTINGS,
    GuardRevisions,
    catalog_digest,
)
from loom.stores.sqlalchemy.scoped_ddl import (
    DEFAULT_LOCK_TIMEOUT,
    LOCK_TIMEOUT,
    MISSING_EVENT_TRIGGERS,
    MISSING_EVENT_TRIGGERS_STATE,
    GuardProtection,
    expected_policies,
)

if TYPE_CHECKING:
    from loom.stores.sqlalchemy.rls.audit_verify import AuditState

AUDIT_SHAPE: Final = (
    "WITH log AS (SELECT to_regclass(quote_ident(:schema) || '.audit_log') AS rel) "
    "SELECT line FROM ("
    "SELECT 1 AS kind, a.attnum AS position, a.attname || ' ' "
    "|| format_type(a.atttypid, a.atttypmod) "
    "|| CASE WHEN a.attnotnull THEN ' not null' ELSE '' END AS line "
    "FROM pg_attribute a, log WHERE a.attrelid = log.rel AND a.attnum > 0 AND NOT a.attisdropped "
    "UNION ALL SELECT 2, 0, 'constraint ' || pg_get_constraintdef(c.oid) "
    "FROM pg_constraint c, log WHERE c.conrelid = log.rel "
    "UNION ALL SELECT 3, 0, 'index ' || replace(pg_get_indexdef(i.indexrelid), "
    "quote_ident(:schema) || '.', '') FROM pg_index i, log WHERE i.indrelid = log.rel"
    ") shape ORDER BY kind, position, line"
)
AUDIT_SUPPORTED: Final = (
    "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class c"
    " JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace"
    " WHERE n.nspname = :guard AND c.relname = 'audited_table')"
)
AUDIT_RELATIONS: Final = (
    "SELECT c.relname, c.relkind::text AS relkind FROM pg_class c "
    "WHERE c.relkind IN ('r', 'p', 'S') "
    "AND (c.oid = to_regclass(quote_ident(:schema) || '.audit_log') "
    "OR c.oid IN (SELECT inhrelid FROM pg_inherits "
    "WHERE inhparent = to_regclass(quote_ident(:schema) || '.audit_log')) "
    "OR c.oid IN (SELECT d.objid FROM pg_depend d WHERE d.deptype IN ('a', 'i') "
    "AND d.refobjid = to_regclass(quote_ident(:schema) || '.audit_log')))"
)
AUDIT_REGISTRY: Final = (
    "SELECT c.relname, a.excluded FROM audited_table a JOIN pg_class c ON c.oid = a.rel "
    "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = :schema"
)
AUDIT_READABLE: Final = (
    "SELECT has_table_privilege(to_regclass(quote_ident(:schema) || '.audit_log'), 'SELECT')"
)
SCHEMA_KIND: Final = "schema"
_SCHEMA_PARAM: Final = SCHEMA_KIND
_AUDIT_SHAPE_CHECK: Final = "audit.shape"
_MISSING: Final = "missing"
OWNER_TRIGGER: Final = "loom_deny_owner_dml"
AUDIT_LOG: Final = "audit_log"
AUDIT_HORIZON_MONTHS: Final = 12
ENSURE_AUDIT_PARTITIONS: Final = "SELECT ensure_audit_partitions(CAST(:months AS int))"
EXPIRED_AUDIT_PARTITIONS: Final = (
    "SELECT c.relname FROM audit_partition p JOIN pg_class c ON c.oid = p.rel "
    "CROSS JOIN config cfg WHERE cfg.retention_months IS NOT NULL "
    "AND p.upper_bound "
    "<= (date_trunc('month', now() AT TIME ZONE 'UTC') "
    "- make_interval(months => cfg.retention_months)) AT TIME ZONE 'UTC' "
    "ORDER BY p.upper_bound"
)
OLDEST_EXPIRED_AUDIT_PARTITION: Final = EXPIRED_AUDIT_PARTITIONS + " LIMIT 1"
DROP_EXPIRED_AUDIT_PARTITION: Final = (
    "SELECT drop_expired_audit_partition(CAST(:partition AS text))"
)

_ACCESS_SQL: Final = (
    "WITH g AS (SELECT oid FROM pg_namespace WHERE nspname = :guard) "
    "SELECT o.kind, o.name, o.subject, r.rolname AS owner, o.config, "
    "ARRAY(SELECT coalesce(m.rolname, 'PUBLIC') || ':' || a.privilege_type "
    "FROM aclexplode(o.acl) a LEFT JOIN pg_roles m ON m.oid = a.grantee "
    "WHERE a.grantee <> o.owner ORDER BY 1) AS grants FROM ("
    "SELECT 'schema' AS kind, n.nspname AS name, n.nspname AS subject, n.nspowner AS owner, "
    "coalesce(n.nspacl, acldefault('n', n.nspowner)) AS acl, ARRAY[]::text[] AS config "
    "FROM pg_namespace n JOIN g ON g.oid = n.oid "
    "UNION ALL SELECT 'function', p.proname, "
    "p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ')', p.proowner, "
    "coalesce(p.proacl, acldefault('f', p.proowner)), coalesce(p.proconfig, ARRAY[]::text[]) "
    "FROM pg_proc p JOIN g ON g.oid = p.pronamespace "
    "UNION ALL SELECT 'relation', c.relname, c.relname, c.relowner, "
    "coalesce(c.relacl, acldefault('r', c.relowner)), ARRAY[]::text[] "
    "FROM pg_class c JOIN g ON g.oid = c.relnamespace "
    "UNION ALL SELECT 'type', t.typname, t.typname, t.typowner, "
    "NULL::aclitem[], ARRAY[]::text[] "
    "FROM pg_type t JOIN g ON g.oid = t.typnamespace"
    ") AS o JOIN pg_roles r ON r.oid = o.owner"
)
_LANDING_SQL: Final = (
    "SELECT n.nspname AS schema, r.rolname AS owner FROM pg_namespace n "
    "JOIN pg_roles r ON r.oid = n.nspowner WHERE n.nspname = current_schema()"
)
_ROW_SECURITY_COLUMNS: Final = (
    "SELECT c.relname AS name, c.relrowsecurity AND c.relforcerowsecurity AS forced, "
    "ARRAY(SELECT p.polname::text FROM pg_policy p WHERE p.polrelid = c.oid ORDER BY 1) "
    "AS policies, NOT EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = c.oid "
    "AND NOT p.polpermissive) AS permissive"
)
_OWNER_TRIGGER_COLUMN: Final = (
    ", EXISTS (SELECT 1 FROM pg_trigger t "
    "JOIN pg_proc f ON f.oid = t.tgfoid JOIN pg_namespace fn ON fn.oid = f.pronamespace "
    "WHERE t.tgrelid = c.oid AND t.tgname = :trigger AND t.tgenabled = 'A' "
    "AND f.proname = 'deny_owner_dml' AND fn.nspname = :guard) AS owner_trigger"
)
_NAMED_TABLES: Final = (
    " FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
    "WHERE n.nspname = :schema AND c.relname = ANY (CAST(:names AS text[]))"
)
_SCOPED_TABLES_SQL: Final = _ROW_SECURITY_COLUMNS + _OWNER_TRIGGER_COLUMN + _NAMED_TABLES
_ROW_SECURITY_SQL: Final = _ROW_SECURITY_COLUMNS + _NAMED_TABLES
_AUDIT_SHAPE: Final = text(AUDIT_SHAPE)
_AUDIT_SUPPORTED: Final = text(AUDIT_SUPPORTED)
_AUDIT_RELATIONS: Final = text(AUDIT_RELATIONS)
_AUDIT_REGISTRY: Final = text(AUDIT_REGISTRY)
_AUDIT_READABLE: Final = text(AUDIT_READABLE)
AUDIT_TRIGGER: Final = "loom_audit_record"
AUDIT_TRIGGERS: Final = (
    "SELECT c.relname FROM pg_catalog.pg_trigger g"
    " JOIN pg_catalog.pg_class c ON c.oid = g.tgrelid"
    " JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace"
    " WHERE n.nspname = :schema AND g.tgname = 'loom_audit_record' AND g.tgenabled = 'A'"
)
_AUDIT_TRIGGERS: Final = text(AUDIT_TRIGGERS)
AUDIT_MONTHS_COVERED: Final = (
    "WITH log AS (SELECT to_regclass("
    "quote_ident(coalesce(CAST(:schema AS text), current_schema())) || '.audit_log') AS rel),"
    " parts AS (SELECT c.relname FROM pg_catalog.pg_inherits i"
    " JOIN pg_catalog.pg_class c ON c.oid = i.inhrelid"
    " WHERE i.inhparent = (SELECT rel FROM log)),"
    " months AS (SELECT i, 'audit_log_p' || to_char("
    "date_trunc('month', now() AT TIME ZONE 'UTC') + make_interval(months => i), 'YYYYMM')"
    " AS relname FROM generate_series(0, 36) AS i)"
    " SELECT CASE WHEN (SELECT rel FROM log) IS NULL THEN NULL"
    " ELSE coalesce(min(m.i) FILTER (WHERE m.relname NOT IN (SELECT relname FROM parts)), 37)"
    " END AS covered FROM months m"
)
AUDIT_HORIZON_WARNING_MONTHS: Final = 3
_AUDIT_MONTHS_COVERED: Final = text(AUDIT_MONTHS_COVERED)
_ACCESS: Final = text(_ACCESS_SQL)
_LANDING: Final = text(_LANDING_SQL)
_SCOPED_TABLES: Final = text(_SCOPED_TABLES_SQL)
_ROW_SECURITY: Final = text(_ROW_SECURITY_SQL)
_MISSING_EVENT_TRIGGERS: Final = text(MISSING_EVENT_TRIGGERS)
_ENSURE_AUDIT_PARTITIONS: Final = text(ENSURE_AUDIT_PARTITIONS)
_LOCK_TIMEOUT: Final = text(LOCK_TIMEOUT)
_OLDEST_EXPIRED_AUDIT_PARTITION: Final = text(OLDEST_EXPIRED_AUDIT_PARTITION)
_DROP_EXPIRED_AUDIT_PARTITION: Final = text(DROP_EXPIRED_AUDIT_PARTITION)
_EXPIRED: Final = text(EXPIRED_AUDIT_PARTITIONS)
_EXPECTED_PRIVILEGE: Final = {
    SCHEMA_KIND: ("USAGE", None),
    "function": ("EXECUTE", OWNER_FUNCTIONS),
    "relation": ("SELECT", OWNER_TABLES),
    "type": ("USAGE", frozenset[str]()),
}


@dataclass(frozen=True, slots=True)
class Problem:
    """One way the installed guard, or a scoped table, differs from what loom expects."""

    check: str
    subject: str
    expected: str
    actual: str


@dataclass(frozen=True, slots=True)
class GuardObject:
    """One catalogue object of a guard schema: its owner, grants and settings."""

    kind: str
    name: str
    subject: str
    owner: str
    grants: tuple[str, ...]
    config: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class GuardCatalog:
    """The catalogue of one guard schema, as any role reads it."""

    guard: str
    lines: Mapping[str, tuple[str, ...]]
    objects: tuple[GuardObject, ...]
    missing_event_triggers: tuple[str, ...]

    @classmethod
    async def read(cls, connection: AsyncConnection, guard: str) -> GuardCatalog:
        """Read ``guard``'s catalogue, and its grants when its functions are installed.

        A guard with no functions is not installed: the grants and the event
        triggers are left unread, as the check that used to return before them.

        Args:
            connection: Any role's connection; the catalogue is readable by all.
            guard: The guard schema's name.
        """
        rows = await connection.execute(CATALOG, catalog_parameters(guard, CATALOG_CHECKS))
        raw = catalog_lines(rows)
        lines = {check: tuple(raw[check]) for check in CATALOG_CHECKS}
        if not lines[FUNCTIONS]:
            return cls(guard, lines, (), ())
        access = await connection.execute(_ACCESS, guard_parameters(guard))
        triggers = await connection.execute(_MISSING_EVENT_TRIGGERS, guard_parameters(guard))
        return cls(
            guard,
            lines,
            tuple(
                GuardObject(
                    kind=str(row.kind),
                    name=str(row.name),
                    subject=str(row.subject),
                    owner=str(row.owner),
                    grants=tuple(str(grant) for grant in row.grants),
                    config=tuple(str(item) for item in row.config),
                )
                for row in access
            ),
            tuple(str(row[0]) for row in triggers),
        )

    def problems(
        self,
        *,
        owner: str,
        installer: str | None = None,
        revisions: GuardRevisions = GUARD_REVISIONS,
    ) -> list[Problem]:
        """How this guard differs from a released one; empty when it matches.

        ``owner`` is the application schema's owner role, the only grantee the
        guard knows. With ``installer`` the guard's owner must be that role.
        A guard with no functions reports only that, and nothing else.

        Args:
            owner: The application schema's owner role.
            installer: The role that installed the guard, when the caller knows it.
            revisions: The guard revisions the catalogue is judged against.
        """
        if not self.lines.get(FUNCTIONS):
            return [Problem("guard.functions", self.guard, "installed", _MISSING)]
        problems = self._catalog_problems(revisions)
        problems += self._owner_problems(installer)
        problems += self._access_problems(owner)
        problems += [
            Problem("guard.event_triggers", name, "enabled always", MISSING_EVENT_TRIGGERS_STATE)
            for name in self.missing_event_triggers
        ]
        return problems

    def _catalog_problems(self, revisions: GuardRevisions) -> list[Problem]:
        """Compare each catalogue category with the revision its functions identify."""
        number = revisions.identify(catalog_digest(self.lines.get(FUNCTIONS, ())))
        revision = revisions.revision(number)
        problems = [
            Problem(f"guard.{check}", self.guard, revision.catalog[check], actual)
            for check in CATALOG_CHECKS
            if (actual := catalog_digest(self.lines.get(check, ()))) != revision.catalog[check]
        ]
        if number is not None and number < revisions.minimum_compatible:
            problems.append(
                Problem(
                    "guard.revision",
                    self.guard,
                    f">= {revisions.minimum_compatible}",
                    str(number),
                )
            )
        return problems

    def _owner_problems(self, installer: str | None) -> list[Problem]:
        """Every guard object must belong to the guard schema's owner, and that to ``installer``."""
        schema_owner = next((row.owner for row in self.objects if row.kind == SCHEMA_KIND), None)
        expected = installer or schema_owner
        return [
            Problem("guard.owner", row.subject, str(expected), row.owner)
            for row in self.objects
            if row.owner != expected
        ]

    def _access_problems(self, owner: str) -> list[Problem]:
        """Compare every grant and every function setting of the guard exactly."""
        problems: list[Problem] = []
        search_path = f"search_path=pg_catalog, {self.guard}, pg_temp"
        for row in self.objects:
            privilege, granted_to_owner = _EXPECTED_PRIVILEGE[row.kind]
            allowed = granted_to_owner is None or row.name in granted_to_owner
            expected = {f"{owner}:{privilege}"} if allowed else set()
            if set(row.grants) != expected:
                problems.append(
                    Problem(
                        f"guard.{row.kind}_grants",
                        row.subject,
                        str(sorted(expected)),
                        str(sorted(row.grants)),
                    )
                )
            settings = [*PINNED_SETTINGS.get(row.name, ()), search_path]
            if row.kind == "function" and list(row.config) != settings:
                problems.append(
                    Problem(
                        "guard.function_config", row.subject, str(settings), str(list(row.config))
                    )
                )
        return problems

    async def table_problems(
        self,
        connection: AsyncConnection,
        *,
        schema: str,
        scoped: ScopedTables,
    ) -> list[Problem]:
        """Compare every scoped model table with its canonical protection in the catalogue.

        Uses this catalog's guard name. A table the catalogue does not have is
        missing; one it has is compared on forced row-level security, policy
        names, permissiveness and the owner trigger.
        """
        parameters = {
            **guard_parameters(self.guard),
            _SCHEMA_PARAM: schema,
            "trigger": OWNER_TRIGGER,
            "names": sorted(scoped.names),
        }
        rows = await connection.execute(_SCOPED_TABLES, parameters)
        return RowSecurity.compare(rows, scoped, self._protection_problems)

    @staticmethod
    def _protection_problems(row: Any, table: ScopedTable) -> list[Problem]:
        """How ``row`` differs from the protection ``table`` declares; empty when it matches."""
        problems = RowSecurity.problems(row, table)
        if not row.owner_trigger:
            problems.append(
                Problem("table.owner_trigger", table.name, "enabled always, guard function", "no")
            )
        return problems


class RowSecurity:
    """The row-level security of scoped tables, as the catalogue holds it for any role."""

    @classmethod
    async def table_problems(
        cls, connection: AsyncConnection, *, schema: str, scoped: ScopedTables
    ) -> list[Problem]:
        """Compare every scoped table of ``schema`` with its declaration, without a guard.

        A table the catalogue does not have is missing; one it has is compared
        on forced row-level security, policy names and permissiveness.
        """
        parameters = {_SCHEMA_PARAM: schema, "names": sorted(scoped.names)}
        rows = await connection.execute(_ROW_SECURITY, parameters)
        return cls.compare(rows, scoped, cls.problems)

    @staticmethod
    def compare(
        rows: Iterable[Any],
        scoped: ScopedTables,
        judge: Callable[[Any, ScopedTable], list[Problem]],
    ) -> list[Problem]:
        """``judge`` each scoped table's row of ``rows``; a table without a row is missing."""
        found = {str(row.name): row for row in rows}
        problems: list[Problem] = []
        for table in scoped.values():
            row = found.get(table.name)
            if row is None:
                problems.append(Problem("table.missing", table.name, "present", _MISSING))
            else:
                problems += judge(row, table)
        return problems

    @staticmethod
    def problems(row: Any, table: ScopedTable) -> list[Problem]:
        """How ``row``'s row-level security differs from what ``table`` declares."""
        expected = expected_policies(GuardProtection.privilege_names(table.privileges))
        actual = {str(policy) for policy in row.policies}
        checks = (
            ("table.rls", bool(row.forced), "forced row-level security", "not forced"),
            ("table.policies", actual == expected, str(sorted(expected)), str(sorted(actual))),
            ("table.permissive", bool(row.permissive), "permissive policies", "restrictive"),
        )
        return [
            Problem(check, table.name, wanted, got)
            for check, passed, wanted, got in checks
            if not passed
        ]


@dataclass(frozen=True, slots=True, eq=False)
class AuditLog:
    """The audit log on one connection.

    Partition changes follow the guard already first on that connection: the
    statements name the guard's own functions and take no schema, so the log
    that runs them is built with :meth:`on` and no schema. A read names
    ``schema`` when the caller has one; ``None`` is ``current_schema()`` in
    the months query. The revision check takes the guard schema itself.

    The caller's transaction stays the caller's. The lock timeout is set
    inside ``ensure_partitions``, and retention drops at most one partition.
    A revision check names its guard schema on :meth:`startup_problems`.
    """

    connection: AsyncConnection
    schema: str | None = None

    @classmethod
    def on(cls, connection: AsyncConnection, *, schema: str | None = None) -> AuditLog:
        """The log ``connection`` reaches.

        Args:
            connection: The connection the log reads or changes. It stays the
                caller's, including its transaction.
            schema: The application schema a read names. ``None`` selects
                ``current_schema()`` in the months query.
        """
        return cls(connection, schema)

    async def ensure_partitions(self) -> int:
        """Cover the next :data:`AUDIT_HORIZON_MONTHS` months; return how many partitions were made.

        Idempotent and cheap when nothing is missing: the guard takes its own
        lock and touches the log only to create a missing month. Meant for a
        scheduler (EventBridge Scheduler, pg_cron) between deploys. The guard
        is already first on this connection's path, inside the caller's transaction.
        """
        await self.connection.execute(_LOCK_TIMEOUT, {"lock": DEFAULT_LOCK_TIMEOUT})
        created = await self.connection.execute(
            _ENSURE_AUDIT_PARTITIONS, {"months": AUDIT_HORIZON_MONTHS}
        )
        return int(created.scalar_one())

    async def drop_expired_partition(self) -> str | None:
        """Drop the oldest audit partition past the configured retention; return its name.

        One partition per call, so a wrong retention costs at most one month
        before someone notices. ``None`` when nothing is expired or no
        retention is configured. The guard re-checks the retention and refuses
        a partition within it, whatever this query found. The guard is already
        first on this connection's path, inside the caller's transaction.
        """
        oldest = (await self.connection.execute(_OLDEST_EXPIRED_AUDIT_PARTITION)).scalar()
        if oldest is None:
            return None
        await self.connection.execute(_DROP_EXPIRED_AUDIT_PARTITION, {"partition": oldest})
        return str(oldest)

    async def months_covered(self) -> int | None:
        """Consecutive UTC months from this one the log has partitions for.

        ``None`` when the log is absent. A missing ``schema`` asks the query
        for ``current_schema()``.
        """
        covered = (
            await self.connection.execute(_AUDIT_MONTHS_COVERED, {_SCHEMA_PARAM: self.schema})
        ).scalar()
        return None if covered is None else int(covered)

    async def state(self, guard: str) -> AuditState:
        """Read the audit state, or return an empty state for an older guard.

        Raises:
            InvalidUse: When the guard supports audit and no schema was supplied.
        """
        from loom.stores.sqlalchemy.rls.audit_verify import AuditState

        if not (await self.connection.execute(_AUDIT_SUPPORTED, {"guard": guard})).scalar():
            return AuditState()
        in_schema = {_SCHEMA_PARAM: self._named_schema}
        relations = list(await self.connection.execute(_AUDIT_RELATIONS, in_schema))
        registry = await self.connection.execute(_AUDIT_REGISTRY, in_schema)
        expired = await self.connection.execute(_EXPIRED)
        return AuditState(
            is_supported=True,
            relations=frozenset(str(row.relname) for row in relations),
            sequences=frozenset(str(row.relname) for row in relations if row.relkind == "S"),
            registry={str(row.relname): frozenset(row.excluded or ()) for row in registry},
            months_covered=(await self.months_covered() or 0),
            expired=tuple(str(row.relname) for row in expired),
        )

    async def shape_findings(self) -> list[Finding]:
        """Compare the audit log's columns, constraints and indexes with the pinned shape.

        Raises:
            InvalidUse: When no schema was supplied.
        """
        parameters = {_SCHEMA_PARAM: self._named_schema}
        lines = [str(row.line) for row in await self.connection.execute(_AUDIT_SHAPE, parameters)]
        return [
            Finding.from_problem(problem, table=AUDIT_LOG)
            for problem in audit_shape_problems(lines)
        ]

    async def startup_problems(self, *, audited: bool, guard: str) -> list[Problem]:
        """The audit log's revision, shape and read access, as any role sees them.

        A readable log is reported here, with the shape, even when other
        startup checks also differ. The trigger check is separate: it runs
        only once the rest is clean. ``guard`` is the guard schema the
        revision check reads; the check does not run without it.
        """
        parameters = {_SCHEMA_PARAM: self._named_schema}
        if audited and (older := await self._older_than_audit(guard)):
            return [older]
        shape = [str(row.line) for row in await self.connection.execute(_AUDIT_SHAPE, parameters)]
        if not shape and not audited:
            return []
        return audit_shape_problems(shape) + await self._read_problems(shape, parameters)

    async def trigger_problems(self, recording: Sequence[str]) -> list[Problem]:
        """A problem per table in ``recording`` without its enabled audit trigger."""
        parameters = {_SCHEMA_PARAM: self._named_schema}
        if not recording:
            return []
        rows = await self.connection.execute(_AUDIT_TRIGGERS, parameters)
        present = {str(row.relname) for row in rows}
        return [
            Problem("audit.trigger", name, f"{AUDIT_TRIGGER} enabled", _MISSING)
            for name in recording
            if name not in present
        ]

    @property
    def _named_schema(self) -> str:
        """The explicit schema required by catalog checks.

        Raises:
            InvalidUse: When the log was built without ``schema``.
        """
        if self.schema is None:
            raise InvalidUse(
                "the audit log's startup checks name their schema: "
                "build it with AuditLog.on(connection, schema=...)"
            )
        return self.schema

    async def _older_than_audit(self, guard: str) -> Problem | None:
        """A problem when the installed guard predates the audit log's revision."""
        if (await self.connection.execute(_AUDIT_SUPPORTED, guard_parameters(guard))).scalar():
            return None
        return Problem(
            "audit.guard_revision",
            guard,
            f"revision {GUARD_REVISIONS.audit_revision}",
            "older",
        )

    async def _read_problems(
        self, shape: Sequence[str], parameters: Mapping[str, str | None]
    ) -> list[Problem]:
        """A problem when the connecting role can read an existing audit log."""
        if shape and (await self.connection.execute(_AUDIT_READABLE, parameters)).scalar():
            return [Problem("audit.read", AUDIT_LOG, "only the auditor reads", "readable")]
        return []


def audit_shape_problems(lines: Sequence[str]) -> list[Problem]:
    """Compare the audit log's columns, constraints and indexes with the pinned shape.

    Empty when they match; the problem lists only the lines that differ.
    """
    if not lines:
        return [Problem(_AUDIT_SHAPE_CHECK, AUDIT_LOG, "the pinned shape", _MISSING)]
    if tuple(lines) == AUDIT_LOG_SHAPE:
        return []
    missing = _absent(AUDIT_LOG_SHAPE, lines)
    extra = _absent(lines, AUDIT_LOG_SHAPE)
    if not (missing or extra):
        return [Problem(_AUDIT_SHAPE_CHECK, AUDIT_LOG, "the pinned order", "reordered")]
    return [Problem(_AUDIT_SHAPE_CHECK, AUDIT_LOG, missing or "nothing else", extra or "none")]


def _absent(wanted: Sequence[str], held: Sequence[str]) -> str:
    """The lines of ``wanted`` that ``held`` lacks, joined; empty when none."""
    return "; ".join(line for line in wanted if line not in held)
