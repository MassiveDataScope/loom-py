"""Compare the Postgres catalogue with what the application's models declare.

The expected side comes from the store's models and bootstrap declaration and
the actual side from ``pg_catalog``; nothing of the guard is read. Policy
expressions are compared as Postgres prints them: each expected expression is
added as a check constraint to an empty temporary table with the same scope
columns, inside a savepoint that is always rolled back.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Final

from sqlalchemy import Connection, String, text

from loom.core.config import ConfigError
from loom.core.model.privilege import READ_WRITE, Privilege
from loom.core.model.scoped import ScopeColumn, ScopedTable, ScopedTables
from loom.stores.sqlalchemy.rls.audit_verify import SchemaPrivileges
from loom.stores.sqlalchemy.rls.findings import Finding, diff
from loom.stores.sqlalchemy.rls.provider import SCOPE_PREFIX
from loom.stores.sqlalchemy.scoped_ddl import GuardProtection, expected_policies

if TYPE_CHECKING:
    from loom.stores.sqlalchemy.alembic import StoreSchema
    from loom.stores.sqlalchemy.rls.config import BootstrapConfig

SCHEMA_OWNER: Final = (
    "SELECT r.rolname FROM pg_namespace n JOIN pg_roles r ON r.oid = n.nspowner "
    "WHERE n.nspname = :schema"
)
RELATIONS: Final = (
    "SELECT c.relname AS name, c.relkind::text AS kind, r.rolname AS owner, "
    "r.rolbypassrls OR r.rolsuper AS privileged_owner, "
    "c.relrowsecurity AS has_rls, c.relforcerowsecurity AS is_forced, "
    "EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = c.oid) AS has_policies, "
    "(SELECT pc.relname FROM pg_inherits i JOIN pg_class pc ON pc.oid = i.inhparent "
    "WHERE i.inhrelid = c.oid AND pc.relnamespace = c.relnamespace LIMIT 1) AS parent, "
    "ARRAY(SELECT a.attname::text FROM pg_attribute a WHERE a.attrelid = c.oid "
    "AND a.attacl IS NOT NULL ORDER BY 1) AS granted_columns, "
    "ARRAY(SELECT w.rulename::text FROM pg_rewrite w WHERE w.ev_class = c.oid "
    "AND w.rulename <> '_RETURN' ORDER BY 1) AS rules "
    "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
    "JOIN pg_roles r ON r.oid = c.relowner "
    "WHERE n.nspname = :schema AND c.relkind IN ('r', 'p', 'v', 'm', 'S') ORDER BY c.relname"
)
COLUMNS: Final = (
    "SELECT c.relname AS table_name, a.attname AS name, a.attnum AS number, "
    "format_type(a.atttypid, NULL) AS type "
    "FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid "
    "JOIN pg_namespace n ON n.oid = c.relnamespace "
    "WHERE n.nspname = :schema AND c.relkind IN ('r', 'p') "
    "AND a.attnum > 0 AND NOT a.attisdropped"
)
UNIQUE_INDEXES: Final = (
    "SELECT t.relname AS table_name, x.relname AS name, "
    "(i.indkey::int2[])[0:i.indnkeyatts - 1] AS keys "
    "FROM pg_index i JOIN pg_class t ON t.oid = i.indrelid "
    "JOIN pg_class x ON x.oid = i.indexrelid JOIN pg_namespace n ON n.oid = t.relnamespace "
    "WHERE n.nspname = :schema AND (i.indisunique OR i.indisexclusion) "
    "AND NOT EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhrelid = x.oid) ORDER BY x.relname"
)
SCHEMA_FOREIGN_KEYS: Final = (
    "SELECT con.conname AS name, c.relname AS child, p.relname AS parent, "
    "con.confdeltype::text AS on_delete, con.confupdtype::text AS on_update, "
    "con.conkey AS child_keys, con.confkey AS parent_keys "
    "FROM pg_constraint con JOIN pg_class c ON c.oid = con.conrelid "
    "JOIN pg_class p ON p.oid = con.confrelid "
    "JOIN pg_namespace n ON n.oid = c.relnamespace AND n.oid = p.relnamespace "
    "WHERE con.contype = 'f' AND con.conparentid = 0 AND n.nspname = :schema "
    "ORDER BY con.conname"
)
POLICIES: Final = (
    "SELECT p.polname AS name, CASE p.polcmd WHEN 'r' THEN 'SELECT' WHEN 'a' THEN 'INSERT' "
    "WHEN 'w' THEN 'UPDATE' WHEN 'd' THEN 'DELETE' ELSE 'ALL' END AS command, "
    "ARRAY(SELECT coalesce(r.rolname, 'PUBLIC')::text FROM unnest(p.polroles) AS o(oid) "
    "LEFT JOIN pg_roles r ON r.oid = o.oid ORDER BY 1) AS roles, "
    "p.polpermissive AS permissive, pg_get_expr(p.polqual, p.polrelid) AS using_clause, "
    "pg_get_expr(p.polwithcheck, p.polrelid) AS check_clause "
    "FROM pg_policy p WHERE p.polrelid = to_regclass(:relation)"
)
_PROBE: Final = "pg_temp.loom_policy_probe"
CREATE_PROBE: Final = "CREATE TEMP TABLE loom_policy_probe ({columns})"
ADD_PROBE_CHECK: Final = f"ALTER TABLE {_PROBE} ADD CONSTRAINT {{name}} CHECK ({{predicate}})"
PROBE_CHECKS: Final = (
    "SELECT conname AS name, pg_get_expr(conbin, conrelid) AS expression "
    "FROM pg_constraint WHERE conrelid = to_regclass(:relation) AND contype = 'c'"
)

_SCHEMA_OWNER: Final = text(SCHEMA_OWNER)
_RELATIONS: Final = text(RELATIONS)
_COLUMNS: Final = text(COLUMNS)
_UNIQUE_INDEXES: Final = text(UNIQUE_INDEXES)
_SCHEMA_FOREIGN_KEYS: Final = text(SCHEMA_FOREIGN_KEYS)
_POLICIES: Final = text(POLICIES)
_PROBE_CHECKS: Final = text(PROBE_CHECKS)

_TABLE_KINDS: Final = frozenset({"r", "p"})
_READS: Final = "loom_reads"
_WRITES: Final = "loom_writes"
_USING_COMMANDS: Final = frozenset({"SELECT", "UPDATE", "DELETE"})
_CHECK_COMMANDS: Final = frozenset({"INSERT", "UPDATE"})
_KEPT_ACTIONS: Final = frozenset({"n", "d"})

_Policies = Mapping[str, tuple[Any, ...]]


@dataclass(frozen=True, slots=True)
class _Column:
    """A column as the catalogue numbers and types it."""

    number: int
    type: str


@dataclass(frozen=True, slots=True)
class _PolicyProbe:
    """The policies of one schema's tables and the ones their declarations expect."""

    connection: Connection
    schema: str

    def actual(self, table: str) -> _Policies:
        """The policies the schema's ``table`` holds, by name."""
        rows = self.connection.execute(_POLICIES, {"relation": self._qualified(table)})
        return {
            str(row.name): (
                str(row.command),
                tuple(row.roles),
                bool(row.permissive),
                row.using_clause,
                row.check_clause,
            )
            for row in rows
        }

    def expected(self, table: ScopedTable, columns: Mapping[str, _Column]) -> _Policies:
        """The policies ``table`` declares, their expressions as Postgres prints them."""
        printed = self._printed(table, columns)
        policies: dict[str, tuple[Any, ...]] = {}
        for name in expected_policies(GuardProtection.privilege_names(table.privileges)):
            command = name.removeprefix("loom_").upper()
            predicate = printed[_READS if command == Privilege.SELECT.value else _WRITES]
            policies[name] = (
                command,
                ("PUBLIC",),
                True,
                predicate if command in _USING_COMMANDS else None,
                predicate if command in _CHECK_COMMANDS else None,
            )
        return policies

    def _printed(self, table: ScopedTable, columns: Mapping[str, _Column]) -> Mapping[str, str]:
        """The read and write predicates of ``table``, as Postgres prints them on a probe table.

        Everything runs in a savepoint that is rolled back, also when a statement fails.
        """
        savepoint = self.connection.begin_nested()
        try:
            declared = ", ".join(
                f"{self._identifier(scope.column)} {columns[scope.column].type}"
                for scope in table.scopes
            )
            self.connection.exec_driver_sql(CREATE_PROBE.format(columns=declared))
            for name, for_reads in ((_READS, True), (_WRITES, False)):
                predicate = self._predicate(table, columns, for_reads=for_reads)
                self.connection.exec_driver_sql(
                    ADD_PROBE_CHECK.format(name=name, predicate=predicate)
                )
            rows = self.connection.execute(_PROBE_CHECKS, {"relation": _PROBE})
            return {str(row.name): str(row.expression) for row in rows}
        finally:
            savepoint.rollback()

    def _predicate(
        self, table: ScopedTable, columns: Mapping[str, _Column], *, for_reads: bool
    ) -> str:
        skipped = "write" if for_reads else "read"
        return " AND ".join(
            self._term(scope, columns[scope.column].type)
            for scope in table.scopes
            if scope.on != skipped
        )

    def _term(self, scope: ScopeColumn, column_type: str) -> str:
        setting = f"{SCOPE_PREFIX}{scope.scope}"
        equality = (
            f"{self._identifier(scope.column)} = NULLIF(current_setting("
            f"{self._literal(setting)}, true), {self._literal('')})::{column_type}"
        )
        if not scope.elevable:
            return equality
        elevated = f"current_setting({self._literal(f'{setting}.any')}, true)"
        return f"({equality} OR {elevated} = {self._literal('on')})"

    def _qualified(self, table: str) -> str:
        return f"{self._identifier(self.schema)}.{self._identifier(table)}"

    def _identifier(self, name: str) -> str:
        return self.connection.dialect.identifier_preparer.quote_identifier(name)

    def _literal(self, value: str) -> str:
        render = String().literal_processor(self.connection.dialect)
        return render(value)


@dataclass(frozen=True, slots=True)
class SchemaReview:
    """One reading of a store's schema, compared with what its models declare.

    Attributes:
        bootstrap: The store's bootstrap declaration.
        schema_owner: The role that owns the schema, ``None`` when it is absent.
        relations: The schema's tables, views and sequences.
        columns: Each table's columns, by table and column name.
        scoped: The tables that must be protected, by name: the scoped model
            tables the database holds and their partitions. Empty before head.
        policies: The expected and the actual policies of each scoped table.
        indexes: The unique and exclusion indexes, primary keys included.
        foreign_keys: The foreign keys between tables of the schema.
        privileges: The grants on the schema's tables and sequences.
        at_head: Whether the database holds every revision, so the models apply.
    """

    bootstrap: BootstrapConfig
    schema_owner: str | None
    relations: tuple[Any, ...]
    columns: Mapping[str, Mapping[str, _Column]]
    scoped: ScopedTables
    policies: Mapping[str, tuple[_Policies, _Policies]]
    indexes: tuple[Any, ...]
    foreign_keys: tuple[Any, ...]
    privileges: SchemaPrivileges
    at_head: bool

    @classmethod
    def read(
        cls, connection: Connection, store: StoreSchema, *, at_head: bool = True
    ) -> SchemaReview:
        """Read the store's schema from the catalogue.

        Args:
            connection: A login that may create temporary tables.
            store: The store whose models are the declaration.
            at_head: Whether the database holds every revision. Before head the
                models describe a later schema, so only the rules the catalogue
                decides alone apply.

        Raises:
            ConfigError: When the store declares no scoped or audited table.
        """
        bootstrap = store.require_bootstrap("schema reviews")
        schema = {"schema": bootstrap.schema}
        relations = tuple(connection.execute(_RELATIONS, schema))
        columns: dict[str, dict[str, _Column]] = {}
        for row in connection.execute(_COLUMNS, schema):
            columns.setdefault(str(row.table_name), {})[str(row.name)] = _Column(
                int(row.number), str(row.type)
            )
        scoped = cls._protected(store.scoped, relations) if at_head else ScopedTables()
        probe = _PolicyProbe(connection, bootstrap.schema)
        policies = {
            table.name: (probe.expected(table, columns[table.name]), probe.actual(table.name))
            for table in scoped.values()
            if all(scope.column in columns[table.name] for scope in table.scopes)
        }
        return cls(
            bootstrap=bootstrap,
            schema_owner=connection.execute(_SCHEMA_OWNER, schema).scalar(),
            relations=relations,
            columns=columns,
            scoped=scoped,
            policies=policies,
            indexes=tuple(connection.execute(_UNIQUE_INDEXES, schema)),
            foreign_keys=tuple(connection.execute(_SCHEMA_FOREIGN_KEYS, schema)),
            privileges=SchemaPrivileges.read(connection, bootstrap),
            at_head=at_head,
        )

    def findings(self) -> list[Finding]:
        """Every difference found; the model rules only at head."""
        findings = (
            self._ownership()
            + self._materialized_views()
            + self._rules_and_column_grants()
            + self._row_security()
        )
        if not self.at_head:
            return findings
        return (
            findings
            + self._scope_columns()
            + self._policy_drift()
            + self._boundary_indexes()
            + self._foreign_key_boundaries()
            + self._undeclared_protection()
            + self.privileges.group_findings(self.scoped)
            + self._undeclared_grants()
        )

    def require_clean(self) -> None:
        """Refuse a schema that differs from its declaration.

        Raises:
            ConfigError: Listing every finding.
        """
        findings = self.findings()
        if not findings:
            return
        lines = "\n".join(
            f"- {f'table {f.table}' if f.table else f'schema {self.bootstrap.schema}'}, "
            f"check {f.check}: expected {f.expected}; found {f.actual}"
            for f in findings
        )
        raise ConfigError(f"the schema differs from its declaration:\n{lines}")

    @staticmethod
    def _protected(declared: ScopedTables, relations: tuple[Any, ...]) -> ScopedTables:
        """The declared tables that exist, and their partitions with the same declaration."""
        parents = {str(row.name): row.parent for row in relations if row.kind in _TABLE_KINDS}
        protected: list[ScopedTable] = []
        for name in parents:
            ancestor: str | None = name
            while ancestor is not None and ancestor not in declared.by_name:
                ancestor = parents.get(ancestor)
            if ancestor is not None:
                protected.append(replace(declared.by_name[ancestor], name=name))
        return ScopedTables(tuple(protected))

    def _ownership(self) -> list[Finding]:
        owner = self.bootstrap.roles.owner
        findings: list[Finding] = []
        if self.schema_owner != owner:
            findings.append(Finding(None, "schema.owner", owner, str(self.schema_owner)))
        findings += [
            Finding(str(row.name), "relation.owner", f"owned by {owner}", f"owned by {row.owner}")
            for row in self.relations
            if row.owner != owner or row.privileged_owner
        ]
        return findings

    def _materialized_views(self) -> list[Finding]:
        return [
            Finding(str(row.name), "materialized_view", "none in the schema", "materialized view")
            for row in self.relations
            if row.kind == "m"
        ]

    def _rules_and_column_grants(self) -> list[Finding]:
        findings: list[Finding] = []
        for row in self.relations:
            if not row.has_rls:
                continue
            if row.rules:
                findings.append(diff(str(row.name), "table.rules", "rules", set(), set(row.rules)))
            if row.granted_columns:
                findings.append(
                    diff(
                        str(row.name),
                        "table.column_grants",
                        "columns with grants",
                        set(),
                        set(row.granted_columns),
                    )
                )
        return findings

    def _row_security(self) -> list[Finding]:
        """Row-level security is forced where it is enabled and where the models require it."""
        return [
            Finding(
                str(row.name),
                "table.rls",
                "forced row-level security",
                "enabled but not forced" if row.has_rls else "not enabled",
            )
            for row in self.relations
            if row.kind in _TABLE_KINDS
            and (row.has_rls or str(row.name) in self.scoped.names)
            and not (row.has_rls and row.is_forced)
        ]

    def _scope_columns(self) -> list[Finding]:
        return [
            Finding(table.name, "table.scope_column", f"column {scope.column}", "missing")
            for table in self.scoped.values()
            for scope in table.scopes
            if scope.column not in self.columns[table.name]
        ]

    def _policy_drift(self) -> list[Finding]:
        findings: list[Finding] = []
        for table, (expected, actual) in self.policies.items():
            if set(expected) != set(actual):
                findings.append(
                    diff(table, "table.policies", "policies", set(expected), set(actual))
                )
            findings += [
                Finding(
                    table,
                    "table.policies",
                    f"{name}: {expected[name]}",
                    f"{name}: {actual[name]}",
                )
                for name in sorted(set(expected) & set(actual))
                if expected[name] != actual[name]
            ]
        return findings

    def _boundary_indexes(self) -> list[Finding]:
        findings: list[Finding] = []
        for row in self.indexes:
            table = self.scoped.by_name.get(str(row.table_name))
            if table is None:
                continue
            column = table.boundary.column
            if self._number(table, column) not in row.keys:
                findings.append(
                    Finding(
                        table.name,
                        "index.boundary",
                        f"{row.name} includes {column}",
                        f"{row.name} lacks {column}",
                    )
                )
        return findings

    def _foreign_key_boundaries(self) -> list[Finding]:
        findings: list[Finding] = []
        for row in self.foreign_keys:
            child = self.scoped.by_name.get(str(row.child))
            parent = self.scoped.by_name.get(str(row.parent))
            if parent is None:
                continue
            if child is None:
                findings.append(
                    Finding(
                        str(row.child),
                        "fk.unscoped",
                        "no foreign key from an unscoped table into a scoped one",
                        f"{row.name} references {parent.name}",
                    )
                )
                continue
            findings += self._scoped_key_findings(row, child, parent)
        return findings

    def _scoped_key_findings(
        self, row: Any, child: ScopedTable, parent: ScopedTable
    ) -> list[Finding]:
        findings: list[Finding] = []
        boundaries = (
            self._number(child, child.boundary.column),
            self._number(parent, parent.boundary.column),
        )
        if boundaries not in zip(row.child_keys, row.parent_keys, strict=True):
            findings.append(
                Finding(
                    child.name,
                    "fk.boundary",
                    f"{row.name} maps {child.boundary.column} to "
                    f"{parent.name}.{parent.boundary.column}",
                    f"{row.name} does not",
                )
            )
        if _KEPT_ACTIONS & {row.on_delete, row.on_update}:
            findings.append(
                Finding(
                    child.name,
                    "fk.action",
                    f"{row.name} without SET NULL or SET DEFAULT",
                    f"{row.name} sets NULL or the default",
                )
            )
        return findings

    def _number(self, table: ScopedTable, column: str) -> int | None:
        held = self.columns[table.name].get(column)
        return None if held is None else held.number

    def _undeclared_protection(self) -> list[Finding]:
        return [
            Finding(
                str(row.name),
                "table.undeclared",
                "no row-level security or policies: no model declares it scoped",
                "row-level security or policies",
            )
            for row in self.relations
            if row.kind in _TABLE_KINDS
            and str(row.name) not in self.scoped.names
            and (row.has_rls or row.is_forced or row.has_policies)
        ]

    def _undeclared_grants(self) -> list[Finding]:
        """On scoped tables only the groups and the bypass users hold grants.

        The groups' grants are compared exactly by
        :meth:`SchemaPrivileges.group_findings`; a bypass user holds at most
        the row privileges.
        """
        groups = {self.bootstrap.names.readers, self.bootstrap.names.writers}
        rows_only = {privilege.value for privilege in READ_WRITE}
        findings: list[Finding] = []
        for table in sorted(self.scoped.names):
            for grantee, held in sorted(self.privileges.acl.get(table, {}).items()):
                allowed = rows_only if grantee in self.bootstrap.bypass_users else set()
                if grantee not in groups and not held <= allowed:
                    findings.append(diff(table, "grant.undeclared", grantee, allowed, held))
        return findings
