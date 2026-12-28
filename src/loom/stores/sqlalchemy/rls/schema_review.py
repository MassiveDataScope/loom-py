"""Compare the Postgres catalogue with what the application's models declare.

The expected side comes from the store's models and bootstrap declaration and
the actual side from ``pg_catalog``; nothing of the guard is read. Policy
expressions are compared as Postgres prints them: each expected expression is
added as a check constraint to an empty temporary table with the same scope
columns, inside a savepoint that is always rolled back. The expressions come
from :mod:`loom.stores.sqlalchemy.rls.table_protection`. On a schema without a
guard each scoped table also needs the trigger that refuses ``TRUNCATE``, and
each partition of one is closed: no policy and no grant to the groups or
``PUBLIC``. A partition is checked at every revision, from the catalogue alone
before head.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any, Final

from sqlalchemy import Connection, text

from loom.core.config import ConfigError
from loom.core.model.introspection import ModelDeclaration
from loom.core.model.privilege import Privilege
from loom.core.model.scoped import ScopedTable, ScopedTables
from loom.stores.sqlalchemy.rls.audit_verify import SchemaPrivileges
from loom.stores.sqlalchemy.rls.findings import Finding, diff
from loom.stores.sqlalchemy.rls.table_protection import TRUNCATE_GUARDED, DeclaredTable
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
    "SELECT c.relname AS table_name, a.attname AS name, a.attnum AS number "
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
FOREIGN_PARTITIONS: Final = (
    "WITH RECURSIVE descendant AS ("
    "SELECT i.inhrelid AS oid, i.inhparent AS parent FROM pg_inherits i "
    "JOIN pg_class p ON p.oid = i.inhparent JOIN pg_namespace n ON n.oid = p.relnamespace "
    "WHERE n.nspname = :schema AND p.relkind IN ('r', 'p') "
    "UNION SELECT i.inhrelid, i.inhparent FROM descendant d "
    "JOIN pg_inherits i ON i.inhparent = d.oid) "
    "SELECT n.nspname AS schema, c.relname AS name, p.relname AS parent FROM descendant d "
    "JOIN pg_class c ON c.oid = d.oid JOIN pg_namespace n ON n.oid = c.relnamespace "
    "JOIN pg_class p ON p.oid = d.parent "
    "WHERE n.nspname <> :schema ORDER BY n.nspname, c.relname"
)
MEMBERSHIPS: Final = (
    "WITH member AS (SELECT oid, rolname, rolbypassrls FROM pg_roles WHERE NOT rolsuper "
    "AND (NOT rolcreaterole OR rolname = ANY (CAST(:declared AS text[])))) "
    "SELECT 'membership.owner' AS kind, m.rolname AS member, o.rolname AS role "
    "FROM member m JOIN pg_roles o ON o.rolname = :owner "
    "WHERE m.rolname NOT IN (:owner, :migrator) AND pg_has_role(m.oid, o.oid, 'MEMBER') "
    "UNION ALL SELECT 'membership.bypass', m.rolname, b.rolname "
    "FROM member m JOIN pg_roles b ON b.rolbypassrls AND pg_has_role(m.oid, b.oid, 'MEMBER') "
    "WHERE NOT m.rolbypassrls AND EXISTS (SELECT 1 FROM pg_roles g "
    "WHERE g.rolname IN (:readers, :writers) AND pg_has_role(m.oid, g.oid, 'MEMBER')) "
    "UNION ALL SELECT 'membership.all_rows', m.rolname, o.rolname "
    "FROM member m JOIN pg_roles o ON o.rolname = ANY (CAST(:declared AS text[])) "
    "WHERE m.rolname = ANY (CAST(:all_rows AS text[])) AND o.oid <> m.oid "
    "AND o.rolname <> :owner AND pg_has_role(m.oid, o.oid, 'MEMBER') "
    "ORDER BY 1, 2, 3"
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
    "SELECT c.relname AS table_name, p.polname AS name, "
    "CASE p.polcmd WHEN 'r' THEN 'SELECT' WHEN 'a' THEN 'INSERT' "
    "WHEN 'w' THEN 'UPDATE' WHEN 'd' THEN 'DELETE' ELSE 'ALL' END AS command, "
    "ARRAY(SELECT coalesce(r.rolname, 'PUBLIC')::text FROM unnest(p.polroles) AS o(oid) "
    "LEFT JOIN pg_roles r ON r.oid = o.oid ORDER BY 1) AS roles, "
    "p.polpermissive AS permissive, pg_get_expr(p.polqual, p.polrelid) AS using_clause, "
    "pg_get_expr(p.polwithcheck, p.polrelid) AS check_clause "
    "FROM pg_policy p JOIN pg_class c ON c.oid = p.polrelid "
    "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = :schema"
)
PUBLISHED_VIEWS: Final = (
    "WITH RECURSIVE reader (oid, source, via) AS ("
    "SELECT c.oid, c.oid, c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
    "WHERE n.nspname = :schema AND c.relrowsecurity "
    "UNION SELECT v.oid, r.source, r.oid FROM reader r "
    "JOIN pg_depend d ON d.refclassid = 'pg_class'::regclass AND d.refobjid = r.oid "
    "AND d.classid = 'pg_rewrite'::regclass "
    "JOIN pg_rewrite w ON w.oid = d.objid AND w.rulename = '_RETURN' "
    "JOIN pg_class v ON v.oid = w.ev_class AND v.relkind IN ('v', 'm')) "
    "SELECT DISTINCT CASE WHEN n.nspname = :schema THEN v.relname "
    "ELSE n.nspname || '.' || v.relname END AS name, "
    "a.kind, CASE WHEN a.kind <> 'stored' THEN t.relname END AS table_name, "
    "coalesce(g.rolname, 'PUBLIC') AS role "
    "FROM reader r JOIN pg_class v ON v.oid = r.oid AND v.relkind IN ('v', 'm') "
    "JOIN pg_namespace n ON n.oid = v.relnamespace JOIN pg_class t ON t.oid = r.source "
    "JOIN pg_roles o ON o.oid = v.relowner "
    "CROSS JOIN LATERAL ("
    "SELECT 'granted' AS kind, (aclexplode(v.relacl)).grantee "
    "UNION ALL SELECT 'granted', (aclexplode(c.attacl)).grantee FROM pg_attribute c "
    "WHERE c.attrelid = v.oid "
    "UNION ALL SELECT 'stored', v.relowner WHERE v.relkind = 'm' AND n.nspname <> :schema "
    "UNION ALL SELECT 'bypasses', v.relowner WHERE (o.rolsuper OR o.rolbypassrls) "
    "AND v.relkind = 'v' AND r.via = r.source AND n.nspname <> :schema "
    "AND NOT EXISTS (SELECT 1 FROM pg_options_to_table(v.reloptions) "
    "WHERE CASE WHEN option_name = 'security_invoker' THEN option_value::boolean END)) a "
    "LEFT JOIN pg_roles g ON g.oid = a.grantee "
    "WHERE a.kind <> 'granted' OR (a.grantee <> v.relowner "
    "AND (v.relkind = 'v' OR n.nspname = :schema) "
    "AND coalesce(g.rolname, 'PUBLIC') <> ALL (CAST(:declared AS text[]))) "
    "ORDER BY 1, 2, 3, 4"
)
PROBE_CHECKS: Final = (
    "SELECT conname AS name, pg_get_expr(conbin, conrelid) AS expression "
    "FROM pg_constraint "
    "WHERE conrelid = to_regclass('pg_temp.loom_policy_probe') AND contype = 'c'"
)

ROLE_BYPASSRLS: Final = (
    "SELECT rolname, rolbypassrls FROM pg_roles WHERE rolname = ANY(CAST(:names AS text[]))"
)

_SCHEMA_OWNER: Final = text(SCHEMA_OWNER)
_ROLE_BYPASSRLS: Final = text(ROLE_BYPASSRLS)
_RELATIONS: Final = text(RELATIONS)
_COLUMNS: Final = text(COLUMNS)
_UNIQUE_INDEXES: Final = text(UNIQUE_INDEXES)
_SCHEMA_FOREIGN_KEYS: Final = text(SCHEMA_FOREIGN_KEYS)
_FOREIGN_PARTITIONS: Final = text(FOREIGN_PARTITIONS)
_MEMBERSHIPS: Final = text(MEMBERSHIPS)
_POLICIES: Final = text(POLICIES)
_PUBLISHED_VIEWS: Final = text(PUBLISHED_VIEWS)
_TRUNCATE_GUARDED: Final = text(TRUNCATE_GUARDED)
_PROBE_CHECKS: Final = text(PROBE_CHECKS)

_TABLE_KINDS: Final = frozenset({"r", "p"})
_REACHES_OWNER: Final = "membership.owner"
_READS: Final = "loom_reads"
_WRITES: Final = "loom_writes"
_USING_COMMANDS: Final = frozenset({"SELECT", "UPDATE", "DELETE"})
_CHECK_COMMANDS: Final = frozenset({"INSERT", "UPDATE"})
_REFUSED_ACTIONS: Final = frozenset({"n", "d"})

_Policies = Mapping[str, tuple[Any, ...]]


@dataclass(frozen=True, slots=True)
class _PolicyProbe:
    """The policies of one schema's tables and the ones their declarations expect."""

    connection: Connection
    schema: str
    is_guarded: bool

    def actual(self) -> Mapping[str, _Policies]:
        """The policies each of the schema's tables holds, by table and policy name."""
        policies: dict[str, dict[str, tuple[Any, ...]]] = {}
        for row in self.connection.execute(_POLICIES, {"schema": self.schema}):
            policies.setdefault(str(row.table_name), {})[str(row.name)] = (
                str(row.command),
                tuple(row.roles),
                bool(row.permissive),
                row.using_clause,
                row.check_clause,
            )
        return policies

    def expected(self, table: ScopedTable) -> _Policies:
        """The policies ``table`` declares, their expressions as Postgres prints them."""
        printed = self._printed(table)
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

    def _printed(self, table: ScopedTable) -> Mapping[str, str]:
        """The read and write predicates of ``table``, as Postgres prints them on a probe table.

        Everything runs in a savepoint that is rolled back, also when a statement fails.
        """
        declared = DeclaredTable(self.schema, table.name)
        savepoint = self.connection.begin_nested()
        try:
            if self.is_guarded:
                declared.probe_guarded(self.connection, GuardProtection.from_scoped(table))
            else:
                declared.probe_owned(self.connection, GuardProtection.for_owner(table))
            rows = self.connection.execute(_PROBE_CHECKS)
            return {str(row.name): str(row.expression) for row in rows}
        finally:
            savepoint.rollback()


@dataclass(frozen=True, slots=True)
class SchemaReview:
    """One reading of a store's schema, compared with what its models declare.

    Attributes:
        bootstrap: The store's bootstrap declaration.
        schema_owner: The role that owns the schema, ``None`` when it is absent.
        relations: The schema's tables, views and sequences.
        foreign_partitions: The partitions of the schema's tables that live elsewhere.
        memberships: The role memberships that reach around row-level security.
        published_views: The views over tables with row-level security that a role
            the bootstrap does not declare may use, that read one directly from
            outside the schema as an owner that bypasses it, or that are materialized
            outside the schema.
        columns: Each column's number, by table and column name. Empty before head.
        scoped: The tables that must be protected, by name: the scoped model
            tables the database holds and their partitions. Empty before head.
        policies: The expected and the actual policies of each scoped table; before
            head, of each partition of a protected table on a schema without a guard.
        indexes: The unique and exclusion indexes, primary keys included.
        foreign_keys: The foreign keys between tables of the schema.
        privileges: The grants on the schema's tables and sequences. Before
            head, empty unless a protected table has partitions without a guard.
        truncatable: The scoped tables of a schema without a guard that lack
            their ``TRUNCATE`` trigger; before head, the partitions of protected
            tables that lack it. Empty on a guard's.
        global_models: The unscoped models whose table the database holds. Empty
            before head and on a guard's.
        user_bypassrls: Whether each declared database user's role has ``BYPASSRLS``;
            a role that does not exist is left out. Empty on a guard's.
        judged: The tables the model rules judge: ``None`` for the whole store,
            none before head, else those of the migration groups at head, their
            partitions added when the models are read.
    """

    bootstrap: BootstrapConfig
    schema_owner: str | None
    relations: tuple[Any, ...]
    foreign_partitions: tuple[Any, ...]
    memberships: tuple[Any, ...]
    published_views: tuple[Any, ...]
    columns: Mapping[str, Mapping[str, int]]
    scoped: ScopedTables
    policies: Mapping[str, tuple[_Policies, _Policies]]
    indexes: tuple[Any, ...]
    foreign_keys: tuple[Any, ...]
    privileges: SchemaPrivileges
    judged: frozenset[str] | None = None
    truncatable: frozenset[str] = frozenset()
    global_models: tuple[type, ...] = ()
    user_bypassrls: Mapping[str, bool] = field(default_factory=dict)

    @staticmethod
    def read_bypassrls(connection: Connection, roles: Collection[str]) -> Mapping[str, bool]:
        """Whether each of ``roles`` that exists has ``BYPASSRLS``."""
        rows = connection.execute(_ROLE_BYPASSRLS, {"names": list(roles)})
        return {str(row.rolname): bool(row.rolbypassrls) for row in rows}

    @classmethod
    def read(
        cls,
        connection: Connection,
        store: StoreSchema,
        *,
        judged: frozenset[str] | None = None,
    ) -> SchemaReview:
        """Read the store's schema from the catalogue, of a store with or without a guard.

        Args:
            connection: A login that may create temporary tables.
            store: The store whose models are the declaration.
            judged: The tables the model rules judge: ``None``, the whole store,
                when the database holds every revision. The models of the others
                describe a later schema, so only the rules the catalogue decides
                alone apply to them: to all, before head, with an empty set.

        Raises:
            ConfigError: As :meth:`StoreSchema.require_bootstrap
                <loom.stores.sqlalchemy.alembic.StoreSchema.require_bootstrap>`.
        """
        bootstrap = store.require_bootstrap("schema reviews")
        schema = {"schema": bootstrap.schema}
        roles = {
            "owner": bootstrap.roles.owner,
            "migrator": bootstrap.roles.migrator,
            "readers": bootstrap.names.readers,
            "writers": bootstrap.names.writers,
            "declared": list(bootstrap.role_names),
            "all_rows": list(bootstrap.all_rows_users),
        }
        catalogue = cls(
            bootstrap=bootstrap,
            schema_owner=connection.execute(_SCHEMA_OWNER, schema).scalar(),
            relations=tuple(connection.execute(_RELATIONS, schema)),
            foreign_partitions=tuple(connection.execute(_FOREIGN_PARTITIONS, schema)),
            memberships=tuple(connection.execute(_MEMBERSHIPS, roles)),
            published_views=tuple(
                connection.execute(_PUBLISHED_VIEWS, schema | {"declared": roles["declared"]})
            ),
            columns={},
            scoped=ScopedTables(),
            policies={},
            indexes=(),
            foreign_keys=(),
            privileges=SchemaPrivileges({}, bootstrap),
            judged=judged,
            user_bypassrls=(
                {}
                if bootstrap.is_guarded
                else cls.read_bypassrls(connection, bootstrap.database_users)
            ),
        )
        if judged == frozenset():
            return catalogue._with_partitions(connection)
        return catalogue._with_models(connection, store)

    def _with_models(self, connection: Connection, store: StoreSchema) -> SchemaReview:
        """This reading with what the model rules compare."""
        schema = {"schema": self.bootstrap.schema}
        columns: dict[str, dict[str, int]] = {}
        for row in connection.execute(_COLUMNS, schema):
            columns.setdefault(str(row.table_name), {})[str(row.name)] = int(row.number)
        declarations = self._protected(store.scoped, self.relations)
        closed = self._closed_partitions(declarations)
        probe = _PolicyProbe(connection, self.bootstrap.schema, self.bootstrap.is_guarded)
        expected = {
            table.name: probe.expected(table)
            for table in set(declarations.values())
            if table.scope_columns <= columns[table.name].keys()
        }
        actual = probe.actual()
        judged, unjudged = self.judged, frozenset[str]()
        if judged is not None:
            judged |= {name for name, table in declarations.items() if table.name in judged}
            unjudged = self._partitions_of_protected_tables - judged
        return replace(
            self,
            columns=columns,
            scoped=ScopedTables(
                tuple(
                    replace(
                        table,
                        name=name,
                        privileges=frozenset() if name in closed else table.privileges,
                    )
                    for name, table in declarations.items()
                )
            ),
            policies={
                name: ({} if name in closed else expected[table.name], actual.get(name, {}))
                for name, table in declarations.items()
                if table.name in expected
            }
            | {name: ({}, actual.get(name, {})) for name in unjudged},
            indexes=tuple(connection.execute(_UNIQUE_INDEXES, schema)),
            foreign_keys=tuple(connection.execute(_SCHEMA_FOREIGN_KEYS, schema)),
            privileges=SchemaPrivileges.read(connection, self.bootstrap),
            global_models=self._global_models(store.models),
            truncatable=self._truncatable(connection, declarations.keys() | unjudged),
            judged=judged,
        )

    def _with_partitions(self, connection: Connection) -> SchemaReview:
        """This reading with what each partition of a protected table holds, without a guard."""
        partitions = self._partitions_of_protected_tables
        if not partitions:
            return self
        actual = _PolicyProbe(connection, self.bootstrap.schema, is_guarded=False).actual()
        return replace(
            self,
            policies={name: ({}, actual.get(name, {})) for name in sorted(partitions)},
            privileges=SchemaPrivileges.read(connection, self.bootstrap),
            truncatable=self._truncatable(connection, partitions),
        )

    def _closed_partitions(self, declarations: Mapping[str, ScopedTable]) -> frozenset[str]:
        """The partitions that hold no policy and no group grant: those without a guard."""
        if self.bootstrap.is_guarded:
            return frozenset()
        return frozenset(name for name, table in declarations.items() if name != table.name)

    def _global_models(self, models: tuple[type, ...]) -> tuple[type, ...]:
        if self.bootstrap.is_guarded:
            return ()
        present = self.table_names
        declarations = ((model, ModelDeclaration(model)) for model in models)
        return tuple(
            model
            for model, declared in declarations
            if not declared.is_row_scoped and declared.table_name in present
        )

    def _truncatable(self, connection: Connection, scoped: Collection[str]) -> frozenset[str]:
        if self.bootstrap.is_guarded:
            return frozenset()
        rows = connection.execute(_TRUNCATE_GUARDED, {"schema": self.bootstrap.schema})
        return frozenset(scoped) - {str(row.relname) for row in rows}

    @property
    def table_names(self) -> frozenset[str]:
        """The schema's tables, partitioned ones included; views and sequences aside."""
        return frozenset(str(row.name) for row in self.relations if row.kind in _TABLE_KINDS)

    @property
    def protected_tables(self) -> frozenset[str]:
        """The schema's tables that hold row-level security or policies."""
        return frozenset(
            str(row.name)
            for row in self.relations
            if row.kind in _TABLE_KINDS and (row.has_rls or row.is_forced or row.has_policies)
        )

    def drifted_tables(self) -> frozenset[str]:
        """The tables whose protection or grants differ from their models; only at head."""
        findings = self._row_security() + self._protection_findings()
        return frozenset(finding.table for finding in findings if finding.table is not None)

    def _protection_findings(self) -> list[Finding]:
        """What the tables' protection lacks or exceeds, beyond row-level security itself."""
        return (
            self._scope_columns()
            + self._policy_drift()
            + self._truncate_triggers()
            + self._undeclared_protection()
            + self.privileges.group_findings(self.scoped)
            + self.privileges.global_findings(self.global_models)
        )

    def findings(self) -> list[Finding]:
        """Every difference found; the model rules only on the judged tables."""
        findings = (
            self._ownership()
            + self._materialized_views()
            + self._rules_and_column_grants()
            + self._row_security()
            + self._partitions_elsewhere()
            + self._role_memberships()
            + self._published_views()
            + self._user_attributes()
        )
        if self.judged == frozenset():
            return findings + self._open_partitions()
        modeled = (
            self._protection_findings()
            + self._boundary_indexes()
            + self._foreign_key_boundaries()
            + self.privileges.undeclared_findings(self.scoped)
        )
        if self.judged is not None:
            unjudged = self._partitions_of_protected_tables - self.judged
            modeled = [finding for finding in modeled if finding.table in self.judged]
            if unjudged:
                modeled += [f for f in self._open_partitions() if f.table in unjudged]
        return (
            findings
            + modeled
            + self.privileges.all_rows_findings(
                {str(row.name): str(row.kind) for row in self.relations}
            )
        )

    def _open_partitions(self) -> list[Finding]:
        """What leaves a partition open where no model rule applies."""
        return (
            self._policy_drift()
            + self._truncate_triggers()
            + self.privileges.closed_findings(self._partitions_of_protected_tables)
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
    def _protected(declared: ScopedTables, relations: tuple[Any, ...]) -> Mapping[str, ScopedTable]:
        """Each table that must be protected, by name, with the declared table it follows.

        Those are the declared tables that exist and their partitions.
        """
        parents = {str(row.name): row.parent for row in relations if row.kind in _TABLE_KINDS}
        protected: dict[str, ScopedTable] = {}
        for name in parents:
            ancestor: str | None = name
            while ancestor is not None and ancestor not in declared.by_name:
                ancestor = parents.get(ancestor)
            if ancestor is not None:
                protected[name] = declared.by_name[ancestor]
        return protected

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
        """Forced row-level security wherever there is any of it, or the models require it."""
        partitions = self._partitions_of_protected_tables
        modeled = self.scoped.names if self.judged is None else self.scoped.names & self.judged
        required = self.protected_tables | modeled | partitions
        return [
            Finding(
                str(row.name),
                "table.rls",
                "forced row-level security",
                "enabled but not forced" if row.has_rls else "not enabled",
            )
            for row in self.relations
            if row.kind in _TABLE_KINDS
            and str(row.name) in required
            and not (row.has_rls and row.is_forced)
        ]

    @property
    def _partitions_of_protected_tables(self) -> frozenset[str]:
        """Without a guard, the partitions of protected tables, which the catalogue decides."""
        if self.bootstrap.is_guarded:
            return frozenset()
        protected = self.protected_tables
        return frozenset(str(row.name) for row in self.relations if row.parent in protected)

    def _partitions_elsewhere(self) -> list[Finding]:
        schema = self.bootstrap.schema
        return [
            Finding(
                f"{row.schema}.{row.name}",
                "partition.schema",
                f"a partition of {row.parent} in schema {schema}",
                f"in schema {row.schema}",
            )
            for row in self.foreign_partitions
        ]

    def _role_memberships(self) -> list[Finding]:
        """No role reaches around row-level security through another.

        No role but the migrator reaches the owner, no group member reaches a
        bypass role and no all-rows user reaches another declared role. A
        superuser, and a role with ``CREATEROLE`` the bootstrap does not
        declare, administers the roles and is exempt.
        """
        roles = self.bootstrap.roles
        owners = {str(row.member) for row in self.memberships if row.kind == _REACHES_OWNER}
        reached: dict[tuple[str, str], set[str]] = {}
        for row in self.memberships:
            if row.kind != _REACHES_OWNER:
                reached.setdefault((str(row.kind), str(row.member)), set()).add(str(row.role))
        findings: list[Finding] = []
        if owners:
            subject = f"members of {roles.owner} besides {roles.migrator}"
            findings.append(diff(None, _REACHES_OWNER, subject, set(), owners))
        findings += [
            diff(None, kind, member, set(), held) for (kind, member), held in reached.items()
        ]
        return findings

    def _published_views(self) -> list[Finding]:
        """A view applies the policies as its owner, a materialized one stores the rows."""
        findings: list[Finding] = []
        for row in self.published_views:
            check, rule = "view.published", "no grant to an undeclared role"
            reason, found = f"it reads table {row.table_name}", f"granted to {row.role}"
            if row.kind == "bypasses":
                rule = "an owner that row-level security binds"
                found = f"owned by {row.role}, which bypasses it"
            elif row.kind == "stored":
                check, rule = "materialized_view", "no copy of a protected table"
                reason = "it stores rows outside row-level security"
                found = f"materialized view owned by {row.role}"
            findings.append(Finding(str(row.name), check, f"{rule}: {reason}", found))
        return findings

    def _user_attributes(self) -> list[Finding]:
        """Without a guard, the all-rows users have ``BYPASSRLS`` and no other declared user."""
        if self.bootstrap.is_guarded:
            return []
        findings: list[Finding] = []
        for user, spec in self.bootstrap.database_users.items():
            held = self.user_bypassrls.get(user)
            if bool(held) == spec.reaches_all_rows:
                continue
            wanted = "BYPASSRLS" if spec.reaches_all_rows else "NOBYPASSRLS"
            found = {True: "BYPASSRLS", False: "NOBYPASSRLS", None: "no such role"}[held]
            findings.append(
                Finding(None, "user.bypassrls", f"{user}: {wanted}", f"{user}: {found}")
            )
        return findings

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

    def _truncate_triggers(self) -> list[Finding]:
        return [
            Finding(
                name,
                "table.truncate_trigger",
                "loom_refuse_truncate before TRUNCATE, enabled always",
                "missing",
            )
            for name in sorted(self.truncatable)
        ]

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
            ends = {str(row.child), str(row.parent)}
            if self.judged is not None and not ends <= self.judged:
                continue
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
        if _REFUSED_ACTIONS & {row.on_delete, row.on_update}:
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
        return self.columns[table.name].get(column)

    def _undeclared_protection(self) -> list[Finding]:
        undeclared = self.protected_tables - self.scoped.names
        return [
            Finding(
                str(row.name),
                "table.undeclared",
                "no row-level security or policies: no model declares it scoped",
                "row-level security or policies",
            )
            for row in self.relations
            if str(row.name) in undeclared
        ]
