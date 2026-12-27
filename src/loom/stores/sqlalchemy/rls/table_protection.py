"""The SQL that protects a table and its partitions without a guard, and its policies' text.

Each statement is a constant ``DO`` block reading the table's declaration from
a transaction-local setting; Postgres quotes every name. :data:`PREDICATES`
computes a scoped table's read and write predicates, and both the statement
that creates the policies and the probe
:class:`~loom.stores.sqlalchemy.rls.schema_review.SchemaReview` compares them
with are built from it.

Postgres copies neither row-level security nor grants to a partition, so a
partition is closed: forced row-level security, no policy, no grant to the
groups or ``PUBLIC`` and the ``TRUNCATE`` trigger. Rows are reached through
the parent.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final

from sqlalchemy import text

from loom.core.model.partition import PartitionRange
from loom.core.model.privilege import Privilege
from loom.core.schema_names import schema_identifier, sql_identifier
from loom.stores.sqlalchemy.rls.provider import elevation_setting, scope_setting
from loom.stores.sqlalchemy.scoped_ddl import PARTITIONS, GuardProtection, SyncExecutor

SET_DECLARATION: Final = "SELECT set_config('loom.table.declaration', :declaration, true)"
_DECLARE: Final = """
DO $$
DECLARE
  declaration jsonb := current_setting('loom.table.declaration')::jsonb;
  app text := declaration->>'schema';
  target text := quote_ident(app) || '.' || quote_ident(declaration->>'table');
  rel regclass := to_regclass(target);
  parent_table text := quote_ident(app) || '.' || quote_ident(declaration->>'parent');
  declared text;
  reads text;
  writes text;
  bad text;
  total int;
  command record;
  grantee record;
  seq regclass;
  policy record;
BEGIN
"""
_END: Final = """
END $$
"""
PREDICATES: Final = """
  WITH scope AS (
    SELECT e.ordinal, coalesce(e.item->>'on', 'both') AS reach, a.attname,
           format_type(a.atttypid, NULL) AS type, e.item->>'setting' AS setting,
           e.item->>'read_flag' AS read_flag, e.item->>'write_flag' AS write_flag
    FROM jsonb_array_elements(declaration->'scopes') WITH ORDINALITY AS e(item, ordinal)
    JOIN pg_attribute a ON a.attname = e.item->>'col' AND a.attrelid = rel
  ), equality AS (
    SELECT *, format('%I = NULLIF(current_setting(%L, true), %L)::%s',
                     attname, setting, '', type) AS equals
    FROM scope
  ), term AS (
    SELECT ordinal, reach, attname, type,
           CASE WHEN read_flag IS NULL THEN equals
                ELSE format('(%s OR current_setting(%L, true) = %L)', equals, read_flag, 'on')
           END AS read_term,
           CASE WHEN write_flag IS NULL THEN equals
                ELSE format('(%s OR current_setting(%L, true) = %L)', equals, write_flag, 'on')
           END AS write_term
    FROM equality
  )
  SELECT string_agg(format('%I %s', attname, type), ', ' ORDER BY ordinal),
         string_agg(read_term, ' AND ' ORDER BY ordinal) FILTER (WHERE reach <> 'write'),
         string_agg(write_term, ' AND ' ORDER BY ordinal) FILTER (WHERE reach <> 'read')
  INTO declared, reads, writes FROM term;
"""
_PROBE_TABLE: Final = """
  EXECUTE format('CREATE TEMP TABLE loom_policy_probe (%s)', declared);
  EXECUTE format(
    'ALTER TABLE pg_temp.loom_policy_probe ADD CONSTRAINT loom_reads CHECK (%s)', reads);
  EXECUTE format(
    'ALTER TABLE pg_temp.loom_policy_probe ADD CONSTRAINT loom_writes CHECK (%s)', writes);
"""
CREATE_PROBE: Final = _DECLARE + PREDICATES + _PROBE_TABLE + _END
_REFUSALS: Final = """
  IF EXISTS (SELECT 1 FROM pg_policy WHERE polrelid = rel) THEN
    RAISE EXCEPTION 'loom: % already has policies; protect never adopts existing ones', target;
  END IF;
  SELECT string_agg(e->>'col', ', ') INTO bad
  FROM jsonb_array_elements(declaration->'scopes') e
  WHERE NOT EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid = rel
                    AND a.attname = e->>'col' AND a.attnum > 0 AND NOT a.attisdropped);
  IF bad IS NOT NULL THEN
    RAISE EXCEPTION 'loom: scope column % does not exist on %', bad, target;
  END IF;
  SELECT count(*) INTO total FROM jsonb_array_elements(declaration->'scopes') e
  WHERE (e->>'boundary')::boolean AND coalesce(e->>'on', 'both') = 'both';
  IF total <> 1 THEN
    RAISE EXCEPTION 'loom: % needs exactly one boundary scope, got %', target, total;
  END IF;
  SELECT string_agg(a.attname, ', ') INTO bad
  FROM jsonb_array_elements(declaration->'scopes') e
  JOIN pg_attribute a ON a.attrelid = rel AND a.attname = e->>'col'
  WHERE (e->>'boundary')::boolean AND NOT a.attnotnull;
  IF bad IS NOT NULL THEN
    RAISE EXCEPTION 'loom: the boundary column % of % must be NOT NULL', bad, target;
  END IF;
  SELECT string_agg(a.attname, ', ') INTO bad
  FROM jsonb_array_elements(declaration->'scopes') e
  JOIN pg_attribute a ON a.attrelid = rel AND a.attname = e->>'col'
  LEFT JOIN pg_collation co ON co.oid = a.attcollation
  WHERE a.atttypid = 'bpchar'::regtype OR NOT coalesce(co.collisdeterministic, true);
  IF bad IS NOT NULL THEN
    RAISE EXCEPTION 'loom: scope column % of % may not be char(n) or use a nondeterministic '
      'collation: equal values must be identical', bad, target;
  END IF;
  SELECT string_agg(i.indexrelid::regclass::text, ', ') INTO bad
  FROM pg_index i, jsonb_array_elements(declaration->'scopes') e
  JOIN pg_attribute a ON a.attrelid = rel AND a.attname = e->>'col'
  WHERE i.indrelid = rel AND (i.indisunique OR i.indisexclusion) AND (e->>'boundary')::boolean
    AND a.attnum <> ALL ((i.indkey::int2[])[0:i.indnkeyatts - 1]);
  IF bad IS NOT NULL THEN
    RAISE EXCEPTION 'loom: unique index % of % lacks the boundary column', bad, target;
  END IF;
"""
_POLICIES: Final = """
  EXECUTE format('ALTER TABLE %s ENABLE ROW LEVEL SECURITY', target);
  EXECUTE format('ALTER TABLE %s FORCE ROW LEVEL SECURITY', target);
  EXECUTE format('CREATE POLICY loom_select ON %s FOR SELECT TO PUBLIC USING (%s)', target, reads);
  EXECUTE format('REVOKE ALL ON %s FROM PUBLIC, %I, %I',
                 target, declaration->>'readers', declaration->>'writers');
  FOR command IN
    SELECT c.privilege, c.uses_using, c.uses_check
    FROM (VALUES ('INSERT', false, true), ('UPDATE', true, true), ('DELETE', true, false))
      AS c(privilege, uses_using, uses_check)
    WHERE declaration->'writers_privileges' ? c.privilege
  LOOP
    EXECUTE format('CREATE POLICY %I ON %s FOR %s TO PUBLIC%s%s',
      'loom_' || lower(command.privilege), target, command.privilege,
      CASE WHEN command.uses_using THEN format(' USING (%s)', writes) ELSE '' END,
      CASE WHEN command.uses_check THEN format(' WITH CHECK (%s)', writes) ELSE '' END);
  END LOOP;
"""
_OWNED_SEQUENCES: Final = """
    SELECT sq.oid::regclass FROM pg_depend d
    JOIN pg_class sq ON sq.oid = d.objid AND sq.relkind = 'S'
    WHERE d.refobjid = rel AND d.deptype = 'a'
"""
_GRANT_PRIVILEGES: Final = """
  SELECT string_agg(value, ', ') INTO bad FROM jsonb_array_elements_text(
    (declaration->'readers_privileges') || (declaration->'writers_privileges'))
  WHERE value NOT IN ('SELECT', 'INSERT', 'UPDATE', 'DELETE');
  IF bad IS NOT NULL THEN
    RAISE EXCEPTION 'loom: privilege % of % is outside the closed set', bad, target;
  END IF;
  FOR grantee IN
    SELECT g.role_name, g.privileges
    FROM (VALUES (declaration->>'readers', declaration->'readers_privileges'),
                 (declaration->>'writers', declaration->'writers_privileges'))
      AS g(role_name, privileges)
    WHERE jsonb_array_length(g.privileges) > 0
  LOOP
    EXECUTE format('GRANT %s ON %s TO %I',
      (SELECT string_agg(value, ', ') FROM jsonb_array_elements_text(grantee.privileges)),
      target, grantee.role_name);
    FOR seq IN"""
_GRANT_USAGE: Final = """      AND grantee.privileges ? 'INSERT'
    LOOP
      EXECUTE format('GRANT USAGE ON SEQUENCE %s TO %I', seq, grantee.role_name);
    END LOOP;
  END LOOP;
"""
_GRANTS: Final = _GRANT_PRIVILEGES + _OWNED_SEQUENCES + _GRANT_USAGE
_REVOKE_TABLE: Final = """
  EXECUTE format('REVOKE ALL ON %s FROM %I, %I',
                 target, declaration->>'readers', declaration->>'writers');
  FOR seq IN"""
_REVOKE_USAGE: Final = """  LOOP
    EXECUTE format('REVOKE ALL ON SEQUENCE %s FROM %I, %I',
                   seq, declaration->>'readers', declaration->>'writers');
  END LOOP;
"""
_REVOKE_GROUPS: Final = _REVOKE_TABLE + _OWNED_SEQUENCES + _REVOKE_USAGE
_TRUNCATE_TRIGGER: Final = """
  EXECUTE format('CREATE OR REPLACE FUNCTION %I.loom_refuse_truncate() RETURNS trigger '
    'LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $body$ BEGIN '
    'RAISE insufficient_privilege USING MESSAGE = ''loom: TRUNCATE is refused on the '
    'scoped table '' || TG_TABLE_SCHEMA || ''.'' || TG_TABLE_NAME; END $body$', app);
  EXECUTE format('CREATE TRIGGER loom_refuse_truncate BEFORE TRUNCATE ON %s '
    'FOR EACH STATEMENT EXECUTE FUNCTION %I.loom_refuse_truncate()', target, app);
  EXECUTE format('ALTER TABLE %s ENABLE ALWAYS TRIGGER loom_refuse_truncate', target);
"""
PROTECT_TABLE: Final = (
    _DECLARE + _REFUSALS + PREDICATES + _POLICIES + _GRANTS + _TRUNCATE_TRIGGER + _END
)
GRANT_UNSCOPED_TABLE: Final = _DECLARE + _REVOKE_GROUPS + _GRANTS + _END
_UNPROTECT: Final = """
  FOR policy IN SELECT polname FROM pg_policy WHERE polrelid = rel
    AND polname IN ('loom_select', 'loom_insert', 'loom_update', 'loom_delete') ORDER BY polname
  LOOP
    EXECUTE format('DROP POLICY %I ON %s', policy.polname, target);
  END LOOP;
  EXECUTE format('DROP TRIGGER IF EXISTS loom_refuse_truncate ON %s', target);
  EXECUTE format('ALTER TABLE %s NO FORCE ROW LEVEL SECURITY, DISABLE ROW LEVEL SECURITY', target);
  FOR grantee IN
    SELECT DISTINCT CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE format('%I', r.rolname) END AS name
    FROM pg_class c
    CROSS JOIN LATERAL (
      SELECT (aclexplode(c.relacl)).grantee
      UNION ALL SELECT (aclexplode(att.attacl)).grantee
      FROM pg_attribute att WHERE att.attrelid = c.oid
    ) a
    LEFT JOIN pg_roles r ON r.oid = a.grantee
    WHERE c.oid = rel AND a.grantee <> c.relowner
  LOOP
    EXECUTE format('REVOKE ALL ON %s FROM %s CASCADE', target, grantee.name);
  END LOOP;
"""
UNPROTECT_TABLE: Final = _DECLARE + _UNPROTECT + _END
_VERSION_TABLE: Final = """
  EXECUTE format('CREATE TABLE IF NOT EXISTS %s (version_num VARCHAR(32) NOT NULL, '
    'CONSTRAINT %I PRIMARY KEY (version_num))', target, (declaration->>'table') || '_pkc');
"""
CREATE_VERSION_TABLE: Final = _DECLARE + _VERSION_TABLE + _END
_GUARDED: Final = (
    " FROM pg_trigger gt JOIN pg_class gc ON gc.oid = gt.tgrelid "
    "JOIN pg_namespace gn ON gn.oid = gc.relnamespace JOIN pg_proc gf ON gf.oid = gt.tgfoid "
    "WHERE gt.tgname = 'loom_refuse_truncate' AND gt.tgenabled = 'A' "
    "AND gf.proname = 'loom_refuse_truncate' AND gf.pronamespace = gn.oid "
    "AND (gt.tgtype & 2) <> 0 AND (gt.tgtype & 32) <> 0 AND gt.tgqual IS NULL"
)
TRUNCATE_GUARDED: Final = "SELECT gc.relname" + _GUARDED + " AND gn.nspname = :schema"
_PARTITION_REFUSALS_TO_TRIGGER: Final = """
  IF NOT EXISTS (SELECT 1 FROM pg_partitioned_table
                 WHERE partrelid = to_regclass(parent_table) AND partstrat = 'r') THEN
    RAISE EXCEPTION 'loom: % is not partitioned by range', parent_table;
  END IF;
  IF NOT (SELECT relrowsecurity AND relforcerowsecurity
          FROM pg_class WHERE oid = to_regclass(parent_table)) THEN
    RAISE EXCEPTION 'loom: % is not a protected scoped table', parent_table;
  END IF;
  IF rel IS NOT NULL THEN
    IF NOT EXISTS (
      SELECT 1 FROM pg_class c JOIN pg_inherits i ON i.inhrelid = c.oid
      WHERE c.oid = rel AND i.inhparent = to_regclass(parent_table)
        AND c.relrowsecurity AND c.relforcerowsecurity
        AND NOT EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = c.oid)
        AND EXISTS (SELECT 1"""
_PARTITION_REFUSALS_FROM_TRIGGER: Final = """ AND gc.oid = c.oid)
        AND NOT EXISTS (SELECT 1 FROM aclexplode(c.relacl) a
                        LEFT JOIN pg_roles r ON r.oid = a.grantee
                        WHERE a.grantee = 0 OR r.rolname IN
                          (declaration->>'readers', declaration->>'writers'))
    ) THEN
      RAISE EXCEPTION 'loom: % exists and is not a protected partition of %', target, parent_table;
    END IF;
    RETURN;
  END IF;
"""
_PARTITION_REFUSALS: Final = (
    _PARTITION_REFUSALS_TO_TRIGGER + _GUARDED + _PARTITION_REFUSALS_FROM_TRIGGER
)
_CLOSED_PARTITION: Final = """
  EXECUTE format('CREATE TABLE %s PARTITION OF %s FOR VALUES FROM (%L) TO (%L)',
                 target, parent_table, declaration->>'lower', declaration->>'upper');
  EXECUTE format('ALTER TABLE %s ENABLE ROW LEVEL SECURITY', target);
  EXECUTE format('ALTER TABLE %s FORCE ROW LEVEL SECURITY', target);
  EXECUTE format('REVOKE ALL ON %s FROM PUBLIC, %I, %I',
                 target, declaration->>'readers', declaration->>'writers');
"""
CREATE_PARTITION: Final = (
    _DECLARE + _PARTITION_REFUSALS + _CLOSED_PARTITION + _TRUNCATE_TRIGGER + _END
)
_ATTACHED_ONLY: Final = """
  IF rel IS NULL THEN
    RETURN;
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_inherits
                 WHERE inhrelid = rel AND inhparent = to_regclass(parent_table)) THEN
    IF (declaration->>'drop')::boolean THEN
      RAISE EXCEPTION 'loom: % is not a partition of %; a detached table is dropped by hand',
        target, parent_table;
    END IF;
    RETURN;
  END IF;
"""
_DETACH: Final = """
  EXECUTE format('ALTER TABLE %s DETACH PARTITION %s', parent_table, target);
  IF (declaration->>'drop')::boolean THEN
    EXECUTE format('DROP TABLE %s', target);
  END IF;
"""
DETACH_PARTITION: Final = _DECLARE + _ATTACHED_ONLY + _UNPROTECT + _DETACH + _END


SET_DECLARATION_CLAUSE: Final = text(SET_DECLARATION)
_CREATE_PROBE: Final = text(CREATE_PROBE)
_PROTECT_TABLE: Final = text(PROTECT_TABLE)
_UNPROTECT_TABLE: Final = text(UNPROTECT_TABLE)
_GRANT_UNSCOPED_TABLE: Final = text(GRANT_UNSCOPED_TABLE)
_CREATE_VERSION_TABLE: Final = text(CREATE_VERSION_TABLE)
_CREATE_PARTITION: Final = text(CREATE_PARTITION)
_DETACH_PARTITION: Final = text(DETACH_PARTITION)
_PARTITIONS: Final = text(PARTITIONS)


@dataclass(frozen=True, slots=True)
class DeclaredTable:
    """One table of an application schema, as the statements of this module read it.

    Each call runs in the connection's transaction, as the schema's owner.

    Raises:
        InvalidValue: When the schema or the table is not an identifier Postgres
            keeps as written.
    """

    schema: str
    name: str

    def __post_init__(self) -> None:
        schema_identifier(self.schema)
        sql_identifier(self.name)

    def protect(
        self,
        connection: SyncExecutor,
        protection: GuardProtection,
        *,
        readers: str,
        writers: str,
    ) -> None:
        """Force row-level security, create the policies and grants and refuse ``TRUNCATE``.

        ``protection`` holds the documents of a schema without a guard: ``.read``
        and ``.write`` open every scope but the boundary.
        """
        select = Privilege.SELECT.value
        self._declare(
            connection,
            scopes=[self._owned_scope(document) for document in protection.scopes],
            readers=readers,
            writers=writers,
            readers_privileges=[name for name in protection.privileges if name == select],
            writers_privileges=[name for name in protection.privileges if name != select],
        )
        connection.execute(_PROTECT_TABLE)

    def unprotect(self, connection: SyncExecutor) -> None:
        """Drop loom's policies and trigger, disable row-level security and revoke every grant.

        Only the owner keeps privileges on the table and its columns.
        """
        self._declare(connection)
        connection.execute(_UNPROTECT_TABLE)

    def grant(
        self,
        connection: SyncExecutor,
        readers_privileges: Sequence[str],
        writers_privileges: Sequence[str],
        *,
        readers: str,
        writers: str,
    ) -> None:
        """Set the two groups' grants on an unscoped table and its sequences.

        Whatever the groups held is revoked first; empty lists leave them nothing.
        """
        self._declare(
            connection,
            readers=readers,
            writers=writers,
            readers_privileges=list(readers_privileges),
            writers_privileges=list(writers_privileges),
        )
        connection.execute(_GRANT_UNSCOPED_TABLE)

    def partition_names(self, connection: SyncExecutor) -> tuple[str, ...]:
        """The table's current partitions, by name."""
        parameters = {"schema": self.schema, "table": self.name}
        return tuple(str(row[0]) for row in connection.execute(_PARTITIONS, parameters))

    def create_partition(
        self,
        connection: SyncExecutor,
        partition: PartitionRange,
        *,
        readers: str,
        writers: str,
    ) -> None:
        """Create ``partition`` of this table, closed; a closed one that exists is left alone.

        The database refuses another relation of that name, and a table that is
        not range-partitioned or lacks forced row-level security.
        """
        DeclaredTable(self.schema, partition.name)._declare(
            connection,
            parent=self.name,
            lower=partition.lower,
            upper=partition.upper,
            readers=readers,
            writers=writers,
        )
        connection.execute(_CREATE_PARTITION)

    def detach_partition(self, connection: SyncExecutor, name: str, *, drop: bool) -> None:
        """Unprotect and detach the partition ``name`` of this table, and with ``drop`` drop it.

        A missing one is skipped. A table that is not a partition of this one is
        skipped too, and refused by the database with ``drop``.
        """
        DeclaredTable(self.schema, name)._declare(connection, parent=self.name, drop=drop)
        connection.execute(_DETACH_PARTITION)

    def create_version_table(self, connection: SyncExecutor) -> None:
        """Create the table as one of Alembic's version tables, when it is absent."""
        self._declare(connection)
        connection.execute(_CREATE_VERSION_TABLE)

    def probe_owned(self, connection: SyncExecutor, protection: GuardProtection) -> None:
        """Create the probe table holding the predicates :meth:`protect` would create."""
        scopes = [self._owned_scope(document) for document in protection.scopes]
        self._declare(connection, scopes=scopes)
        connection.execute(_CREATE_PROBE)

    def probe_guarded(self, connection: SyncExecutor, protection: GuardProtection) -> None:
        """Create the probe table holding the predicates the guard creates: ``.any`` elevates."""
        scopes = [self._guarded_scope(document) for document in protection.scopes]
        self._declare(connection, scopes=scopes)
        connection.execute(_CREATE_PROBE)

    def _declare(self, connection: SyncExecutor, **entries: Any) -> None:
        declaration = {"schema": self.schema, "table": self.name, **entries}
        connection.execute(SET_DECLARATION_CLAUSE, {"declaration": json.dumps(declaration)})

    @staticmethod
    def _owned_scope(document: Mapping[str, Any]) -> dict[str, Any]:
        setting = scope_setting(document["scope"])
        is_open = not document.get("boundary", False)
        return {
            **document,
            "setting": setting,
            "read_flag": f"{setting}.read" if is_open else None,
            "write_flag": f"{setting}.write" if is_open else None,
        }

    @staticmethod
    def _guarded_scope(document: Mapping[str, Any]) -> dict[str, Any]:
        flag = elevation_setting(document["scope"]) if document.get("elevable") else None
        return {
            **document,
            "setting": scope_setting(document["scope"]),
            "read_flag": flag,
            "write_flag": flag,
        }
