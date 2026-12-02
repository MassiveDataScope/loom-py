"""The read side of the guard's catalogue: the query and its parameters.

The pinned catalogue digests of each released revision are over the lines this
query reads from ``pg_catalog``, which any role can read.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING, Any, Final

from sqlalchemy import text

from loom.stores.sqlalchemy.rls.guard_manifest import CATALOG_CHECKS, FUNCTIONS

if TYPE_CHECKING:
    from loom.stores.sqlalchemy.scoped_ddl import SyncExecutor

_CATALOG_SQL: Final = (
    "WITH g AS (SELECT oid FROM pg_namespace WHERE nspname = :guard) "
    "SELECT kind, line FROM ("
    "SELECT 'functions' AS kind, replace(concat_ws(chr(31), p.proname, "
    "pg_get_function_identity_arguments(p.oid), pg_get_function_arguments(p.oid), "
    "pg_get_function_result(p.oid)), quote_ident(:guard) || '.', '') || chr(31) "
    "|| concat_ws(chr(31), l.lanname, p.prosecdef, p.provolatile, p.proisstrict, "
    "p.proleakproof, p.proparallel, p.prokind, p.prosrc) AS line "
    "FROM pg_proc p JOIN g ON g.oid = p.pronamespace JOIN pg_language l ON l.oid = p.prolang "
    "UNION ALL SELECT 'relations', c.relname || ':' || c.relkind::text "
    "FROM pg_class c JOIN g ON g.oid = c.relnamespace "
    "UNION ALL SELECT 'columns', c.relname || '.' || a.attname || ' ' "
    "|| format_type(a.atttypid, a.atttypmod) || CASE WHEN a.attnotnull THEN ' NOT NULL' "
    "ELSE '' END || coalesce(' DEFAULT ' || pg_get_expr(d.adbin, d.adrelid), '') "
    "FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN g ON g.oid = c.relnamespace "
    "LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum "
    "WHERE a.attnum > 0 AND NOT a.attisdropped "
    "UNION ALL SELECT 'constraints', c.relname || '.' || con.conname || ' ' "
    "|| pg_get_constraintdef(con.oid) "
    "FROM pg_constraint con JOIN pg_class c ON c.oid = con.conrelid "
    "JOIN g ON g.oid = c.relnamespace "
    "UNION ALL SELECT 'triggers', c.relname || '.' || t.tgname || ' ' || t.tgenabled::text || ' ' "
    "|| t.tgtype || ' ' || f.proname || ' ' || (f.pronamespace = g.oid) "
    "FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid JOIN g ON g.oid = c.relnamespace "
    "JOIN pg_proc f ON f.oid = t.tgfoid "
    "UNION ALL SELECT 'triggers', c.relname || ' rule ' || r.rulename "
    "FROM pg_rewrite r JOIN pg_class c ON c.oid = r.ev_class JOIN g ON g.oid = c.relnamespace "
    "UNION ALL SELECT 'objects', 'operator ' || o.oprname "
    "FROM pg_operator o JOIN g ON g.oid = o.oprnamespace "
    "UNION ALL SELECT 'objects', 'type ' || t.typname FROM pg_type t "
    "JOIN g ON g.oid = t.typnamespace LEFT JOIN pg_type e ON e.oid = t.typelem "
    "WHERE t.typrelid = 0 AND coalesce(e.typrelid, 0) = 0 "
    "UNION ALL SELECT 'objects', 'operator class ' || opcname "
    "FROM pg_opclass JOIN g ON g.oid = opcnamespace "
    "UNION ALL SELECT 'objects', 'operator family ' || opfname "
    "FROM pg_opfamily JOIN g ON g.oid = opfnamespace "
    "UNION ALL SELECT 'objects', 'collation ' || collname "
    "FROM pg_collation JOIN g ON g.oid = collnamespace "
    "UNION ALL SELECT 'objects', 'conversion ' || conname "
    "FROM pg_conversion JOIN g ON g.oid = connamespace "
    "UNION ALL SELECT 'objects', 'text search configuration ' || cfgname "
    "FROM pg_ts_config JOIN g ON g.oid = cfgnamespace "
    "UNION ALL SELECT 'objects', 'text search dictionary ' || dictname "
    "FROM pg_ts_dict JOIN g ON g.oid = dictnamespace "
    "UNION ALL SELECT 'objects', 'text search parser ' || prsname "
    "FROM pg_ts_parser JOIN g ON g.oid = prsnamespace "
    "UNION ALL SELECT 'objects', 'text search template ' || tmplname "
    "FROM pg_ts_template JOIN g ON g.oid = tmplnamespace "
    "UNION ALL SELECT 'objects', 'statistics ' || stxname "
    "FROM pg_statistic_ext JOIN g ON g.oid = stxnamespace"
    ") AS catalog WHERE kind = ANY (CAST(:kinds AS text[]))"
)
CATALOG: Final = text(_CATALOG_SQL)


def guard_parameters(guard: str) -> dict[str, Any]:
    """The bind parameters every statement about the guard schema ``guard`` takes."""
    return {"guard": guard}


def catalog_parameters(guard: str, kinds: Iterable[str]) -> dict[str, Any]:
    """The bind parameters of :data:`CATALOG` for ``guard`` and the catalogue ``kinds``."""
    return {**guard_parameters(guard), "kinds": list(kinds)}


def catalog_lines(rows: Iterable[Any]) -> dict[str, list[str]]:
    """Group the rows :data:`CATALOG` returns by catalogue category."""
    lines: dict[str, list[str]] = {check: [] for check in CATALOG_CHECKS}
    for row in rows:
        lines[str(row.kind)].append(str(row.line))
    return lines


def function_lines(connection: SyncExecutor, guard: str) -> list[str]:
    """The catalogue lines of ``guard``'s functions, the ones that identify its revision.

    Async callers enter through ``AsyncConnection.run_sync``.
    """
    rows = connection.execute(CATALOG, catalog_parameters(guard, (FUNCTIONS,)))
    return [str(row.line) for row in rows]
