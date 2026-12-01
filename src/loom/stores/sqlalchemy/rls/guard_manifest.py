"""The guard revisions this release of loom ships, each pinned by its SHA-256 and its catalogue.

A released revision is never edited; a change is a new revision. The file
digest is checked before a revision runs and against what the database
recorded; the catalogue digests identify which revision a database holds from
what any role can read, so startup accepts every revision at or above
:attr:`GuardRevisions.minimum_compatible`. Upgrade the application first, then
bootstrap.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace
from importlib.resources import files
from typing import Any, Final, Protocol

from sqlalchemy import text

from loom.core.config import ConfigError

_GUARD: Final = files("loom.stores.sqlalchemy.rls") / "guard"
PREFLIGHT_FILE: Final = "preflight.sql"
PREFLIGHT_SHA256: Final = "46b1fd415bdc8d9c359d9dc73962eef0f5bbe8bc3f6f1fe77669d101aeb875ba"


@dataclass(frozen=True, slots=True)
class GuardRevision:
    """One static guard revision: its number, its file, its digest and its catalogue digests."""

    number: int
    filename: str
    sha256: str
    catalog: Mapping[str, str] = field(hash=False)

    def sql(self) -> str:
        """Return the revision's text after checking it is the released text.

        Raises:
            ConfigError: When the packaged file differs from the released digest.
        """
        return _verified(self.filename, self.sha256)


PARTITION_GUARD_REVISION: Final = 2
AUDIT_GUARD_REVISION: Final = 3


class SyncExecutor(Protocol):
    """A synchronous connection, or the bind Alembic hands an operation."""

    def execute(self, statement: Any, parameters: Any = ..., /) -> Any: ...


@dataclass(frozen=True, slots=True)
class GuardRevisions:
    """The guard revisions a release ships, the lowest it calls and the one adding the audit."""

    released: tuple[GuardRevision, ...]
    minimum_compatible: int = 1
    audit_revision: int = AUDIT_GUARD_REVISION

    @property
    def latest(self) -> GuardRevision:
        """The newest released revision."""
        return self.released[-1]

    def identify(self, functions_digest: str) -> int | None:
        """The number of the released revision with this functions digest; ``None`` when unknown."""
        return next(
            (
                revision.number
                for revision in self.released
                if revision.catalog[FUNCTIONS] == functions_digest
            ),
            None,
        )

    def revision(self, number: int | None) -> GuardRevision:
        """The released revision ``number``; the latest when the number is unknown."""
        return next(
            (revision for revision in self.released if revision.number == number), self.latest
        )

    def at_least(self, minimum: int | None) -> int:
        """``minimum`` raised to the minimum compatible revision, which is the default."""
        if minimum is None:
            return self.minimum_compatible
        return max(minimum, self.minimum_compatible)

    def required_for(self, audited: bool) -> int | None:
        """The lowest guard revision a store needs: the audit log's when it audits, else any."""
        return self.audit_revision if audited else None

    def require(self, number: int | None, guard: str, *, minimum: int) -> None:
        """Refuse a guard this release does not know or one below ``minimum``.

        Raises:
            ConfigError: Naming the guard and what to run.
        """
        if number is None:
            raise ConfigError(
                f"the guard {guard} is not one this release of loom ships: run apply_bootstrap"
            )
        if number < minimum:
            raise ConfigError(
                f"guard revision pending: {guard} is at revision {number} and this release of "
                f"loom needs {minimum}; upgrade the application, then run apply_bootstrap"
            )

    def require_installed(
        self, connection: SyncExecutor, guard: str, *, minimum: int | None = None
    ) -> None:
        """Read the functions of ``guard`` and refuse a revision below ``minimum``.

        ``minimum`` defaults to the minimum compatible revision. Async callers enter
        through ``AsyncConnection.run_sync``.

        Raises:
            ConfigError: When the guard is unknown or its revision is pending.
        """
        rows = connection.execute(CATALOG, catalog_parameters(guard, (FUNCTIONS,)))
        number = self.identify(catalog_digest(str(row.line) for row in rows))
        self.require(number, guard, minimum=self.at_least(minimum))

    def pending(self, applied: Mapping[int, str]) -> tuple[GuardRevision, ...]:
        """The revisions still to apply after checking the ones already applied.

        Raises:
            ConfigError: When the database holds a revision this release does not
                know, or one whose recorded digest differs from the released one.
        """
        known = {revision.number: revision for revision in self.released}
        unknown = sorted(set(applied) - set(known))
        if unknown:
            raise ConfigError(
                f"the guard holds revisions {unknown} this release of loom does not know; "
                "upgrade loom before bootstrapping this schema"
            )
        for number, recorded in applied.items():
            if recorded != known[number].sha256:
                raise ConfigError(f"guard revision {number} was recorded with a different digest")
        return tuple(revision for revision in self.released if revision.number not in applied)

    def through(self, number: int) -> GuardRevisions:
        """These revisions up to ``number``, for installing an older guard."""
        return replace(self, released=tuple(r for r in self.released if r.number <= number))


def digest(text: str) -> str:
    """Return the hexadecimal SHA-256 of ``text`` encoded as UTF-8."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def catalog_digest(lines: Iterable[str]) -> str:
    """Digest catalogue lines independently of their order."""
    return digest("\x1e".join(sorted(lines)))


FUNCTIONS: Final = "functions"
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


def catalog_parameters(guard: str, kinds: Iterable[str]) -> dict[str, Any]:
    """The bind parameters of :data:`CATALOG` for ``guard`` and the catalogue ``kinds``."""
    return {"guard": guard, "kinds": list(kinds)}


def preflight_sql() -> str:
    """Return the static statement that defines the guard-creating temporary function.

    Raises:
        ConfigError: When the packaged file differs from the released digest.
    """
    return _verified(PREFLIGHT_FILE, PREFLIGHT_SHA256)


def _verified(filename: str, sha256: str) -> str:
    text = (_GUARD / filename).read_text(encoding="utf-8")
    if digest(text) != sha256:
        raise ConfigError(f"guard file {filename} differs from the released one")
    return text


_GUARD_TRIGGERS: Final = "133e23ee841b691af4b325b321af86e78fdb5f164183c913c43977149c5e3a68"
"""No revision changes the guard's own triggers."""
_NO_OBJECTS: Final = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
"""The digest of no catalogue lines: the guard owns no other kind of object."""


def _catalog(*, functions: str, relations: str, columns: str, constraints: str) -> dict[str, str]:
    """A revision's catalogue digests, by category."""
    return {
        "functions": functions,
        "relations": relations,
        "columns": columns,
        "constraints": constraints,
        "triggers": _GUARD_TRIGGERS,
        "objects": _NO_OBJECTS,
    }


GUARD_REVISIONS: Final = GuardRevisions(
    released=(
        GuardRevision(
            1,
            "0001.sql",
            "1c411a519c0d9a5bd5ec2b04d83cc822673eadf28ec2d5f6b44255b228f1583a",
            _catalog(
                functions="207b276a1fb5cb6881da6e30a542c8e1f176228787e18dcdec8d74c353f2d711",
                relations="13ac502176825abf96ee3cef7fe718e50adbb1dedb80ad86790b554c572273fb",
                columns="17e334109a9b8d44e4dd02b96ecbb888bcb456da2f91e97c3d855f8ce1c642b1",
                constraints="dd6f74082263bed44a74c4afc2697726ed1336a61e020b05711033202dc7fe2d",
            ),
        ),
        GuardRevision(
            2,
            "0002.sql",
            "a1bc218a4b30bfec7119b1b9560afe04f53e132d303709de68384b710d7196a9",
            _catalog(
                functions="137f1619c20a465add893360e2102e2b7012bcadd5e4eb1e53343b7081f2dbb2",
                relations="13ac502176825abf96ee3cef7fe718e50adbb1dedb80ad86790b554c572273fb",
                columns="17e334109a9b8d44e4dd02b96ecbb888bcb456da2f91e97c3d855f8ce1c642b1",
                constraints="dd6f74082263bed44a74c4afc2697726ed1336a61e020b05711033202dc7fe2d",
            ),
        ),
        GuardRevision(
            3,
            "0003.sql",
            "1dfbf550952405b2c224dcc7a78d8d9ec81c545c9d1335ecbadf87fc8182b9ed",
            _catalog(
                functions="1065dd8a793faa698d42f38a81e6d90c248e86cd7698d9ff433c693e30072118",
                relations="d89b2c29543840c6d4c8383026b6d2e7000dff1535cdf0ce83db0d5943658dce",
                columns="7244d4f6ba3cd372296a3d963125966f5bb7ce3880aacd3a3419f3d398b138ab",
                constraints="7aac8c7b89099f3b5e15d23acfb33f1b2cedf4312a1c2fc919acc130b9ce29d7",
            ),
        ),
    ),
    minimum_compatible=1,
)

AUDIT_LOG_COLUMNS: Final = (
    "id bigint not null",
    "at timestamp with time zone not null",
    "txid xid8 not null",
    "schema_name text not null",
    "table_name text not null",
    "row_key jsonb not null",
    "op character(1) not null",
    "changed jsonb not null",
    "subject text not null",
    "mechanism text not null",
    "on_behalf_of text not null",
    "elevated text[] not null",
    "scopes jsonb not null",
    "trace_id text not null",
    "db_user name not null",
    "app_name text not null",
    "client_addr inet",
    "backend_pid integer",
    "origin text not null",
)
AUDIT_LOG_CONSTRAINTS: Final = (
    "constraint CHECK ((op = ANY (ARRAY['I'::bpchar, 'U'::bpchar, 'D'::bpchar])))",
    "constraint CHECK ((origin = ANY (ARRAY['trigger'::text, 'cdc'::text])))",
    "constraint PRIMARY KEY (at, id)",
)
AUDIT_LOG_INDEXES: Final = (
    "index CREATE INDEX audit_log_row_idx ON ONLY audit_log "
    "USING btree (schema_name, table_name, row_key)",
    "index CREATE INDEX audit_log_scopes_idx ON ONLY audit_log USING gin (scopes)",
    "index CREATE INDEX audit_log_trace_idx ON ONLY audit_log USING btree (trace_id)",
    "index CREATE UNIQUE INDEX audit_log_pkey ON ONLY audit_log USING btree (at, id)",
)
AUDIT_LOG_SHAPE: Final = AUDIT_LOG_COLUMNS + AUDIT_LOG_CONSTRAINTS + AUDIT_LOG_INDEXES
OWNER_FUNCTIONS: Final = frozenset(
    {
        "protect_scoped_table",
        "unprotect_scoped_table",
        "open_hatch",
        "assert_scoped_schema",
        "grant_table",
        "grant_privileges",
        "check_privileges",
        "prepare_version_tables",
        "limit_version_table",
        "registered_tables",
        "guard_schema",
        "app_schema",
        "owner_role",
        "group_role",
        "users_of",
        "tagged",
        "reject",
        "refuse",
        "is_member",
        "commands",
        "authorize",
        "create_range_partition",
        "detach_partition",
        "audit_log_of",
        "audit_log_rel",
        "audit_trigger_source",
        "prepare_audit_log",
        "protect_audit_log",
        "protect_audited_table",
        "unprotect_audited_table",
        "create_audit_partition",
        "ensure_audit_partitions",
        "utc_month",
        "protect_audit_partition",
        "drop_expired_audit_partition",
        "refuse_audit_log_change",
        "require_audit_log",
    }
)
OWNER_TABLES: Final = frozenset(
    {"config", "scoped_table", "scoped_policy", "audited_table", "audit_partition"}
)
PINNED_SETTINGS: Final[Mapping[str, tuple[str, ...]]] = {
    "set_password_verifier": ("log_statement=none",)
}
