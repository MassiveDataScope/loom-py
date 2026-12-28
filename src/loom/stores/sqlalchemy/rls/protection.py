"""What protects a store schema's tables, as the migrator calls it.

:class:`~loom.stores.sqlalchemy.rls.schema_guard.SchemaGuard` calls the guard;
:class:`~loom.stores.sqlalchemy.rls.owner_protection.OwnerProtection` runs
plain SQL as the schema's owner on a store that declares no ``schema.guard``.
:meth:`StoreSchema.protection <loom.stores.sqlalchemy.alembic.StoreSchema.protection>`
picks one once.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Collection, Iterable, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar, Final, Self

from sqlalchemy import Connection, text

from loom.core.config import ConfigError
from loom.core.model.partition import PartitionRange
from loom.stores.sqlalchemy.scoped_ddl import LANDING, LOCK_TIMEOUT, SCHEMA_LOCK, SyncExecutor

if TYPE_CHECKING:
    from loom.core.stores.database import DatabaseConfig
    from loom.stores.sqlalchemy.alembic import StoreSchema
    from loom.stores.sqlalchemy.rls.config import BootstrapConfig

PRESENT_TABLES: Final = (
    "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
    "WHERE n.nspname = :schema AND c.relkind IN ('r', 'p') "
    "AND c.relname = ANY(CAST(:names AS text[]))"
)
BYPASSRLS_SELF: Final = (
    "SELECT current_user, rolbypassrls FROM pg_roles WHERE rolname = current_user"
)
_PRESENT_TABLES: Final = text(PRESENT_TABLES)
_BYPASSRLS_SELF: Final = text(BYPASSRLS_SELF)
_LANDING: Final = text(LANDING)
_LOCK_TIMEOUT: Final = text(LOCK_TIMEOUT)
_SCHEMA_LOCK: Final = text(SCHEMA_LOCK)


@dataclass(frozen=True, slots=True)
class SchemaProtection(ABC):
    """The protection of ``store``'s schema for one run of the migrator.

    ``refuses_filtered_rows`` makes every migration transaction fail on a
    statement that row-level security would filter.
    """

    refuses_filtered_rows: ClassVar[bool] = False
    store: StoreSchema
    bootstrap: BootstrapConfig

    @classmethod
    def from_store(cls, store: StoreSchema, *, purpose: str) -> Self:
        """The protection of ``store``, after validating every name its bootstrap declares.

        ``purpose`` names the command in the refusal of a store with nothing to protect.

        Raises:
            ConfigError: As :meth:`StoreSchema.require_bootstrap
                <loom.stores.sqlalchemy.alembic.StoreSchema.require_bootstrap>`, or when a
                declared name is invalid, naming the store's section.
        """
        bootstrap = store.require_bootstrap(purpose)
        cls._require_declared(bootstrap)
        try:
            return cls(store, bootstrap.validated())
        except ValueError as exc:
            raise ConfigError(f"{store.path}.schema: {exc}") from exc

    @staticmethod
    def _require_declared(bootstrap: BootstrapConfig) -> None:
        """Refuse a declaration that lacks what this protection runs on: nothing here."""
        del bootstrap

    @property
    def schema(self) -> str:
        """The application schema that is protected."""
        return self.bootstrap.schema

    def present_tables(self, connection: Connection, names: Collection[str]) -> frozenset[str]:
        """Those of ``names`` that are tables of the schema now."""
        if not names:
            return frozenset()
        parameters = {"schema": self.schema, "names": sorted(names)}
        rows = connection.execute(_PRESENT_TABLES, parameters)
        return frozenset(str(row.relname) for row in rows)

    def _take_schema_lock(self, connection: Connection, lock_timeout: str) -> None:
        connection.execute(_LOCK_TIMEOUT, {"lock": lock_timeout})
        connection.execute(_SCHEMA_LOCK, {"schema": self.schema})

    def _landing(self, connection: Connection) -> tuple[str, str]:
        """The connection's current user and schema."""
        user, landed = connection.execute(_LANDING).one()
        return user, landed

    def _login_bypassrls(self, connection: Connection) -> tuple[str, bool]:
        """The connection's current user and whether it has ``BYPASSRLS``."""
        user, bypassrls = connection.execute(_BYPASSRLS_SELF).one()
        return str(user), bool(bypassrls)

    @abstractmethod
    def require_migrator(self, connection: Connection) -> None:
        """Refuse a connection that does not act as the owner inside the schema.

        Raises:
            ConfigError: Naming what the migrator found and what it needs.
        """

    @abstractmethod
    def require_data_user(self, connection: Connection) -> None:
        """Refuse a data run whose user may not read and write across boundaries.

        Raises:
            ConfigError: Naming what the data run needs.
        """

    @abstractmethod
    def prepare_run(self, connection: Connection) -> None:
        """Prepare the version tables before the first revision of a structural run."""

    @abstractmethod
    def close_revision(self, connection: Connection, *, revision: str, is_recording: bool) -> None:
        """Do the protection's work before ``revision`` commits.

        ``is_recording`` says the run changes the database and the store audits.
        """

    @abstractmethod
    def close_run(self, connection: Connection, *, is_moving: bool) -> None:
        """Do the protection's work after the last revision of a structural run.

        ``is_moving`` says the command moves the database, as ``upgrade`` does and
        ``revision`` does not.
        """

    @property
    @abstractmethod
    def operation_options(self) -> Mapping[str, Any]:
        """The options ``context.configure`` adds for loom's operations."""

    @abstractmethod
    def partition_change(
        self, connection: Connection, lock_timeout: str, *, is_own_transaction: bool
    ) -> AbstractContextManager[None]:
        """Run one partition command as the migrator, under the schema lock.

        ``is_own_transaction`` says the command opened the transaction, rather
        than joining the caller's.

        Raises:
            ConfigError: As :meth:`require_migrator`.
        """

    @abstractmethod
    def create_partitions(
        self, connection: SyncExecutor, table: str, partitions: Iterable[PartitionRange]
    ) -> tuple[str, ...]:
        """Create the missing partitions of ``table``, inside :meth:`partition_change`.

        Returns:
            The names of the partitions created, in order.
        """

    @abstractmethod
    def detach_partitions(
        self, connection: SyncExecutor, table: str, names: Iterable[str], *, drop: bool
    ) -> tuple[str, ...]:
        """Detach, and with ``drop`` drop, partitions of ``table``, inside :meth:`partition_change`.

        Returns:
            The names of the partitions detached, in order.
        """

    @abstractmethod
    def create_tables(self, connection: Connection, lock_timeout: str) -> None:
        """Create the store's tables as the migrator, each protected in the caller's transaction.

        Raises:
            ConfigError: As :meth:`require_migrator`.
        """

    @abstractmethod
    async def require_matching_models_at(self, database: DatabaseConfig) -> None:
        """Refuse a database whose protected tables differ from the models, as ``check`` sees it.

        Raises:
            ConfigError: Naming what differs.
        """
