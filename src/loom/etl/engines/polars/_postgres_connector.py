"""The Postgres connector of the Polars engine."""

from __future__ import annotations

from typing import Self

from loom.core.config import ConfigError
from loom.core.model.introspection import ModelDeclaration
from loom.core.schema import SchemaMode
from loom.core.stores.catalog import SQLALCHEMY_BACKEND, StoreSpec
from loom.etl.declarative.target._table import TableTargetSpec, UpsertSpec
from loom.etl.ports import SourceReader, StoreConnector, TargetWriter

from ._postgres_connection import PostgresAccess
from .sources._postgres import PostgresTableReader
from .targets._postgres import PostgresTableWriter


class PostgresConnector(StoreConnector):
    """The Postgres tables of one ``stores.<name>`` section, read and upserted.

    Args:
        spec: The ``stores.<name>`` section of the store.

    Raises:
        ConfigError: When the section cannot be read as Postgres.
        MissingExtraError: When the ``etl-postgres`` extra is not installed.
    """

    backend = SQLALCHEMY_BACKEND
    write_modes = frozenset({UpsertSpec})

    def __init__(self, spec: StoreSpec) -> None:
        access = PostgresAccess(spec)
        self._reader = PostgresTableReader(access)
        self._writer = PostgresTableWriter(access)

    @classmethod
    def from_store(cls, spec: StoreSpec) -> Self:
        return cls(spec)

    @classmethod
    def check_write(cls, target: TableTargetSpec) -> None:
        """Refuse an ``Audited`` model, ``partitions`` and a schema change.

        Raises:
            ConfigError: When Postgres cannot do what *target* declares.
        """
        model = target.model
        if model is not None and ModelDeclaration(model).is_audited:
            raise ConfigError(
                f"writes of {model.__name__}, which is Audited: the ETL does not write "
                "an audited table yet"
            )
        if not isinstance(target, UpsertSpec):
            return
        if target.schema_mode is not SchemaMode.STRICT:
            raise ConfigError(
                f"an upsert with schema_mode={target.schema_mode.name}: the ETL never alters "
                "a Postgres table, so only STRICT"
            )
        if target.partitions:
            raise ConfigError(
                f"an upsert with partitions={target.partitions}: Postgres routes the rows "
                "itself, so leave them out"
            )

    @property
    def reader(self) -> SourceReader:
        return self._reader

    @property
    def writer(self) -> TargetWriter:
        return self._writer


__all__ = ["PostgresConnector"]
