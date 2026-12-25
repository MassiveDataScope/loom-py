"""The Postgres connector of the Polars engine."""

from __future__ import annotations

from typing import Self

from loom.core.stores.catalog import SQLALCHEMY_BACKEND, StoreSpec
from loom.etl.ports import SourceReader, StoreConnector

from ._postgres_connection import PostgresAccess
from .sources._postgres import PostgresTableReader


class PostgresConnector(StoreConnector):
    """The Postgres tables of one ``stores.<name>`` section, read-only.

    Args:
        spec: The ``stores.<name>`` section of the store.

    Raises:
        ConfigError: When the section cannot be read as Postgres.
        MissingExtraError: When the ``etl-postgres`` extra is not installed.
    """

    backend = SQLALCHEMY_BACKEND

    def __init__(self, spec: StoreSpec) -> None:
        self._reader = PostgresTableReader(PostgresAccess(spec))

    @classmethod
    def from_store(cls, spec: StoreSpec) -> Self:
        return cls(spec)

    @property
    def reader(self) -> SourceReader:
        return self._reader


__all__ = ["PostgresConnector"]
