"""Models and doubles for this test package."""

from __future__ import annotations

from collections.abc import Mapping
from contextvars import ContextVar
from datetime import date, datetime, time
from enum import Enum
from typing import Annotated
from uuid import UUID

from sqlalchemy import text

from loom.core.cache.decorators import cache_query
from loom.core.command import Command
from loom.core.model import BaseModel, ColumnField, ColumnType, DateTime, Postgres, Real, String
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository


class AcmeBulkSku(BaseModel):
    __tablename__ = "loom_it_bulk_skus"

    id: int = ColumnField(primary_key=True)
    code: str = ColumnField(length=32, unique=True)


_ROLE = "loom_it_cache_scope_reader"


_PASSWORD = "loom_it_cache_scope_reader"


_TENANT_SETTING = "loom.scope.tenant"


_ELEVATED_SETTING = "loom.scope.tenant.any"


_APP_TENANT_SETTING = "app.tenant_id"


_settings: ContextVar[Mapping[str, str] | None] = ContextVar("_settings", default=None)


class Note(BaseModel):
    __tablename__ = "loom_it_cache_scope_notes"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    tenant: str = ColumnField()
    body: str = ColumnField()


class NoteRepository(SQLAlchemyRepository[Note, int]):
    """Adds the two kinds of custom cached read on top of the stock repository."""

    @cache_query(scope="list")
    async def bodies(self) -> list[str]:
        async with self.session_manager.session() as session:
            rows = await session.execute(text(f"SELECT body FROM {_TABLE} ORDER BY body"))
            return list(rows.scalars())

    @cache_query(scope="entity")
    async def body_of(self, note_id: int) -> str:
        async with self.session_manager.session() as session:
            rows = await session.execute(
                text(f"SELECT body FROM {_TABLE} WHERE id = :id"), {"id": note_id}
            )
            return rows.scalar_one_or_none() or ""


_TABLE = Note.__tablename__


_RLS_STATEMENTS = (
    f"ALTER TABLE {_TABLE} ENABLE ROW LEVEL SECURITY",
    f"ALTER TABLE {_TABLE} FORCE ROW LEVEL SECURITY",
    # The tenant comes from loom's scope setting or, for a product that sets
    # its own, from app.tenant_id; the elevation flag shows every row.
    f"CREATE POLICY tenant_notes ON {_TABLE} USING ("
    f"tenant = COALESCE(NULLIF(current_setting('{_TENANT_SETTING}', true), ''),"
    f" NULLIF(current_setting('{_APP_TENANT_SETTING}', true), ''))"
    f" OR current_setting('{_ELEVATED_SETTING}', true) = 'on')",
    f"DROP ROLE IF EXISTS {_ROLE}",
    f"CREATE ROLE {_ROLE} LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD '{_PASSWORD}'",
    f"GRANT SELECT ON {_TABLE} TO {_ROLE}",
    f"INSERT INTO {_TABLE} (tenant, body) VALUES ('a', 'a1'), ('a', 'a2'), ('b', 'b1')",
)


_NOTE_TEARDOWN_STATEMENTS = (
    f"DROP TABLE IF EXISTS {_TABLE}",
    f"DROP OWNED BY {_ROLE}",
    f"DROP ROLE IF EXISTS {_ROLE}",
)


def _note_scope_settings() -> Mapping[str, str]:
    return _settings.get() or {}


class AcmeAsset(BaseModel):
    __tablename__ = "loom_it_default_assets"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=32)
    fields_present: list[str] = ColumnField()


class Measurement(BaseModel):
    __tablename__ = "loom_it_measurements"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    level: Annotated[float, Real]
    samples: Annotated[list[float] | None, Postgres.ARRAY(Real)] = None


class CreateMeasurement(Command, frozen=True):
    level: float
    samples: list[float] | None = None


_tenant: ContextVar[str] = ContextVar("_tenant", default="")


_START = datetime(2026, 9, 6, 12, 0)


class Reading(BaseModel):
    __tablename__ = "loom_it_cursor_readings"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    taken_at: datetime = ColumnField(DateTime(tz=False))


class CreateReading(Command, frozen=True):
    taken_at: datetime


def _reading_scope_settings() -> Mapping[str, str]:
    return {"loom.scope.tenant": _tenant.get()}


class Shade(Enum):
    LIGHT = "light"
    DARK = "dark"


class Sample(BaseModel):
    __tablename__ = "loom_it_typed_filter_samples"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    shade: Shade = ColumnField(String(16))
    seen_at: datetime = ColumnField()
    ref: UUID = ColumnField(Postgres.UUID)
    inferred_ref: UUID = ColumnField()
    due_on: date = ColumnField()
    opens_at: time = ColumnField()
    closes_at: time = ColumnField(ColumnType("Time", kwargs={"timezone": True}))
