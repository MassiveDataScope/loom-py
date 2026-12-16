"""Shared models and doubles for core tests."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING

from loom.core.model import BaseModel, ColumnField, LoomStruct

if TYPE_CHECKING:
    from sqlalchemy.engine import Engine, ExecutionContext

RepositoryRegistrationFactory = Callable[[type[LoomStruct], type], type]


class StoredRecord(BaseModel):
    __tablename__ = "stored_records"

    id: int = ColumnField(primary_key=True)
    label: str = "pending"


class RecordEvent(StoredRecord, kw_only=True):
    event_id: int
    occurred_at: str


class RecordWithoutTable(StoredRecord):
    __tablename__ = None


class ExternalReview:
    __tablename__ = "external_reviews"


class SQLiteStatementRecorder:
    """Record the SQL sent to SQLite apart from the plugin's explicit BEGIN."""

    def __init__(self) -> None:
        self.statements: list[str] = []

    @contextmanager
    def record(self, engine: Engine) -> Iterator[list[str]]:
        """Capture driver statements while the engine is under observation."""
        from sqlalchemy import event

        event.listen(engine, "before_cursor_execute", self._capture)
        try:
            yield self.statements
        finally:
            event.remove(engine, "before_cursor_execute", self._capture)

    def _capture(
        self,
        _connection: object,
        _cursor: object,
        statement: str,
        _parameters: object,
        context: ExecutionContext,
        _executemany: bool,
    ) -> None:
        if context.statement != "BEGIN":
            self.statements.append(statement)


RECORD_EVENT_TABLE_ERROR = r"^RecordEvent does not declare __tablename__$"
