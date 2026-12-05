"""Shared models and repository registration types for core tests."""

from collections.abc import Callable

from loom.core.model import BaseModel, ColumnField, LoomStruct

RepositoryRegistrationFactory = Callable[[type[LoomStruct], type], type]


class EventRecord(BaseModel):
    __tablename__ = "event_records"

    id: int = ColumnField(primary_key=True)
    label: str = "pending"


class RecordEvent(EventRecord, kw_only=True):
    event_id: int
    occurred_at: str


class RecordWithoutTable(EventRecord):
    __tablename__ = None


RECORD_EVENT_TABLE_ERROR = r"^RecordEvent does not declare __tablename__$"
