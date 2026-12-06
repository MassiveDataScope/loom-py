"""Shared models and repository registration types for core tests."""

from collections.abc import Callable

from loom.core.model import BaseModel, ColumnField, LoomStruct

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


RECORD_EVENT_TABLE_ERROR = r"^RecordEvent does not declare __tablename__$"
