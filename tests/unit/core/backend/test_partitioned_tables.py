from __future__ import annotations

import datetime as dt

import pytest
from sqlalchemy import MetaData
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from loom.core.model import BaseModel, ColumnFieldSpec, Privilege, RowScoped
from loom.core.model.types import DateTime, Integer, String, Text
from loom.stores.sqlalchemy.schema import compile_all, scoped_tables


class Event(BaseModel, RowScoped):
    __tablename__ = "events"
    __scope_privileges__ = frozenset({Privilege.SELECT})
    __partition_by__ = ("RANGE", "at")
    owner_id: str = ColumnFieldSpec.scoped(String(36), primary_key=True, scope="owner")
    at: dt.datetime = ColumnFieldSpec.column(DateTime(), primary_key=True)
    kind: str = ColumnFieldSpec.column(Text)


class AcmePartitionItem(BaseModel, RowScoped):
    __tablename__ = "items"
    owner_id: str = ColumnFieldSpec.scoped(String(36), primary_key=True, scope="owner")
    id: int = ColumnFieldSpec.column(Integer, primary_key=True)


def _metadata(*models: type) -> MetaData:
    metadata = MetaData()
    compile_all(*models, metadata=metadata)
    return metadata


class TestPartitionedTables:
    def test_a_range_partitioned_model_compiles_to_a_partitioned_table(self) -> None:
        metadata = _metadata(Event)

        ddl = str(CreateTable(metadata.tables["events"]).compile(dialect=postgresql.dialect()))

        assert ddl.rstrip().endswith("PARTITION BY RANGE (at)")

    def test_the_scoped_table_records_its_partition_column(self) -> None:
        metadata = _metadata(Event, AcmePartitionItem)

        scoped = scoped_tables(metadata)

        assert scoped[(None, "events")].partition_by == "at"
        assert scoped[(None, "items")].partition_by is None

    def test_an_invalid_partition_declaration_fails_at_compile_time(self) -> None:
        class Wrong(BaseModel, RowScoped):
            __tablename__ = "wrong"
            __partition_by__ = ("HASH", "at")
            owner_id: str = ColumnFieldSpec.scoped(String(36), primary_key=True, scope="owner")
            at: dt.datetime = ColumnFieldSpec.column(DateTime(), primary_key=True)

        with pytest.raises(ValueError, match="only RANGE partitioning"):
            _metadata(Wrong)

    def test_a_foreign_key_to_a_partitioned_table_off_its_partition_column_fails_to_compile(
        self,
    ) -> None:
        """Postgres requires the referenced key to hold the partition column; C6 enforces it.

        The partitioned target may only carry keys holding ``at``, so a key on
        ``(owner_id, kind)`` cannot exist and the reference is refused.
        """

        class EventNote(BaseModel, RowScoped):
            __tablename__ = "event_notes"
            owner_id: str = ColumnFieldSpec.scoped(String(36), primary_key=True, scope="owner")
            id: int = ColumnFieldSpec.column(Integer, primary_key=True)
            event_kind: str = ColumnFieldSpec.column(Text, foreign_key="events.kind")

        with pytest.raises(ValueError, match=r"C6: EventNote\.event_kind needs a key"):
            _metadata(Event, EventNote)

    def test_a_foreign_key_to_a_partitioned_table_on_its_partition_column_compiles(self) -> None:
        class EventMark(BaseModel, RowScoped):
            __tablename__ = "event_marks"
            owner_id: str = ColumnFieldSpec.scoped(String(36), primary_key=True, scope="owner")
            id: int = ColumnFieldSpec.column(Integer, primary_key=True)
            event_at: dt.datetime = ColumnFieldSpec.column(DateTime(), foreign_key="events.at")

        table = _metadata(Event, EventMark).tables["event_marks"]

        (foreign_key,) = table.foreign_key_constraints
        assert [element.target_fullname for element in foreign_key.elements] == [
            "events.owner_id",
            "events.at",
        ]
