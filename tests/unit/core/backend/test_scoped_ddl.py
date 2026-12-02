from __future__ import annotations

import json
from typing import Any

import pytest
from sqlalchemy import MetaData, Table, create_engine
from sqlalchemy.exc import DBAPIError

from loom.core.config import ConfigError
from loom.core.model import BaseModel, ColumnField, Privilege, RowScoped, ScopedField
from loom.core.model.partition import PartitionRange
from loom.core.model.scoped import ScopeColumn, ScopedTable
from loom.core.model.types import Integer, String, Text
from loom.stores.sqlalchemy.schema import compile_all, scoped_tables
from loom.stores.sqlalchemy.scoped_ddl import (
    APP_FIRST,
    ASSERT_SCHEMA,
    CREATE_RANGE_PARTITION,
    DETACH_PARTITION,
    GRANT_TABLE,
    GUARD_FIRST,
    GUARD_PATH,
    MISSING_EVENT_TRIGGERS,
    OPEN_HATCH,
    PARTITIONS,
    PROTECT,
    SCHEMA_KEY,
    UNPROTECT,
    GuardProtection,
    GuardSearchPath,
    GuardTable,
    check_dialect,
    group_privilege_names,
    privilege_names,
)
from loom.testing import make
from tests.helpers.recording_executor import RecordingExecutor


class AcmeScopedNote(BaseModel, RowScoped):
    __tablename__ = "notes"
    key: str = ScopedField(String(36), primary_key=True, scope="holder")
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
    editor: str = ScopedField(Text, scope="editor", on="write", elevable=True)


class Kind(BaseModel):
    __tablename__ = "kinds"
    __privileges__ = {
        "readers": frozenset({Privilege.SELECT}),
        "writers": frozenset({Privilege.INSERT}),
    }
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
    name: str = ColumnField(Text)


KIND_PRIVILEGES = {
    "readers": frozenset({Privilege.SELECT}),
    "writers": frozenset({Privilege.INSERT}),
}
KIND_GRANT = (
    GRANT_TABLE,
    {"schema": "s1", "table": "kinds", "readers": ["SELECT"], "writers": ["INSERT"]},
)


def _metadata(schema: str = "s1") -> MetaData:
    metadata = MetaData()
    metadata.info[SCHEMA_KEY] = schema
    return metadata


def _metadata_of(model: type) -> MetaData:
    metadata = _metadata()
    compile_all(model, metadata=metadata)
    return metadata


def _fire(table: Table, event: str, connection: RecordingExecutor) -> None:
    for listener in getattr(table.dispatch, event):
        listener(table, connection)


def _ddl(table: Table, event: str) -> list[tuple[str, Any]]:
    connection = RecordingExecutor()
    _fire(table, event, connection)
    return connection.calls


@pytest.fixture
def executor() -> RecordingExecutor:
    return RecordingExecutor()


class TestScopedGuardStatements:
    def test_parameterless_guard_calls_are_fixed_statements(self) -> None:
        assert OPEN_HATCH == "SELECT open_hatch()"
        assert ASSERT_SCHEMA == "SELECT assert_scoped_schema()"

    @pytest.mark.parametrize(
        ("statement", "parameter"),
        [
            (PROTECT, ":schema"),
            (PROTECT, ":table"),
            (PROTECT, ":scopes"),
            (PROTECT, ":privileges"),
            (UNPROTECT, ":schema"),
            (UNPROTECT, ":table"),
            (GRANT_TABLE, ":readers"),
            (GRANT_TABLE, ":writers"),
            (GUARD_FIRST, ":guard"),
            (APP_FIRST, ":schema"),
            (APP_FIRST, ":guard"),
            (MISSING_EVENT_TRIGGERS, ":guard"),
        ],
        ids=[
            "protect-schema",
            "protect-table",
            "protect-scopes",
            "protect-privileges",
            "unprotect-schema",
            "unprotect-table",
            "grant-readers",
            "grant-writers",
            "guard-first-guard",
            "app-first-schema",
            "app-first-guard",
            "event-triggers-guard",
        ],
    )
    def test_every_guard_call_binds_its_parameters(self, statement: str, parameter: str) -> None:
        assert parameter in statement

    def test_the_guard_comes_first_for_its_calls_and_last_for_the_ddl(self) -> None:
        assert GUARD_FIRST.index(":guard") < GUARD_FIRST.index("pg_catalog")
        assert APP_FIRST.index(":schema") < APP_FIRST.index(":guard")

    def test_an_event_trigger_is_trusted_by_owner_not_by_superuser_flag(self) -> None:
        assert "rolsuper" not in MISSING_EVENT_TRIGGERS
        assert "evtowner = n.nspowner" in MISSING_EVENT_TRIGGERS

    def test_privileges_follow_the_guard_canonical_order(self) -> None:
        names = privilege_names(frozenset({Privilege.DELETE, Privilege.SELECT}))

        assert names == ["SELECT", "DELETE"]

    def test_a_group_without_privileges_gets_an_empty_list(self) -> None:
        names = group_privilege_names({"readers": frozenset({Privilege.SELECT})})

        assert names == (["SELECT"], [])


class TestGuardProtection:
    def test_each_scope_column_is_one_document_of_its_scope_and_reach(self) -> None:
        scoped = scoped_tables(_metadata_of(AcmeScopedNote))[(None, "notes")]

        protection = GuardProtection.from_scoped(scoped)

        assert protection.scopes == [
            {"col": "key", "scope": "holder", "on": "both", "elevable": False},
            {"col": "editor", "scope": "editor", "on": "write", "elevable": True},
        ]

    def test_the_privileges_are_the_tables_in_canonical_order(self) -> None:
        scoped = scoped_tables(_metadata_of(AcmeScopedNote))[(None, "notes")]

        protection = GuardProtection.from_scoped(scoped)

        assert protection.privileges == ["SELECT", "INSERT", "UPDATE", "DELETE"]

    @pytest.mark.parametrize(
        ("column", "on", "match"),
        [("Bad-Col", "both", "identifier"), ("key", "never", "reach")],
        ids=["column-not-an-identifier", "unknown-reach"],
    )
    def test_an_invalid_scope_is_rejected(self, column: str, on: str, match: str) -> None:
        scoped = make(ScopedTable, scopes=(make(ScopeColumn, column=column, on=on),))

        with pytest.raises(ValueError, match=match):
            GuardProtection.from_scoped(scoped)


class TestGuardTable:
    def test_protect_binds_the_table_and_the_protection(self, executor: RecordingExecutor) -> None:
        scopes = [{"col": "key", "scope": "holder", "on": "both", "elevable": False}]

        make(GuardTable, schema="s1", name="notes").protect(
            executor, make(GuardProtection, scopes=scopes, privileges=["SELECT"])
        )

        assert executor.calls == [
            (
                PROTECT,
                {
                    "schema": "s1",
                    "table": "notes",
                    "scopes": json.dumps(scopes),
                    "privileges": ["SELECT"],
                },
            )
        ]

    def test_global_table_grants_go_to_the_groups_as_privilege_lists(
        self, executor: RecordingExecutor
    ) -> None:
        make(GuardTable, schema="s1", name="kinds").grant(
            executor, *group_privilege_names(KIND_PRIVILEGES)
        )

        assert executor.calls == [KIND_GRANT]

    @pytest.mark.parametrize(
        ("schema", "name", "match"),
        [
            pytest.param("my-schema", "notes", "identifier", id="schema-dash"),
            pytest.param("1st", "notes", "identifier", id="schema-digit"),
            pytest.param("a.b", "notes", "identifier", id="schema-dot"),
            pytest.param("drop table", "notes", "identifier", id="schema-space"),
            pytest.param("pg_x", "notes", "identifier", id="schema-pg"),
            pytest.param("public", "notes", "identifier", id="schema-public"),
            pytest.param("s" * 48, "notes", "at most 47", id="schema-too-long"),
            pytest.param("s1", "Notes", "identifier", id="table-upper"),
            pytest.param("s1", "a-b", "identifier", id="table-dash"),
            pytest.param("s1", "select", "identifier", id="table-reserved"),
        ],
    )
    def test_a_name_postgres_would_not_keep_is_rejected(
        self, schema: str, name: str, match: str
    ) -> None:
        with pytest.raises(ValueError, match=match):
            GuardTable(schema, name)

    def test_creating_partitions_answers_those_the_guard_created(self) -> None:
        executor = RecordingExecutor({CREATE_RANGE_PARTITION: [[(False,)], [(True,)]]})
        partitions = [make(PartitionRange, name=name) for name in ("p1", "p2")]

        created = make(GuardTable, schema="s1", name="events").create_partitions(
            executor, partitions
        )

        assert created == ("p2",)

    def test_detaching_partitions_answers_those_that_existed(self) -> None:
        executor = RecordingExecutor({DETACH_PARTITION: [[(True,)], [(False,)]]})

        detached = make(GuardTable, schema="s1", name="events").detach_partitions(
            executor, ["p1", "p2"], drop=True
        )

        assert detached == ("p1",)

    def test_partition_names_are_the_tables_inheriting_from_it(self) -> None:
        executor = RecordingExecutor({PARTITIONS: [[("events_2026_01",), ("events_2026_02",)]]})

        names = make(GuardTable, schema="s1", name="events").partition_names(executor)

        assert names == ["events_2026_01", "events_2026_02"]


class TestListenerRegistration:
    def test_compile_opens_the_hatch_before_a_scoped_table_is_created(self) -> None:
        metadata = _metadata()

        compile_all(AcmeScopedNote, metadata=metadata)

        assert _ddl(metadata.tables["notes"], "before_create") == [(OPEN_HATCH, None)]

    def test_compile_protects_a_scoped_table_after_it_is_created(self) -> None:
        metadata = _metadata()
        expected = RecordingExecutor()

        compile_all(AcmeScopedNote, metadata=metadata)

        protection = GuardProtection.from_scoped(scoped_tables(metadata)[(None, "notes")])
        make(GuardTable, schema="s1", name="notes").protect(expected, protection)
        assert _ddl(metadata.tables["notes"], "after_create") == expected.calls

    def test_compile_registers_grant_listeners_on_a_global_table_with_privileges(self) -> None:
        metadata = _metadata()

        compile_all(Kind, metadata=metadata)

        assert _ddl(metadata.tables["kinds"], "after_create") == [KIND_GRANT]

    def test_repeated_compile_registers_the_listeners_once_per_metadata(self) -> None:
        metadata = _metadata()

        compile_all(AcmeScopedNote, metadata=metadata)
        compile_all(AcmeScopedNote, metadata=metadata)

        assert len(_ddl(metadata.tables["notes"], "after_create")) == 1

    @pytest.mark.parametrize("table", ["notes", "kinds"], ids=["scoped", "granted"])
    def test_without_a_schema_in_the_metadata_nothing_is_registered(self, table: str) -> None:
        metadata = MetaData()

        compile_all(AcmeScopedNote, Kind, metadata=metadata)

        assert _ddl(metadata.tables[table], "after_create") == []


class AcmeDdlLedger(BaseModel, RowScoped):
    __tablename__ = "ledger"
    holder: int = ScopedField(Integer, primary_key=True, scope="holder")
    id: int = ColumnField(Integer, primary_key=True)


class TestScopedListeners:
    def test_listeners_emit_only_on_postgres(self) -> None:
        metadata = _metadata()
        compile_all(AcmeDdlLedger, metadata=metadata)
        engine = create_engine("sqlite://")

        metadata.create_all(engine)

        with engine.connect() as connection:
            assert "ledger" in engine.dialect.get_table_names(connection)
        assert _ddl(metadata.tables["ledger"], "after_create")[0][0] == PROTECT

    def test_scoped_models_on_another_dialect_raise_unless_explicitly_allowed(self) -> None:
        metadata = _metadata()
        compile_all(AcmeScopedNote, metadata=metadata)
        scoped = scoped_tables(metadata)

        with pytest.raises(ConfigError, match=r"sqlite.*notes"):
            check_dialect("sqlite", scoped, allow_unprotected=False, path="stores.default")

        assert check_dialect("sqlite", scoped, allow_unprotected=True, path="stores.default") == (
            "notes",
        )
        assert (
            check_dialect("postgresql", scoped, allow_unprotected=False, path="stores.default")
            == ()
        )

    def test_a_guard_call_inside_create_schema_resolves_the_guard_first(self) -> None:
        metadata = _metadata_of(AcmeScopedNote)
        connection = RecordingExecutor(info={GUARD_PATH: make(GuardSearchPath)})

        _fire(metadata.tables["notes"], "after_create", connection)

        assert connection.statements == [GUARD_FIRST, PROTECT, APP_FIRST]

    @pytest.mark.parametrize(
        "error",
        [DBAPIError(PROTECT, None, Exception("refused")), RuntimeError("refused")],
        ids=["database-error", "python-error"],
    )
    def test_a_failed_guard_call_inside_create_schema_does_not_restore_the_path(
        self, error: Exception
    ) -> None:
        metadata = _metadata_of(AcmeScopedNote)
        connection = RecordingExecutor({PROTECT: [error]}, info={GUARD_PATH: make(GuardSearchPath)})

        with pytest.raises(type(error)):
            _fire(metadata.tables["notes"], "after_create", connection)

        assert connection.statements == [GUARD_FIRST, PROTECT]

    def test_a_guard_call_outside_create_schema_runs_alone(self) -> None:
        metadata = _metadata_of(AcmeScopedNote)
        connection = RecordingExecutor()

        _fire(metadata.tables["notes"], "before_create", connection)

        assert connection.statements == [OPEN_HATCH]
