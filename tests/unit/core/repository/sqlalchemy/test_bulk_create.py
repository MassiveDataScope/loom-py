from __future__ import annotations

import math
from collections.abc import Iterator
from typing import Any

import msgspec
import pytest
from sqlalchemy import event

from loom.core.command import Command
from loom.core.errors import Conflict, InvalidValue, UnsupportedQuery
from loom.core.stores.repository import OnConflict
from loom.core.stores.repository.mutation import MutationEvent
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import make
from tests.unit.core.conftest import SessionManagerFactory

from ._doubles import _Item


class _CreateItem(Command, frozen=True):
    sku: str
    qty: int = 0
    note: str | None = None
    token: str | msgspec.UnsetType = msgspec.UNSET
    created_at: str | None = None


class _CreateKeyedItem(Command, frozen=True):
    sku: str | None = None
    id: int | None = None


_COLUMNS = len(_Item.__struct_fields__)


@pytest.fixture
async def session_manager(sqlite_manager_for: SessionManagerFactory) -> SessionManager:
    return await sqlite_manager_for(_Item)


@pytest.fixture
def statements(session_manager: SessionManager) -> Iterator[list[str]]:
    captured: list[str] = []

    def _capture(
        conn: Any, cursor: Any, statement: str, parameters: Any, context: Any, executemany: bool
    ) -> None:
        captured.append(statement)

    sync_engine = session_manager.engine.sync_engine
    event.listen(sync_engine, "before_cursor_execute", _capture)
    yield captured
    event.remove(sync_engine, "before_cursor_execute", _capture)


@pytest.fixture
def transactions(session_manager: SessionManager) -> Iterator[list[str]]:
    captured: list[str] = []

    def _begin(conn: Any) -> None:
        captured.append("BEGIN")

    def _commit(conn: Any) -> None:
        captured.append("COMMIT")

    sync_engine = session_manager.engine.sync_engine
    event.listen(sync_engine, "begin", _begin)
    event.listen(sync_engine, "commit", _commit)
    yield captured
    event.remove(sync_engine, "begin", _begin)
    event.remove(sync_engine, "commit", _commit)


@pytest.fixture
def inserts(session_manager: SessionManager) -> Iterator[list[str]]:
    captured: list[str] = []

    def _capture(
        conn: Any, cursor: Any, statement: str, parameters: Any, context: Any, executemany: bool
    ) -> None:
        if statement.startswith("INSERT"):
            captured.append(statement)

    sync_engine = session_manager.engine.sync_engine
    event.listen(sync_engine, "before_cursor_execute", _capture)
    yield captured
    event.remove(sync_engine, "before_cursor_execute", _capture)


class TestCreateMany:
    async def test_empty_input_issues_no_statement(
        self, item_repository: SQLAlchemyRepository[_Item, int], statements: list[str]
    ) -> None:
        created = await item_repository.create_many([])

        assert created == ()
        assert statements == []

    async def test_inserts_every_row_in_one_statement(
        self, item_repository: SQLAlchemyRepository[_Item, int], statements: list[str]
    ) -> None:
        await item_repository.create_many([_CreateItem(sku=f"sku-{index}") for index in range(5)])

        inserts = [statement for statement in statements if statement.startswith("INSERT")]
        assert len(inserts) == 1
        assert await item_repository.count() == 5

    async def test_falls_back_to_reselect_when_dialect_lacks_returning(
        self,
        item_repository: SQLAlchemyRepository[_Item, int],
        session_manager: SessionManager,
        statements: list[str],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(session_manager.engine.dialect, "insert_returning", False)

        created = await item_repository.create_many(
            [_CreateItem(sku="b"), _CreateItem(sku="a", qty=3), _CreateItem(sku="c")]
        )

        assert [item.sku for item in created] == ["b", "a", "c"]
        assert [item.qty for item in created] == [0, 3, 0]
        assert not any("RETURNING" in statement for statement in statements)
        assert sum(statement.startswith("SELECT") for statement in statements) == 1

    @pytest.mark.parametrize(
        "notes",
        [(None, "second"), ("first", None)],
        ids=["optional-only-in-later-row", "optional-only-in-first-row"],
    )
    async def test_optional_field_supplied_by_some_rows_is_persisted(
        self,
        item_repository: SQLAlchemyRepository[_Item, int],
        notes: tuple[str | None, str | None],
    ) -> None:
        created = await item_repository.create_many(
            [_CreateItem(sku="a", note=notes[0]), _CreateItem(sku="b", note=notes[1])]
        )

        assert [item.note for item in created] == list(notes)
        assert [item.qty for item in created] == [0, 0]
        stored = [await item_repository.get_by_id(item.id) for item in created]
        assert [item.note for item in stored if item is not None] == list(notes)

    async def test_records_one_mutation_event_with_every_id(
        self, item_repository: SQLAlchemyRepository[_Item, int], mutations: list[MutationEvent]
    ) -> None:
        created = await item_repository.create_many([_CreateItem(sku="a"), _CreateItem(sku="b")])

        assert len(mutations) == 1
        assert mutations[0].op == "create"
        assert mutations[0].entity == item_repository.entity_name
        assert mutations[0].ids == tuple(item.id for item in created)
        assert mutations[0].changed_fields == frozenset({"sku", "qty", "note", "token"})

    async def test_callable_default_is_evaluated_for_the_row_that_omits_it(
        self, item_repository: SQLAlchemyRepository[_Item, int], statements: list[str]
    ) -> None:
        created = await item_repository.create_many(
            [_CreateItem(sku="a", token="given"), _CreateItem(sku="b")]
        )

        assert created[0].token == "given"
        assert created[1].token.startswith("tok-")
        stored = await item_repository.get_by_id(created[1].id)
        assert stored is not None
        assert stored.token == created[1].token
        assert sum(statement.startswith("INSERT") for statement in statements) == 1

    async def test_server_timestamp_applies_to_both_rows(
        self, item_repository: SQLAlchemyRepository[_Item, int], statements: list[str]
    ) -> None:
        given = "2020-01-02 03:04:05"
        created = await item_repository.create_many(
            [_CreateItem(sku="a", created_at=given), _CreateItem(sku="b")]
        )

        selects = sum(statement.startswith("SELECT") for statement in statements)

        assert [item.sku for item in created] == ["a", "b"]
        assert created[0].created_at != given
        assert created[1].created_at is not None
        assert selects == 0
        stored = await item_repository.get_by_id(created[1].id)
        assert stored is not None
        assert stored.created_at == created[1].created_at


class TestCreateManyOrder:
    @pytest.mark.parametrize("on_conflict", list(OnConflict))
    async def test_generated_and_explicit_keys_keep_input_order(
        self, item_repository: SQLAlchemyRepository[_Item, int], on_conflict: OnConflict
    ) -> None:
        created = await item_repository.create_many(
            [
                _CreateKeyedItem(sku="a"),
                _CreateKeyedItem(sku="b", id=100),
                _CreateKeyedItem(sku="c"),
            ],
            on_conflict=on_conflict,
        )

        assert [item.sku for item in created] == ["a", "b", "c"]
        assert created[1].id == 100


class TestCreateManyIgnore:
    @pytest.mark.parametrize(
        ("keys", "recorded"),
        [((4, 1, 3), [(4, 3)]), ((1,), [])],
        ids=["some-new", "none-new"],
    )
    async def test_the_event_lists_only_inserted_ids(
        self,
        item_repository: SQLAlchemyRepository[_Item, int],
        mutations: list[MutationEvent],
        keys: tuple[int, ...],
        recorded: list[tuple[int, ...]],
    ) -> None:
        await item_repository.create_many([_CreateKeyedItem(sku="s1", id=1)])
        mutations.clear()

        await item_repository.create_many(
            [_CreateKeyedItem(sku=f"s{key}", id=key) for key in keys],
            on_conflict=OnConflict.IGNORE,
        )

        assert [event.ids for event in mutations] == recorded

    async def test_skips_only_the_primary_key_conflict(
        self, item_repository: SQLAlchemyRepository[_Item, int], inserts: list[str]
    ) -> None:
        await item_repository.create_many(
            [_CreateKeyedItem(sku="a", id=1)], on_conflict=OnConflict.IGNORE
        )

        assert "ON CONFLICT (id) DO NOTHING" in inserts[0]

    @pytest.mark.parametrize(
        ("batch", "error"),
        [
            pytest.param(
                [_CreateKeyedItem(sku="e", id=5), _CreateKeyedItem(id=6)], InvalidValue, id="C1"
            ),
            pytest.param([_CreateKeyedItem(sku="a", id=5)], Conflict, id="G2b"),
        ],
    )
    async def test_invalid_batch_leaves_the_existing_row(
        self,
        item_repository: SQLAlchemyRepository[_Item, int],
        batch: list[_CreateKeyedItem],
        error: type[Exception],
    ) -> None:
        await item_repository.create_many([_CreateKeyedItem(sku="a", id=1)])

        with pytest.raises(error):
            await item_repository.create_many(batch, on_conflict=OnConflict.IGNORE)

        assert await item_repository.count() == 1

    @pytest.mark.parametrize(
        ("attribute", "value"),
        [("insert_returning", False), ("name", "acmedb")],
        ids=["reselect-path", "unsupported-dialect"],
    )
    async def test_is_refused_without_on_conflict_do_nothing_returning(
        self,
        item_repository: SQLAlchemyRepository[_Item, int],
        session_manager: SessionManager,
        monkeypatch: pytest.MonkeyPatch,
        attribute: str,
        value: object,
    ) -> None:
        monkeypatch.setattr(session_manager.engine.dialect, attribute, value)

        with pytest.raises(UnsupportedQuery, match="on _Item: create_many") as refused:
            await item_repository.create_many(
                [_CreateKeyedItem(sku="a", id=1)], on_conflict=OnConflict.IGNORE
            )

        assert refused.value.backend == "sqlalchemy"

        assert await item_repository.count() == 0


class TestCreateManyChunks:
    async def test_small_batch_emits_the_plain_multi_row_insert(
        self, item_repository: SQLAlchemyRepository[_Item, int], inserts: list[str]
    ) -> None:
        await item_repository.create_many([make(_CreateItem, sku="a"), make(_CreateItem, sku="b")])

        assert inserts == [
            "INSERT INTO bulk_items (sku, qty, note, token) "
            "VALUES (?, ?, ?, ?), (?, ?, ?, ?) "
            "RETURNING id, sku, qty, note, token, created_at"
        ]

    @pytest.mark.parametrize("on_conflict", list(OnConflict))
    @pytest.mark.parametrize(
        ("budget", "rows_per_statement"),
        [(2 * _COLUMNS, 2), (1, 1)],
        ids=["two-rows", "below-one-row"],
    )
    async def test_batch_above_the_chunk_emits_one_insert_per_chunk_in_one_transaction(
        self,
        item_repository: SQLAlchemyRepository[_Item, int],
        session_manager: SessionManager,
        inserts: list[str],
        transactions: list[str],
        monkeypatch: pytest.MonkeyPatch,
        on_conflict: OnConflict,
        budget: int,
        rows_per_statement: int,
    ) -> None:
        monkeypatch.setattr(
            session_manager.engine.dialect, "insertmanyvalues_max_parameters", budget
        )
        batch = [_CreateKeyedItem(sku=f"sku-{key}", id=key) for key in (5, 3, 9, 1, 7)]

        created = await item_repository.create_many(batch, on_conflict=on_conflict)

        assert [item.id for item in created] == [5, 3, 9, 1, 7]
        assert len(inserts) == math.ceil(len(batch) / rows_per_statement)
        assert transactions == ["BEGIN", "COMMIT"]
