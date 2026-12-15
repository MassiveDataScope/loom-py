from __future__ import annotations

import msgspec
import pytest

from loom.core.command import Command
from loom.core.errors import Conflict, InvalidValue, UnsupportedQuery
from loom.core.stores.repository import OnConflict
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import make

from ._doubles import _Item, _Seat


class _CreateItem(Command, frozen=True):
    sku: str
    id: int | msgspec.UnsetType = msgspec.UNSET
    qty: int = 0
    note: str | None = None
    token: str | msgspec.UnsetType = msgspec.UNSET
    created_at: str | None = None


class _CreateKeyedItem(Command, frozen=True):
    sku: str | None = None
    id: int | None = None


_COLUMNS = len(_Item.__struct_fields__)


class TestCreateMany:
    async def test_empty_input_issues_no_statement(
        self, item_repository: SQLAlchemyRepository[_Item, int], statements: list[str]
    ) -> None:
        created = await item_repository.create_many([])

        assert created == ()
        assert statements == []

    async def test_inserts_every_row_with_explicit_rowids(
        self, item_repository: SQLAlchemyRepository[_Item, int], statements: list[str]
    ) -> None:
        await item_repository.create_many(
            [make(_CreateItem, sku=f"sku-{index}", id=index) for index in range(1, 6)]
        )

        inserts = [statement for statement in statements if statement.startswith("INSERT")]
        assert len(inserts) == 5
        assert await item_repository.count() == 5

    async def test_falls_back_to_reselect_when_dialect_lacks_returning(
        self,
        item_repository: SQLAlchemyRepository[_Item, int],
        bulk_session_manager: SessionManager,
        statements: list[str],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(bulk_session_manager.engine.dialect, "insert_returning", False)

        created = await item_repository.create_many(
            [
                make(_CreateItem, sku="b"),
                make(_CreateItem, sku="a", qty=3),
                make(_CreateItem, sku="c"),
            ]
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
            [make(_CreateItem, sku="a", note=notes[0]), make(_CreateItem, sku="b", note=notes[1])]
        )

        assert [item.note for item in created] == list(notes)
        assert [item.qty for item in created] == [0, 0]
        stored = [await item_repository.get_by_id(item.id) for item in created]
        assert [item.note for item in stored if item is not None] == list(notes)

    async def test_callable_default_is_evaluated_for_the_row_that_omits_it(
        self, item_repository: SQLAlchemyRepository[_Item, int], statements: list[str]
    ) -> None:
        created = await item_repository.create_many(
            [make(_CreateItem, sku="a", id=1, token="given"), make(_CreateItem, sku="b", id=2)]
        )

        assert created[0].token == "given"
        assert created[1].token.startswith("tok-")
        stored = await item_repository.get_by_id(created[1].id)
        assert stored is not None
        assert stored.token == created[1].token
        assert sum(statement.startswith("INSERT") for statement in statements) == 2

    async def test_server_timestamp_applies_to_both_rows(
        self, item_repository: SQLAlchemyRepository[_Item, int], statements: list[str]
    ) -> None:
        given = "2020-01-02 03:04:05"
        created = await item_repository.create_many(
            [make(_CreateItem, sku="a", created_at=given), make(_CreateItem, sku="b")]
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
    @pytest.mark.parametrize("on_conflict", [OnConflict.ERROR, OnConflict.IGNORE])
    async def test_generated_and_explicit_keys_keep_input_order(
        self, item_repository: SQLAlchemyRepository[_Item, int], on_conflict: OnConflict
    ) -> None:
        created = await item_repository.create_many(
            [
                make(_CreateKeyedItem, sku="a"),
                make(_CreateKeyedItem, sku="b", id=100),
                make(_CreateKeyedItem, sku="c"),
            ],
            on_conflict=on_conflict,
        )

        assert [item.sku for item in created] == ["a", "b", "c"]
        assert created[1].id == 100


class TestCreateManyIgnore:
    async def test_skips_only_the_primary_key_conflict(
        self, item_repository: SQLAlchemyRepository[_Item, int], statements: list[str]
    ) -> None:
        await item_repository.create_many(
            [make(_CreateKeyedItem, sku="a", id=1)], on_conflict=OnConflict.IGNORE
        )

        assert "ON CONFLICT (id) DO NOTHING" in statements[0]

    @pytest.mark.parametrize(
        ("batch", "error"),
        [
            pytest.param(
                [make(_CreateKeyedItem, sku="e", id=5), make(_CreateKeyedItem, id=6)],
                InvalidValue,
                id="C1",
            ),
            pytest.param([make(_CreateKeyedItem, sku="a", id=5)], Conflict, id="G2b"),
        ],
    )
    async def test_invalid_batch_leaves_the_existing_row(
        self,
        item_repository: SQLAlchemyRepository[_Item, int],
        batch: list[_CreateKeyedItem],
        error: type[Exception],
    ) -> None:
        await item_repository.create_many([make(_CreateKeyedItem, sku="a", id=1)])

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
        bulk_session_manager: SessionManager,
        monkeypatch: pytest.MonkeyPatch,
        attribute: str,
        value: object,
    ) -> None:
        monkeypatch.setattr(bulk_session_manager.engine.dialect, attribute, value)

        with pytest.raises(UnsupportedQuery, match="on _Item: create_many") as refused:
            await item_repository.create_many(
                [make(_CreateKeyedItem, sku="a", id=1)], on_conflict=OnConflict.IGNORE
            )

        assert refused.value.backend == "sqlalchemy"

        assert await item_repository.count() == 0


class TestCreateManyIgnoreBusinessKey:
    async def test_generated_keys_keep_input_order_without_skipped_rows(
        self, seat_repository: SQLAlchemyRepository[_Seat, int]
    ) -> None:
        await seat_repository.create({"venue": "north", "number": 1})

        created = await seat_repository.create_many(
            [
                {"venue": "north", "number": 3},
                {"venue": "north", "number": 1},
                {"venue": "north", "number": 3},
                {"venue": "north", "number": 2},
            ],
            on_conflict=OnConflict.IGNORE_BUSINESS_KEY,
        )

        assert ([seat.number for seat in created], await seat_repository.count()) == ([3, 2], 3)

    async def test_generated_and_explicit_keys_keep_input_order(
        self, seat_repository: SQLAlchemyRepository[_Seat, int]
    ) -> None:
        created = await seat_repository.create_many(
            [
                {"venue": "north", "number": 1},
                {"venue": "north", "number": 2, "id": 100},
                {"venue": "north", "number": 1, "id": 200},
                {"venue": "north", "number": 3},
            ],
            on_conflict=OnConflict.IGNORE_BUSINESS_KEY,
        )

        assert ([seat.number for seat in created], created[1].id) == ([1, 2, 3], 100)

    async def test_is_refused_by_a_dialect_without_on_conflict_do_nothing(
        self,
        seat_repository: SQLAlchemyRepository[_Seat, int],
        seat_session_manager: SessionManager,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(seat_session_manager.engine.dialect, "name", "acmedb")

        with pytest.raises(
            UnsupportedQuery, match=r"on _Seat: create_many\(on_conflict=IGNORE_BUSINESS_KEY\)"
        ):
            await seat_repository.create_many(
                [{"venue": "north", "number": 1}], on_conflict=OnConflict.IGNORE_BUSINESS_KEY
            )

        assert await seat_repository.count() == 0


class TestCreateManyChunks:
    async def test_generated_keys_use_ordered_single_row_inserts(
        self, item_repository: SQLAlchemyRepository[_Item, int], statements: list[str]
    ) -> None:
        await item_repository.create_many([make(_CreateItem, sku="a"), make(_CreateItem, sku="b")])

        assert (
            statements
            == [
                "INSERT INTO bulk_items (sku, qty, note, token) "
                "VALUES (?, ?, ?, ?) "
                "RETURNING id, sku, qty, note, token, created_at"
            ]
            * 2
        )

    @pytest.mark.parametrize(
        ("on_conflict", "budget", "insert_count"),
        [
            pytest.param(OnConflict.ERROR, 2 * _COLUMNS, 5, id="ordered-rowids"),
            pytest.param(OnConflict.ERROR, 1, 5, id="ordered-below-one-row"),
            pytest.param(OnConflict.IGNORE, 2 * _COLUMNS, 3, id="ignore-two-rows"),
            pytest.param(OnConflict.IGNORE, 1, 5, id="ignore-below-one-row"),
        ],
    )
    async def test_inserts_in_order_within_one_transaction(
        self,
        item_repository: SQLAlchemyRepository[_Item, int],
        bulk_session_manager: SessionManager,
        statements: list[str],
        transactions: list[str],
        monkeypatch: pytest.MonkeyPatch,
        on_conflict: OnConflict,
        budget: int,
        insert_count: int,
    ) -> None:
        monkeypatch.setattr(
            bulk_session_manager.engine.dialect, "insertmanyvalues_max_parameters", budget
        )
        batch = [make(_CreateKeyedItem, sku=f"sku-{key}", id=key) for key in (5, 3, 9, 1, 7)]

        created = await item_repository.create_many(batch, on_conflict=on_conflict)

        assert [item.id for item in created] == [5, 3, 9, 1, 7]
        assert len(statements) == insert_count
        assert transactions == ["BEGIN", "COMMIT"]
