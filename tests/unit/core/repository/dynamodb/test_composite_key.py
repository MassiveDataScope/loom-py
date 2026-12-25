"""A DynamoDB repository over the table shape a model declares with ``__table__``."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

import pytest

from loom.core.config import ConfigError
from loom.core.errors import Conflict, InvalidUse, InvalidValue
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.repository import OnConflict
from loom.stores.dynamodb import DynamoDBRepository, DynamoDBTable
from loom.testing import make
from tests.helpers.dynamodb import MotoTable

from .doubles import RequestRow, RequestRowFactory, RunRow

_Requests = DynamoDBRepository[RequestRow, tuple[str, str]]
_ID = ("run_1", "https://a")


class AcmeDynamoDBLine(BaseModel):
    __tablename__ = "lines"
    order_id: int = ColumnField(primary_key=True)
    id: int = ColumnField(primary_key=True)


class _Row(BaseModel):
    run_id: str = ColumnField(primary_key=True)
    key: str = ColumnField(primary_key=True)
    label: str = ""


class _NumberedRow(BaseModel):
    run_id: str = ColumnField(primary_key=True)
    key: int = ColumnField(primary_key=True)


class _PkRow(_Row):
    pk: str = ""


class _SkRow(_Row):
    sk: str = ""


class _ArchivedRequestRow(RequestRow):
    pass


class TestDynamoDBCompositeKey:
    def test_a_composite_primary_key_without_a_table_is_refused(
        self, products_table: MotoTable
    ) -> None:
        with pytest.raises(
            ConfigError,
            match=r"AcmeDynamoDBLine has the composite primary key \(order_id, id\).*"
            r"__table__ = DynamoDBTable\(pk=\.\.\., sk=\.\.\.\) declares a composite key",
        ):
            DynamoDBRepository(
                client=products_table.client, table_name="lines", model=AcmeDynamoDBLine
            )

    @pytest.mark.asyncio
    async def test_the_stored_item_holds_pk_and_sk_instead_of_the_key_fields(
        self,
        request_repository: _Requests,
        requests_table: MotoTable,
        request_row: RequestRowFactory,
    ) -> None:
        await request_repository.create(request_row())

        assert requests_table.items() == [
            {"pk": {"S": "run_1"}, "sk": {"S": "https://a"}, "delete_after": {"N": "5"}}
        ]

    @pytest.mark.asyncio
    async def test_an_item_is_read_by_the_tuple_id(
        self, request_repository: _Requests, request_row: RequestRowFactory
    ) -> None:
        await request_repository.create(request_row())

        assert await request_repository.get_by_id(_ID) == request_row()

    @pytest.mark.asyncio
    async def test_an_update_returns_the_item_with_its_key_fields(
        self, request_repository: _Requests, request_row: RequestRowFactory
    ) -> None:
        await request_repository.create(request_row())

        assert await request_repository.update(_ID, {"delete_after": 9}) == request_row(
            delete_after=9
        )

    @pytest.mark.asyncio
    async def test_delete_removes_only_the_item_of_the_tuple_id(
        self,
        request_repository: _Requests,
        requests_table: MotoTable,
        request_row: RequestRowFactory,
    ) -> None:
        await request_repository.create_many([request_row(), request_row("https://b")])

        await request_repository.delete(_ID)

        assert [item["sk"] for item in requests_table.items()] == [{"S": "https://b"}]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "batch",
        [["https://b", "https://a"], ["https://b", "https://b"]],
        ids=["stored", "repeated"],
    )
    async def test_error_on_a_taken_key_names_the_key_fields_and_writes_nothing(
        self,
        batch: list[str],
        request_repository: _Requests,
        requests_table: MotoTable,
        request_row: RequestRowFactory,
    ) -> None:
        await request_repository.create(request_row())

        with pytest.raises(
            Conflict, match="^RequestRow with the same run_id and key already exists.$"
        ):
            await request_repository.create_many([request_row(key) for key in batch])

        assert len(requests_table.items()) == 1

    @pytest.mark.asyncio
    async def test_ignore_skips_only_the_stored_key(
        self, request_repository: _Requests, request_row: RequestRowFactory
    ) -> None:
        await request_repository.create(request_row())

        created = await request_repository.create_many(
            [request_row(), request_row("https://b")], on_conflict=OnConflict.IGNORE
        )

        assert created == (request_row("https://b"),)

    @pytest.mark.asyncio
    async def test_a_table_without_a_sort_key_stores_the_field_as_pk(
        self, run_repository: DynamoDBRepository[RunRow, str], runs_table: MotoTable
    ) -> None:
        await run_repository.create(make(RunRow, run_id="run_1"))

        assert runs_table.items() == [{"pk": {"S": "run_1"}}]
        assert await run_repository.get_by_id("run_1") == make(RunRow, run_id="run_1")

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("call", "error"),
        [
            (lambda repo: repo.get_by_id("run_1"), InvalidValue),
            (lambda repo: repo.get_by_id(("run_1",)), InvalidValue),
            (lambda repo: repo.delete(("run_1", "a", "b")), InvalidValue),
            (lambda repo: repo.update("run_1", {"delete_after": 1}), InvalidUse),
        ],
        ids=["get-scalar", "get-short", "delete-long", "update-scalar"],
    )
    async def test_an_id_that_is_not_a_tuple_of_two_is_refused(
        self,
        call: Callable[[_Requests], Awaitable[Any]],
        error: type[Exception],
        request_repository: _Requests,
    ) -> None:
        with pytest.raises(error, match="pass a tuple of 2 values in that order"):
            await call(request_repository)


class TestDynamoDBTableDeclaration:
    def test_a_subclass_inherits_the_table(self) -> None:
        assert DynamoDBTable.declared_by(_ArchivedRequestRow) == DynamoDBTable(
            pk="run_id", sk="key", expires_at="delete_after"
        )

    @pytest.mark.parametrize(
        ("base", "table", "refusal"),
        [
            (_Row, "run_id", "__table__ must be a DynamoDBTable, not a str"),
            (_Row, DynamoDBTable(pk="key", sk="run_id"), "they must match, in that order"),
            (_Row, DynamoDBTable(pk="run_id"), "they must match, in that order"),
            (
                _Row,
                DynamoDBTable(pk="run_id", sk="key", expires_at="missing"),
                r"\.missing: expires_at must name",
            ),
            (
                _NumberedRow,
                DynamoDBTable(pk="run_id", sk="key", expires_at="key"),
                r"\.key: expires_at must name",
            ),
            (
                _Row,
                DynamoDBTable(pk="run_id", sk="key", expires_at="label"),
                r"\.label: expires_at must name",
            ),
            (_PkRow, DynamoDBTable(pk="run_id", sk="key"), r"\.pk would overwrite"),
            (_SkRow, DynamoDBTable(pk="run_id", sk="key"), r"\.sk would overwrite"),
        ],
        ids=[
            "not-a-table",
            "wrong-order",
            "missing-sk",
            "expiry-unknown",
            "expiry-key",
            "expiry-not-int",
            "field-pk",
            "field-sk",
        ],
    )
    def test_a_table_that_does_not_fit_the_model_is_refused(
        self, base: type[BaseModel], table: object, refusal: str, refusing_client: Any
    ) -> None:
        model = type(base)("AcmeRow", (base,), {"__table__": table})

        with pytest.raises(ConfigError, match=f"AcmeRow.*{refusal}"):
            DynamoDBRepository(refusing_client, "requests", model)
