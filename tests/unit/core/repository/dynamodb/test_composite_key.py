"""A DynamoDB repository over the table shape a model declares with ``__table__``."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import date, datetime
from enum import StrEnum
from typing import Any, NewType
from uuid import UUID

import msgspec
import pytest

from loom.core.config import ConfigError
from loom.core.errors import Conflict, InvalidUse, InvalidValue
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.repository import OnConflict
from loom.stores.dynamodb import DynamoDBRepository, DynamoDBTable
from loom.stores.dynamodb.table import KeyLayout
from loom.testing import make
from tests.helpers.dynamodb import MotoTable

from .doubles import ModelFactory, RequestRow

_Requests = DynamoDBRepository[RequestRow, tuple[str, str]]
_ID = ("run_1", "https://a")
_ROW = make(RequestRow, run_id="run_1", key="https://a", delete_after=5)
_OTHER = make(RequestRow, run_id="run_1", key="https://b", delete_after=5)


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


class _FloatRow(BaseModel):
    run_id: float = ColumnField(primary_key=True)


class _FlagRow(BaseModel):
    run_id: bool = ColumnField(primary_key=True)


class _Source(StrEnum):
    WEB = "web"


_RunId = NewType("_RunId", str)


class TestDynamoDBCompositeKey:
    def test_a_composite_primary_key_without_a_table_is_refused(
        self, products_table: MotoTable
    ) -> None:
        with pytest.raises(
            ConfigError,
            match=r"AcmeDynamoDBLine has the composite primary key \(order_id, id\).*"
            r"__table__ = DynamoDBTable\(partition_key=\.\.\., sort_key=\.\.\.\) "
            "declares a composite key",
        ):
            DynamoDBRepository(
                client=products_table.client, table_name="lines", model=AcmeDynamoDBLine
            )

    @pytest.mark.asyncio
    async def test_the_stored_item_holds_pk_and_sk_instead_of_the_key_fields(
        self, request_repository: _Requests, requests_table: MotoTable
    ) -> None:
        await request_repository.create(_ROW)

        assert requests_table.items() == [
            {"pk": {"S": "run_1"}, "sk": {"S": "https://a"}, "delete_after": {"N": "5"}}
        ]

    @pytest.mark.asyncio
    async def test_an_item_is_read_by_the_tuple_id(self, request_repository: _Requests) -> None:
        await request_repository.create(_ROW)

        assert await request_repository.get_by_id(_ID) == _ROW

    @pytest.mark.asyncio
    async def test_an_update_returns_the_item_with_its_key_fields(
        self, request_repository: _Requests
    ) -> None:
        await request_repository.create(_ROW)

        assert await request_repository.update(_ID, {"delete_after": 9}) == msgspec.structs.replace(
            _ROW, delete_after=9
        )

    @pytest.mark.asyncio
    async def test_delete_removes_only_the_item_of_the_tuple_id(
        self, request_repository: _Requests, requests_table: MotoTable
    ) -> None:
        await request_repository.create_many([_ROW, _OTHER])

        await request_repository.delete(_ID)

        assert [item["sk"] for item in requests_table.items()] == [{"S": "https://b"}]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "batch",
        [(_OTHER, _ROW), (_OTHER, _OTHER)],
        ids=["stored", "repeated"],
    )
    async def test_error_on_a_taken_key_names_the_key_fields_and_writes_nothing(
        self,
        batch: tuple[RequestRow, ...],
        request_repository: _Requests,
        requests_table: MotoTable,
    ) -> None:
        await request_repository.create(_ROW)

        with pytest.raises(
            Conflict, match="^RequestRow with the same run_id and key already exists.$"
        ):
            await request_repository.create_many(batch)

        assert len(requests_table.items()) == 1

    @pytest.mark.asyncio
    async def test_ignore_skips_only_the_stored_key(self, request_repository: _Requests) -> None:
        await request_repository.create(_ROW)

        created = await request_repository.create_many(
            [_ROW, _OTHER], on_conflict=OnConflict.IGNORE
        )

        assert created == (_OTHER,)

    @pytest.mark.asyncio
    async def test_a_table_without_a_sort_key_stores_the_field_as_pk(
        self, model_of: ModelFactory, runs_table: MotoTable
    ) -> None:
        model = model_of({"run_id": str}, DynamoDBTable(partition_key="run_id"))
        repository = DynamoDBRepository(runs_table.client, "runs", model)

        await repository.create({"run_id": "run_1"})

        assert runs_table.items() == [{"pk": {"S": "run_1"}}]
        assert await repository.get_by_id("run_1") == model(run_id="run_1")

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("call", "error", "refusal"),
        [
            (lambda repo: repo.get_by_id("run_1"), InvalidValue, "a tuple of 2"),
            (lambda repo: repo.delete(("run_1", "a", "b")), InvalidValue, "a tuple of 2"),
            (lambda repo: repo.update("run_1", {"delete_after": 1}), InvalidUse, "a tuple of 2"),
            (lambda repo: repo.delete(("run_1", ["a"])), InvalidValue, r"RequestRow\.key: "),
            (lambda repo: repo.update((5, "a"), {"delete_after": 1}), InvalidValue, "run_id: "),
            (lambda repo: repo.get_by_id(("run_1", object())), InvalidValue, r"\.key: "),
        ],
        ids=["scalar", "long", "update-scalar", "list", "number", "object"],
    )
    async def test_an_id_the_table_key_cannot_hold_is_refused_before_any_call(
        self,
        call: Callable[[_Requests], Awaitable[Any]],
        error: type[Exception],
        refusal: str,
        refusing_client: Any,
    ) -> None:
        with pytest.raises(error, match=refusal):
            await call(DynamoDBRepository(refusing_client, "requests", RequestRow))

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("annotation", "value", "key_type"),
        [(str, None, "S"), (str, ["a"], "S"), (str, 5, "S"), (int, True, "N")],
        ids=["none", "list", "number", "bool"],
    )
    async def test_an_item_with_a_key_of_another_type_is_refused_before_any_call(
        self,
        annotation: type,
        value: object,
        key_type: str,
        model_of: ModelFactory,
        refusing_client: Any,
    ) -> None:
        model = model_of(
            {"run_id": annotation}, DynamoDBTable(partition_key="run_id"), default=lambda: value
        )

        with pytest.raises(
            InvalidValue,
            match=rf"^AcmeRow\.run_id: expected a key value of DynamoDB type {key_type}$",
        ):
            await DynamoDBRepository(refusing_client, "rows", model).create_many([{}, {}])


class TestDynamoDBTableDeclaration:
    @pytest.mark.parametrize(
        ("annotation", "key_type"),
        [
            (str, "S"),
            (UUID, "S"),
            (date, "S"),
            (datetime, "S"),
            (_Source, "S"),
            (_RunId, "S"),
            (int, "N"),
        ],
        ids=["str", "uuid", "date", "datetime", "str-enum", "new-type", "int"],
    )
    def test_each_key_has_the_dynamodb_type_of_its_field(
        self, annotation: object, key_type: str, model_of: ModelFactory
    ) -> None:
        model = model_of({"run_id": annotation}, DynamoDBTable(partition_key="run_id"))

        assert [(key.name, key.type) for key in KeyLayout.of(model).declared_keys] == [
            ("pk", key_type)
        ]

    @pytest.mark.parametrize(
        ("base", "table", "refusal"),
        [
            (_Row, "run_id", "__table__ must be a DynamoDBTable, not a str"),
            (
                _Row,
                DynamoDBTable(partition_key="key", sort_key="run_id"),
                "they must match, in that order",
            ),
            (
                _Row,
                DynamoDBTable(partition_key=123, sort_key="key"),
                "partition_key must name a field",
            ),  # type: ignore[arg-type]
            (
                _Row,
                DynamoDBTable(partition_key="run_id", sort_key="key", time_to_live_attribute=[]),
                "time_to_live_attribute must name a field",
            ),  # type: ignore[arg-type]
            (_FloatRow, DynamoDBTable(partition_key="run_id"), r"\.run_id: a key field must be"),
            (_FlagRow, DynamoDBTable(partition_key="run_id"), r"\.run_id: a key field must be"),
            (
                _Row,
                DynamoDBTable(
                    partition_key="run_id", sort_key="key", time_to_live_attribute="missing"
                ),
                r"\.missing: time_to_live_attribute must name",
            ),
            (
                _NumberedRow,
                DynamoDBTable(partition_key="run_id", sort_key="key", time_to_live_attribute="key"),
                r"\.key: time_to_live_attribute must name",
            ),
            (
                _Row,
                DynamoDBTable(
                    partition_key="run_id", sort_key="key", time_to_live_attribute="label"
                ),
                r"\.label: time_to_live_attribute must name",
            ),
            (
                _PkRow,
                DynamoDBTable(partition_key="run_id", sort_key="key"),
                r"\.pk would overwrite",
            ),
        ],
        ids=[
            "not-a-table",
            "wrong-order",
            "name-not-text",
            "expiry-not-text",
            "float-key",
            "bool-key",
            "expiry-unknown",
            "expiry-key",
            "expiry-not-int",
            "field-pk",
        ],
    )
    def test_a_table_that_does_not_fit_the_model_is_refused(
        self, base: type[BaseModel], table: object, refusal: str, refusing_client: Any
    ) -> None:
        model = type(base)("AcmeRow", (base,), {"__table__": table})

        with pytest.raises(ConfigError, match=f"AcmeRow.*{refusal}"):
            DynamoDBRepository(refusing_client, "requests", model)
