from __future__ import annotations

import asyncio
from typing import Any
from uuid import UUID

import msgspec
import pytest

from loom.core.errors import Conflict, InvalidValue
from loom.core.model import BaseModel
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.repository import OnConflict
from loom.core.stores.uow.alone import single_store
from loom.stores.dynamodb.repository import DynamoDBRepository
from loom.stores.dynamodb.uow import DynamoDBUnitOfWork
from loom.testing import make
from tests.helpers.driver_errors import is_raised_unchained
from tests.helpers.dynamodb import MotoTable

from .doubles import Badge, OverlappingPuts, Product, ProductCreate, ProductUpdate

pytestmark = pytest.mark.asyncio


class PlainProductCreate(msgspec.Struct, omit_defaults=True):
    id: int
    name: str = ""


class PriceUpdate(msgspec.Struct, omit_defaults=True):
    price: float = 0.0


class TestDynamoDBRepositoryRoundTrip:
    async def test_create_encodes_floats_as_decimal(
        self, product_repository: DynamoDBRepository[Product, int], products_table: MotoTable
    ) -> None:

        await product_repository.create(make(ProductCreate, id=1, name="Widget", price=9.5))

        # Floats cross the wire as low-level ``N`` AttributeValues (never native floats).
        assert products_table.items_by_id()["1"]["price"] == {"N": "9.5"}

    async def test_create_stores_a_field_left_at_its_default(
        self, product_repository: DynamoDBRepository[Product, int], products_table: MotoTable
    ) -> None:
        await product_repository.create(make(ProductCreate, id=1))

        assert products_table.items_by_id()["1"] == {
            "id": {"N": "1"},
            "name": {"S": ""},
            "price": {"N": "0.0"},
        }

    async def test_a_plain_struct_stores_its_defaults_on_create(
        self, product_repository: DynamoDBRepository[Product, int], products_table: MotoTable
    ) -> None:
        await product_repository.create(make(PlainProductCreate, id=1))

        assert products_table.items_by_id()["1"] == {
            "id": {"N": "1"},
            "name": {"S": ""},
            "price": {"N": "0.0"},
        }

    async def test_create_of_an_existing_key_raises_conflict_unchained(
        self, product_repository: DynamoDBRepository[Product, int]
    ) -> None:
        await product_repository.create(make(ProductCreate, id=1))

        with pytest.raises(Conflict) as raised:
            await product_repository.create(make(ProductCreate, id=1))

        assert is_raised_unchained(raised.value)

    async def test_update_conditional_failure_returns_none(
        self, product_repository: DynamoDBRepository[Product, int]
    ) -> None:

        assert await product_repository.update(1, make(ProductUpdate, name="Gadget")) is None

    async def test_entity_name_is_the_model_table_name(self, products_table: MotoTable) -> None:
        # Single-table design: the DynamoDB table name is shared, the model name is not.
        repo = DynamoDBRepository(client=products_table.client, table_name="shared", model=Product)

        assert repo.entity_name == "products"
        assert repo.model is Product


class _BadgeUpdate(BaseModel):
    label: str = ""


_BADGE_ID = UUID("6f1c1e0e-7a1b-4c1e-9d1e-1b2c3d4e5f60")


class TestDynamoDBUuidPrimaryKey:
    async def test_a_uuid_primary_key_is_read_back_by_the_uuid(
        self, badge_repository: DynamoDBRepository[Badge, UUID]
    ) -> None:
        await badge_repository.create(make(Badge, id=_BADGE_ID, label="first"))

        assert await badge_repository.get_by_id(_BADGE_ID) == make(
            Badge, id=_BADGE_ID, label="first"
        )

    async def test_an_item_is_updated_by_its_uuid_primary_key(
        self, badge_repository: DynamoDBRepository[Badge, UUID]
    ) -> None:
        await badge_repository.create(make(Badge, id=_BADGE_ID, label="first"))

        updated = await badge_repository.update(_BADGE_ID, make(_BadgeUpdate, label="second"))

        assert updated == make(Badge, id=_BADGE_ID, label="second")
        assert await badge_repository.get_by_id(_BADGE_ID) == make(
            Badge, id=_BADGE_ID, label="second"
        )

    async def test_an_item_is_deleted_by_its_uuid_primary_key(
        self, badge_repository: DynamoDBRepository[Badge, UUID]
    ) -> None:
        await badge_repository.create(make(Badge, id=_BADGE_ID, label="first"))

        assert await badge_repository.delete(_BADGE_ID) is True
        assert await badge_repository.get_by_id(_BADGE_ID) is None

    async def test_an_update_keeps_the_key_in_its_stored_form(
        self, badge_repository: DynamoDBRepository[Badge, UUID], badges: MotoTable
    ) -> None:
        await badge_repository.create(make(Badge, id=_BADGE_ID, label="first"))

        await badge_repository.update(_BADGE_ID, make(_BadgeUpdate, label="second"))

        assert badges.items_by_id()[str(_BADGE_ID)]["id"] == {"S": str(_BADGE_ID)}

    async def test_C11_update_sends_one_conditional_attribute_operation(
        self,
        badge_repository: DynamoDBRepository[Badge, UUID],
        record_calls: list[tuple[str, dict[str, Any]]],
    ) -> None:
        await badge_repository.create({"id": _BADGE_ID, "label": "first"})
        record_calls.clear()

        await badge_repository.update(_BADGE_ID, {"label": "second"})

        assert [
            (
                operation,
                params.get("ConditionExpression"),
                params.get("UpdateExpression"),
                params.get("ReturnValues"),
            )
            for operation, params in record_calls
        ] == [("UpdateItem", "attribute_exists(#pk)", "SET #f0 = :v0", "ALL_NEW")]

    async def test_an_update_keeps_attributes_the_model_does_not_declare(
        self, badge_repository: DynamoDBRepository[Badge, UUID], badges: MotoTable
    ) -> None:
        # Single-table design: another writer stores a binary and two sets on the item.
        client = badges.client
        await badge_repository.create(make(Badge, id=_BADGE_ID, label="first"))
        stored = badges.items_by_id()[str(_BADGE_ID)]
        client.put_item(
            TableName="badges",
            Item={
                **stored,
                "blob": {"B": b"\x00\x01"},
                "tags": {"SS": ["a", "b"]},
                "sizes": {"NS": ["1", "2.5"]},
            },
        )

        await badge_repository.update(_BADGE_ID, make(_BadgeUpdate, label="second"))

        after = badges.items_by_id()[str(_BADGE_ID)]
        assert after["blob"] == {"B": b"\x00\x01"}
        assert sorted(after["tags"]["SS"]) == ["a", "b"]
        assert sorted(after["sizes"]["NS"]) == ["1", "2.5"]


class TestDynamoDBCreateMany:
    async def test_singleton_batch_uses_a_conditional_put(
        self, product_repository: DynamoDBRepository[Product, int], products_table: MotoTable
    ) -> None:
        with products_table.record_calls() as calls:
            await product_repository.create_many([make(ProductCreate, id=1)])

        assert [(name, params.get("ConditionExpression")) for name, params in calls] == [
            ("PutItem", "attribute_not_exists(#pk)")
        ]

    async def test_error_writes_every_item_in_input_order_one_transaction_per_hundred(
        self,
        product_repository: DynamoDBRepository[Product, int],
        transactions: list[int],
        products_table: MotoTable,
    ) -> None:
        keys = list(range(250, 0, -1))

        created = await product_repository.create_many(
            [make(ProductCreate, id=key) for key in keys]
        )

        assert [item.id for item in created] == keys
        assert transactions == [100, 100, 50]
        assert len(products_table.items_by_id()) == 250

    async def test_error_on_an_existing_key_raises_conflict_and_cancels_only_its_chunk(
        self,
        product_repository: DynamoDBRepository[Product, int],
        transactions: list[int],
        products_table: MotoTable,
    ) -> None:
        await product_repository.create(make(ProductCreate, id=500))
        batch = [make(ProductCreate, id=key) for key in range(1, 101)] + [
            make(ProductCreate, id=101),
            make(ProductCreate, id=500),
        ]

        with pytest.raises(Conflict, match="^Product with the same id already exists.$"):
            await product_repository.create_many(batch)

        assert transactions == [100]
        assert "101" not in products_table.items_by_id()

    async def test_error_on_a_key_repeated_in_the_input_raises_conflict_and_writes_nothing(
        self, product_repository: DynamoDBRepository[Product, int], products_table: MotoTable
    ) -> None:
        batch = [make(ProductCreate, id=1), make(ProductCreate, id=2), make(ProductCreate, id=1)]

        with pytest.raises(Conflict, match="^Product with the same id already exists.$"):
            await product_repository.create_many(batch)

        assert products_table.items_by_id() == {}

    async def test_ignore_writes_one_put_per_item_and_no_transaction(
        self, product_repository: DynamoDBRepository[Product, int], transactions: list[int]
    ) -> None:
        created = await product_repository.create_many(
            [make(ProductCreate, id=key) for key in range(150)], on_conflict=OnConflict.IGNORE
        )

        assert len(created) == 150
        assert transactions == []


class TestDynamoDBBatchPreparation:
    @pytest.mark.parametrize("mode", [OnConflict.IGNORE, OnConflict.ERROR], ids=["ignore", "error"])
    @pytest.mark.parametrize("price", ["inf", "-inf", "nan"], ids=["positive", "negative", "nan"])
    async def test_unserializable_item_after_first_chunk_makes_no_calls(
        self,
        mode: OnConflict,
        price: str,
        recording_repository: tuple[DynamoDBRepository[Product, int], list[dict[str, Any]]],
    ) -> None:
        repo, calls = recording_repository
        items = [{"id": number, "price": 1.0} for number in range(100)]
        items.append({"id": 100, "price": float(price)})

        with pytest.raises(InvalidValue, match="cannot serialize value for DynamoDB"):
            await repo.create_many(items, on_conflict=mode)

        assert calls == []


class TestDynamoDBWriteWorkers:
    async def test_overlapping_operations_report_only_their_own_client_work(
        self, concurrent_puts: tuple[DynamoDBRepository[Product, int], OverlappingPuts]
    ) -> None:
        repository, client = concurrent_puts

        async def write(key: int) -> tuple[object, ...]:
            async with single_store(DEFAULT_STORE, DynamoDBUnitOfWork()) as scope:
                scope.mutations = []
                await repository.create({"id": key})
                return tuple(event.ids for event in scope.mutations)

        events = await asyncio.gather(*(write(key) for key in (1, 2, 3, 4)))

        assert (events, client.started, client.finished, client.peak) == (
            [((1,),), ((2,),), ((3,),), ((4,),)],
            {1, 2, 3, 4},
            {1, 2, 3, 4},
            2,
        )
