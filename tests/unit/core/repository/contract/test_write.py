from __future__ import annotations

from contextlib import nullcontext
from datetime import UTC, datetime, time
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

import msgspec
import pytest

from loom.core.errors import Conflict, InvalidUse, InvalidValue
from loom.core.model import BaseModel
from loom.core.stores.repository import (
    BulkCreatable,
    Creatable,
    Deletable,
    FilterGroup,
    FilterOp,
    FilterSpec,
    Listable,
    OnConflict,
    QuerySpec,
    Readable,
    Updatable,
)
from loom.testing import make

from ._doubles import (
    SEED,
    AcmeContractOrder,
    AmountDetail,
    ArrayCommand,
    BackendCase,
    CheckedRecord,
    CountDetail,
    CreatedOnlyRecord,
    CreateOrder,
    DefaultCount,
    DetailedCommand,
    DetailedRecord,
    GeneratedRecord,
    NativeUuidRecord,
    ObjectIdRecord,
    OffsetRecord,
    OrderStatus,
    RecordDetail,
    StampedRecord,
    TaggedDetailRecord,
    UpdateOnlyRecord,
    UpdateOrder,
    UuidRecord,
)

_FIRST = SEED[0]
_ORDER = msgspec.structs.asdict(_FIRST)
_DETAIL = {"item_id": 1, "label": "new", "detail": {"amount": 3}}


class TestContractWrite:
    async def test_create_returns_output_with_an_id(
        self, case: BackendCase, repository: Any
    ) -> None:
        case.require(Creatable, Readable)

        created = await repository.create(_FIRST)

        assert isinstance(created, case.model)
        assert created.id is not None
        assert created.customer == _FIRST.customer
        assert type(created.status) is OrderStatus
        assert isinstance(created.created_at, datetime)
        assert await repository.get_by_id(created.id) == created

    async def test_create_stores_the_fields_left_at_their_default(
        self, case: BackendCase, repository: Any
    ) -> None:
        case.require(Creatable, Readable)

        created = await repository.create(_FIRST)

        stored = await repository.get_by_id(created.id)
        assert (stored.tags, stored.priority) == ([], 0)

    async def test_create_many_stores_the_fields_left_at_their_default(
        self, case: BackendCase, repository: Any
    ) -> None:
        case.require(BulkCreatable, Readable)

        created = await repository.create_many(SEED[:2])

        stored = [await repository.get_by_id(row.id) for row in created]
        assert [(row.tags, row.priority) for row in stored] == [([], 0), ([], 0)]

    async def test_a_field_left_at_its_default_is_found_by_a_filter_on_it(
        self, case: BackendCase, repository: Any
    ) -> None:
        case.require(Creatable, Listable)
        await repository.create(_FIRST)
        spec = make(
            QuerySpec, filters=FilterGroup(filters=(FilterSpec("priority", FilterOp.EQ, 0),))
        )

        found = await repository.list_with_query(spec)

        assert [row.id for row in found.items] == [_FIRST.id]

    async def test_update_keeps_the_fields_the_caller_did_not_send(
        self, case: BackendCase, repository: Any
    ) -> None:
        case.require(Creatable, Updatable, Readable)
        sent = CreateOrder(
            id=9,
            customer="gina",
            amount=5,
            status=OrderStatus.PAID,
            created_at=_FIRST.created_at,
            note="gift",
            tags=["a"],
            priority=4,
        )
        await repository.create(sent)

        updated = await repository.update(9, UpdateOrder(status=OrderStatus.CANCELLED))

        assert updated is not None
        assert (updated.note, updated.tags, updated.priority) == ("gift", ["a"], 4)

    async def test_create_duplicate_key_raises_conflict(
        self, case: BackendCase, repository: Any, stored_row: Any
    ) -> None:
        case.require(Creatable)
        await repository.create(_FIRST)

        with pytest.raises(Conflict):
            await repository.create(_FIRST)

        assert (await stored_row(repository, _FIRST.id))["customer"] == "alice"

    async def test_update_changes_only_the_given_fields(
        self, case: BackendCase, seeded: Any
    ) -> None:
        case.require(Updatable, Readable)

        updated = await seeded.update(_FIRST.id, UpdateOrder(status=OrderStatus.CANCELLED))

        assert updated is not None
        assert updated.status == OrderStatus.CANCELLED
        assert type(updated.status) is OrderStatus
        assert isinstance(updated.created_at, datetime)
        assert (updated.customer, updated.amount, updated.note) == (
            _FIRST.customer,
            _FIRST.amount,
            _FIRST.note,
        )
        assert await seeded.get_by_id(_FIRST.id) == updated

    async def test_update_missing_returns_none(self, case: BackendCase, seeded: Any) -> None:
        case.require(Updatable)

        assert await seeded.update(404, UpdateOrder(amount=1)) is None

    async def test_delete_reports_whether_the_row_existed(
        self, case: BackendCase, seeded: Any
    ) -> None:
        case.require(Deletable, Readable)

        assert await seeded.delete(_FIRST.id) is True
        assert await seeded.get_by_id(_FIRST.id) is None
        assert await seeded.delete(_FIRST.id) is False


class TestWriteRefusals:
    @pytest.mark.parametrize(
        ("change", "error"),
        [
            pytest.param({"id": 2}, InvalidUse, id="C4"),
            pytest.param({"unknown": 1}, InvalidUse, id="B5"),
            pytest.param({"amount": None}, InvalidValue, id="C6"),
        ],
    )
    async def test_invalid_patch_is_refused_before_lookup(
        self, seeded: Any, change: dict[str, Any], error: type[Exception]
    ) -> None:
        original = await seeded.get_by_id(1)
        with pytest.raises(error):
            await seeded.update(404, change)
        with pytest.raises(error):
            await seeded.update(1, change)
        assert await seeded.get_by_id(1) == original

    @pytest.mark.parametrize(
        "on_conflict", [OnConflict.ERROR, OnConflict.IGNORE], ids=["error", "ignore"]
    )
    async def test_C3_invalid_last_member_leaves_batch_empty(
        self, repository: Any, on_conflict: OnConflict, stored_row: Any
    ) -> None:
        invalid = make(
            CreateOrder,
            id=2,
            customer="anna",
            amount="invalid",
            status=OrderStatus.PENDING,
            created_at=datetime(2026, 1, 1),
        )
        with pytest.raises(InvalidValue):
            await repository.create_many((_FIRST, invalid), on_conflict=on_conflict)
        assert await stored_row(repository, 1) is None


class TestStoredValues:
    async def test_A1_A2_creation_converts_values_and_stores_model_defaults(
        self, repository: Any, stored_row: Any
    ) -> None:
        await repository.create(
            {
                "id": 1,
                "customer": "alice",
                "amount": 30,
                "status": "paid",
                "created_at": datetime(2026, 1, 3, 12),
            }
        )

        row = await stored_row(repository, 1)
        assert (row["status"], row["tags"], row["priority"]) == ("paid", [], 0)

    async def test_C4_C6_patch_can_repeat_identity_and_store_null(
        self, case: BackendCase, seeded: Any, stored_row: Any
    ) -> None:
        await seeded.update(3, {"id": 3, "note": None})

        assert (await stored_row(seeded, 3))["note"] is None

    @pytest.mark.parametrize(
        ("model", "command", "error", "message"),
        [
            pytest.param(
                AcmeContractOrder,
                {**_ORDER, "amount": "invalid"},
                InvalidValue,
                r"Expected `int`.*amount",
                id="A1",
            ),
            pytest.param(
                AcmeContractOrder,
                {**_ORDER, "amount": None},
                InvalidValue,
                "amount: expected a non-null value",
                id="C2",
            ),
            pytest.param(
                AcmeContractOrder,
                {k: v for k, v in _ORDER.items() if k != "amount"},
                InvalidValue,
                r"missing required field `amount`|required columns missing: amount",
                id="C1",
            ),
            pytest.param(
                AcmeContractOrder,
                {k: v for k, v in _ORDER.items() if k != "id"},
                InvalidValue,
                r"missing required field `id`|required columns missing: id",
                id="G2d",
            ),
            pytest.param(
                AcmeContractOrder,
                {**_ORDER, "extra": 1},
                InvalidUse,
                "unknown write fields",
                id="B5",
            ),
            pytest.param(
                AcmeContractOrder,
                {**_ORDER, "created_at": datetime(2026, 1, 3, 12, tzinfo=UTC)},
                InvalidValue,
                "without a UTC offset",
                id="A14",
            ),
            pytest.param(
                DetailedRecord,
                {**_DETAIL, "detail": make(RecordDetail, amount=-1)},
                InvalidValue,
                "",
                id="B8",
            ),
            pytest.param(
                DetailedRecord,
                {"item_id": 1, "detail": {"amount": 3}},
                InvalidValue,
                "",
                id="A19",
            ),
            pytest.param(
                CheckedRecord,
                {"id": 1, "quantity": -1},
                InvalidValue,
                "quantity must be non-negative",
                id="A15",
            ),
        ],
    )
    async def test_invalid_create_leaves_no_row(
        self,
        open_repository: Any,
        stored_row: Any,
        model: type[BaseModel],
        command: dict[str, Any],
        error: type[Exception],
        message: str,
    ) -> None:
        async with open_repository(model) as repository:
            with pytest.raises(error, match=message or None):
                await repository.create(command)
            assert await stored_row(repository, 1) is None

    @pytest.mark.parametrize(
        ("payload", "note"),
        [({"priority": 2}, "rush"), ({"note": None}, None)],
        ids=["omitted", "null"],
    )
    async def test_P1_patch_presence_controls_the_stored_value(
        self, seeded: Any, stored_row: Any, payload: dict[str, Any], note: str | None
    ) -> None:
        await seeded.update(3, UpdateOrder.from_payload(payload)[0])

        assert (await stored_row(seeded, 3))["note"] == note

    @pytest.mark.parametrize("operation", ["create", "patch"], ids=["create", "patch"])
    async def test_null_error_names_every_non_nullable_column(
        self, repository: Any, operation: str
    ) -> None:
        invalid = {"customer": None, "amount": None}
        message = (
            "AcmeContractOrder.amount: expected a non-null value; "
            "AcmeContractOrder.customer: expected a non-null value"
        )
        with pytest.raises(InvalidValue, match=message):
            if operation == "create":
                await repository.create({**_ORDER, **invalid})
            else:
                await repository.update(1, invalid)

    @pytest.mark.parametrize("operation", ["create", "update"], ids=["create", "patch"])
    @pytest.mark.parametrize(
        ("invalid", "refusal"),
        [
            pytest.param(
                {"closed_at": datetime(2026, 1, 3, 12), "opens_at": time(8, tzinfo=UTC)},
                "closed_at: expected a value with a UTC offset; "
                "OffsetRecord.opens_at: expected a value without a UTC offset",
                id="all-invalid-fields",
            ),
            pytest.param(
                {"zoned_at": time(8, tzinfo=ZoneInfo("Europe/Madrid"))},
                "zoned_at: expected a value with a UTC offset",
                id="zone-without-offset",
            ),
            pytest.param(
                {"zoned_at": time(8)},
                "zoned_at: expected a value with a UTC offset",
                id="no-zone",
            ),
        ],
    )
    async def test_offset_error_names_every_invalid_column(
        self, open_repository: Any, operation: str, invalid: dict[str, Any], refusal: str
    ) -> None:
        async with open_repository(OffsetRecord) as repository:
            with pytest.raises(InvalidValue) as error:
                if operation == "create":
                    await repository.create(
                        {
                            "id": 1,
                            "closed_at": datetime(2026, 1, 3, 12, tzinfo=UTC),
                            "opens_at": time(8),
                            **invalid,
                        }
                    )
                else:
                    await repository.update(1, invalid)
        assert str(error.value) == f"OffsetRecord.{refusal}"


class TestWriteShapes:
    async def test_B1_B2_B4_G2a_names_tags_and_default_presence(
        self, open_repository: Any, stored_row: Any
    ) -> None:
        detail = make(RecordDetail, amount=3)
        async with open_repository(DetailedRecord) as repository:
            await repository.create(make(DetailedCommand, item_id=1, label="first", detail=detail))
            await repository.create({"item_id": 2, "label": "first", "detail": detail, "count": 4})
            await repository.update(2, make(DefaultCount, count=0))
            rows = [await stored_row(repository, key) for key in (1, 2)]

        assert [(row["label"], row["count"], "type" in row, "itemId" in row) for row in rows] == [
            ("first", 0, False, False),
            ("first", 0, False, False),
        ]

    @pytest.mark.parametrize(
        ("name", "value", "error", "message"),
        [
            pytest.param("itemId", 1, InvalidUse, "unknown write fields", id="B5"),
            pytest.param("count", -1, InvalidValue, r"Expected `int`.*>= 0", id="G2g"),
        ],
    )
    async def test_partial_schema_validates_internal_names_and_constraints(
        self, open_repository: Any, name: str, value: int, error: type[Exception], message: str
    ) -> None:
        async with open_repository(DetailedRecord) as repository:
            with pytest.raises(error, match=message):
                await repository.update(1, {name: value})

    @pytest.mark.parametrize("value", [msgspec.UNSET, None, []], ids=["unset", "null", "empty"])
    @pytest.mark.parametrize("operation", ["create", "patch"], ids=["create", "patch"])
    async def test_A18_empty_projection_is_omitted(
        self, open_repository: Any, stored_row: Any, value: Any, operation: str
    ) -> None:
        async with open_repository(DetailedRecord) as repository:
            if operation == "create":
                await repository.create({**_DETAIL, "projection": value})
            else:
                await repository.create(_DETAIL)
                await repository.update(1, {"projection": value})
            row = await stored_row(repository, 1)
        assert row.get("projection", msgspec.UNSET) is msgspec.UNSET

    @pytest.mark.parametrize("operation", ["create", "patch"], ids=["create", "patch"])
    async def test_A18_populated_projection_is_refused(
        self, open_repository: Any, operation: str
    ) -> None:
        async with open_repository(DetailedRecord) as repository:
            with pytest.raises(InvalidUse, match="projection is read-only"):
                if operation == "create":
                    await repository.create({**_DETAIL, "projection": ["fallback"]})
                else:
                    await repository.update(1, {"projection": ["fallback"]})

    async def test_B3_array_command_in_batch_is_refused(
        self, repository: Any, stored_row: Any
    ) -> None:
        array = make(
            ArrayCommand,
            id=2,
            customer="anna",
            amount=10,
            status=OrderStatus.PENDING,
            created_at=datetime(2026, 1, 1),
        )
        with pytest.raises(InvalidUse, match="array-like"):
            await repository.create_many((_FIRST, array))
        assert await stored_row(repository, 1) is None


class TestTaggedDetail:
    @pytest.mark.parametrize("operation", ["create", "patch"], ids=["create", "patch"])
    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            pytest.param({"type": "count", "count": 2}, make(CountDetail, count=2), id="count-map"),
            pytest.param(make(CountDetail, count=2), make(CountDetail, count=2), id="count-struct"),
            pytest.param(
                {"type": "amount", "amount": 3}, make(AmountDetail, amount=3), id="amount-map"
            ),
            pytest.param(
                make(AmountDetail, amount=3), make(AmountDetail, amount=3), id="amount-struct"
            ),
        ],
    )
    async def test_dispatches_the_tag(
        self, open_repository: Any, operation: str, value: Any, expected: Any
    ) -> None:
        async with open_repository(TaggedDetailRecord) as repository:
            if operation == "create":
                result = await repository.create({"id": 1, "detail": value})
            else:
                await repository.create({"id": 1, "detail": {"type": "count", "count": 0}})
                result = await repository.update(1, {"detail": value})

        assert result.detail == expected

    @pytest.mark.parametrize("operation", ["create", "patch"], ids=["create", "patch"])
    async def test_validates_the_second_arm(self, open_repository: Any, operation: str) -> None:
        command = {"detail": make(AmountDetail, amount=-1)}
        async with open_repository(TaggedDetailRecord) as repository:
            with pytest.raises(InvalidValue, match=r"Expected `int`.*>= 0.*detail.amount"):
                if operation == "create":
                    await repository.create({"id": 1, **command})
                else:
                    await repository.update(1, command)


class TestUuidIdentity:
    @pytest.mark.parametrize("model", [UuidRecord, NativeUuidRecord], ids=["str", "uuid"])
    @pytest.mark.parametrize("operation", ["create", "create_many"], ids=["single", "bulk"])
    async def test_returned_uuid_key_can_read_and_update(
        self, case: BackendCase, open_repository: Any, model: type[BaseModel], operation: str
    ) -> None:
        case.require(Creatable, BulkCreatable, Readable, Updatable)
        async with open_repository(model) as repository:
            if operation == "create":
                created = await repository.create({})
            else:
                (created,) = await repository.create_many([{}], on_conflict=OnConflict.IGNORE)
            assert isinstance(created.id, str if model is UuidRecord else UUID)
            assert UUID(str(created.id)).version == 4
            assert await repository.get_by_id(created.id) == created
            updated = await repository.update(created.id, {"label": "second"})
            assert updated.label == "second"


class TestDestinationFills:
    @pytest.mark.parametrize("command", [{}, {"id": None}], ids=["omitted", "null"])
    async def test_A6_E2_uuid_defaults_cover_pk_and_regular_columns(
        self, open_repository: Any, stored_row: Any, command: dict[str, Any]
    ) -> None:
        async with open_repository(UuidRecord) as repository:
            created = await repository.create(command)
            row = await stored_row(repository, created.id)
        assert tuple(UUID(str(row[name])).version for name in ("optional_code", "code")) == (4, 4)

    async def test_E2_bulk_can_omit_every_column(
        self, open_repository: Any, stored_row: Any
    ) -> None:
        async with open_repository(UuidRecord) as repository:
            (created,) = await repository.create_many([{}], on_conflict=OnConflict.IGNORE)
            row = await stored_row(repository, created.id)
        assert UUID(str(row["code"])).version == 4

    async def test_A6_explicit_values_and_nullable_uuid_override_fill(
        self, open_repository: Any, stored_row: Any
    ) -> None:
        async with open_repository(UuidRecord) as repository:
            await repository.create(
                {
                    "id": "manual",
                    "optional_code": None,
                    "code": "4698adca-ea44-4f89-94ba-168fef3d75b6",
                }
            )
            row = await stored_row(repository, "manual")
        assert (row["optional_code"], str(row["code"])) == (
            None,
            "4698adca-ea44-4f89-94ba-168fef3d75b6",
        )

    @pytest.mark.parametrize("operation", ["create", "create_many"], ids=["single", "bulk"])
    @pytest.mark.parametrize("supplied", [False, True], ids=["omitted", "supplied"])
    @pytest.mark.parametrize("model", [StampedRecord, CreatedOnlyRecord], ids=["aware", "naive"])
    async def test_now_creation_uses_the_store_clock(
        self,
        case: BackendCase,
        open_repository: Any,
        model: type[BaseModel],
        operation: str,
        supplied: bool,
    ) -> None:
        command = {"id": 1, "label": "first"}
        if supplied:
            command["created_at"] = datetime(2000, 1, 1, tzinfo=UTC)
        now = datetime.now(UTC)
        before = now.replace(microsecond=0)
        async with open_repository(model) as repository:
            if operation == "create":
                created = await repository.create(command)
            else:
                (created,) = await repository.create_many([command])
        if case.keeps_datetime_offsets and model is StampedRecord:
            assert before <= created.created_at <= datetime.now(UTC)
        else:
            assert created.created_at.utcoffset() is None

    async def test_empty_patch_leaves_timestamps_unchanged(self, open_repository: Any) -> None:
        async with open_repository(StampedRecord) as repository:
            created = await repository.create({"id": 1, "label": "first"})
            assert await repository.update(1, {}) == created

    @pytest.mark.parametrize(
        "model", [StampedRecord, CreatedOnlyRecord], ids=["both", "created-only"]
    )
    async def test_patch_preserves_the_creation_time(
        self, open_repository: Any, model: type[BaseModel]
    ) -> None:
        async with open_repository(model) as repository:
            created = await repository.create({"id": 1, "label": "first"})
            updated = await repository.update(1, {"label": "second"})
            assert updated.created_at == created.created_at

    async def test_patch_stamps_updated_at(self, case: BackendCase, open_repository: Any) -> None:
        old = datetime(2000, 1, 1, tzinfo=UTC)
        async with open_repository(StampedRecord) as repository:
            created = await repository.create({"id": 1, "label": "first", "updated_at": old})
            updated = await repository.update(1, {"label": "second", "updated_at": old})
            if case.keeps_datetime_offsets:
                assert created.updated_at <= updated.updated_at <= datetime.now(UTC)
            else:
                assert updated.updated_at.utcoffset() is None

    async def test_update_only_now_accepts_the_declaration_string(
        self, case: BackendCase, open_repository: Any
    ) -> None:
        before = datetime.now(UTC).replace(microsecond=0)
        async with open_repository(UpdateOnlyRecord) as repository:
            await repository.create({"id": 1, "label": "first"})
            updated = await repository.update(1, {"label": "second"})
        if case.keeps_datetime_offsets:
            assert before <= updated.touched_at <= datetime.now(UTC)
        else:
            assert updated.touched_at.utcoffset() is None


class TestReadback:
    async def test_C9_C10_readback_failure_has_the_store_durability(
        self, case: BackendCase, open_repository: Any, stored_row: Any
    ) -> None:
        async with open_repository(CheckedRecord) as repository:
            await repository.create({"id": 1, "quantity": 1})
            unit_of_work = (
                case.open_unit_of_work(repository)
                if case.joins_caller_transaction
                else nullcontext()
            )
            with pytest.raises(ValueError, match="quantity must be non-negative"):
                async with unit_of_work:
                    await repository.update(1, {"quantity": -1})
            row = await stored_row(repository, 1)
        assert row["quantity"] == (1 if case.rejects_write_on_readback_failure else -1)


class TestGeneratedIdentity:
    async def test_object_id_is_refused_when_the_store_cannot_execute_it(
        self, case: BackendCase, open_repository: Any
    ) -> None:
        if case.supports_object_id:
            pytest.skip("the store can bind an ObjectId policy")
        with pytest.raises(
            InvalidUse, match="ObjectIdRecord.id: the store cannot execute object_id"
        ):
            async with open_repository(ObjectIdRecord):
                pytest.fail("the repository accepted OBJECT_ID")

    @pytest.mark.parametrize(
        "command", [{"label": "new"}, {"label": "new", "id": None}], ids=["omitted", "null"]
    )
    async def test_A4_E4_integer_generation_follows_the_binding(
        self, case: BackendCase, open_repository: Any, stored_row: Any, command: dict[str, Any]
    ) -> None:
        if case.generates_integer_keys:
            async with open_repository(GeneratedRecord) as repository:
                created = await repository.create(command)
                assert (await stored_row(repository, created.id))["label"] == "new"
        else:
            with pytest.raises(InvalidUse, match="cannot execute generated_id"):
                async with open_repository(GeneratedRecord):
                    pytest.fail("store accepted a sequence declaration")
