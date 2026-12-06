from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, time
from threading import Barrier
from typing import Any
from uuid import UUID

import msgspec
import pytest

from loom.core.errors import Conflict, InvalidType, InvalidUse, InvalidValue
from loom.core.model import BaseModel, ColumnField
from loom.core.model.class_store import stored_on_class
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
from loom.stores.sqlalchemy.schema import get_compiled
from loom.testing import InMemoryRepository, make

from .conftest import (
    SEED,
    ArrayCommand,
    BackendCase,
    CheckedRecord,
    CreateOrder,
    DefaultCount,
    DetailedCommand,
    DetailedRecord,
    GeneratedRecord,
    OffsetRecord,
    OrderStatus,
    RecordDetail,
    StampedRecord,
    UpdateOrder,
    UuidRecord,
    require,
)

_FIRST = SEED[0]


class TestContractWrite:
    async def test_create_returns_output_with_an_id(
        self, case: BackendCase, repository: Any
    ) -> None:
        require(case, Creatable, Readable)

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
        require(case, Creatable, Readable)

        created = await repository.create(_FIRST)

        stored = await repository.get_by_id(created.id)
        assert (stored.tags, stored.priority) == ([], 0)

    async def test_create_many_stores_the_fields_left_at_their_default(
        self, case: BackendCase, repository: Any
    ) -> None:
        require(case, BulkCreatable, Readable)

        created = await repository.create_many(SEED[:2])

        stored = [await repository.get_by_id(row.id) for row in created]
        assert [(row.tags, row.priority) for row in stored] == [([], 0), ([], 0)]

    async def test_a_field_left_at_its_default_is_found_by_a_filter_on_it(
        self, case: BackendCase, repository: Any
    ) -> None:
        require(case, Creatable, Listable)
        await repository.create(_FIRST)
        spec = make(
            QuerySpec, filters=FilterGroup(filters=(FilterSpec("priority", FilterOp.EQ, 0),))
        )

        found = await repository.list_with_query(spec)

        assert [row.id for row in found.items] == [_FIRST.id]

    async def test_update_keeps_the_fields_the_caller_did_not_send(
        self, case: BackendCase, repository: Any
    ) -> None:
        require(case, Creatable, Updatable, Readable)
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
        require(case, Creatable)
        await repository.create(_FIRST)

        with pytest.raises(Conflict):
            await repository.create(_FIRST)

        assert (await stored_row(repository, _FIRST.id))["customer"] == "alice"

    async def test_update_changes_only_the_given_fields(
        self, case: BackendCase, seeded: Any
    ) -> None:
        require(case, Updatable, Readable)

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
        require(case, Updatable)

        assert await seeded.update(404, UpdateOrder(amount=1)) is None

    async def test_delete_reports_whether_the_row_existed(
        self, case: BackendCase, seeded: Any
    ) -> None:
        require(case, Deletable, Readable)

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
        self, repository: Any, change: dict[str, Any], error: type[Exception]
    ) -> None:
        with pytest.raises(error):
            await repository.update(404, change)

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
        ("change", "remove"),
        [
            pytest.param({"amount": "invalid"}, (), id="A1"),
            pytest.param({"amount": None}, (), id="C2"),
            pytest.param({}, ("amount",), id="C1"),
            pytest.param({}, ("id",), id="G2d"),
        ],
    )
    async def test_invalid_create_leaves_no_row(
        self, repository: Any, stored_row: Any, change: dict[str, Any], remove: tuple[str, ...]
    ) -> None:
        command = {**msgspec.structs.asdict(_FIRST), **change}
        with pytest.raises(InvalidValue):
            await repository.create(
                {name: value for name, value in command.items() if name not in remove}
            )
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

    async def test_A14_datetime_must_match_declared_timezone(
        self, repository: Any, stored_row: Any
    ) -> None:
        command = msgspec.structs.asdict(_FIRST)
        command["created_at"] = datetime(2026, 1, 3, 12, tzinfo=UTC)
        with pytest.raises(InvalidValue):
            await repository.create(command)
        assert await stored_row(repository, 1) is None

    @pytest.mark.parametrize("operation", ["create", "update"], ids=["create", "patch"])
    async def test_offset_error_names_every_invalid_column(
        self, open_repository: Any, operation: str
    ) -> None:
        async with open_repository(OffsetRecord) as repository:
            invalid = {"closed_at": datetime(2026, 1, 3, 12), "opens_at": time(8, tzinfo=UTC)}
            with pytest.raises(InvalidValue) as error:
                if operation == "create":
                    await repository.create({"id": 1, **invalid})
                else:
                    await repository.update(1, invalid)

            assert str(error.value) == (
                "OffsetRecord.closed_at: expected a value with a UTC offset; "
                "OffsetRecord.opens_at: expected a value without a UTC offset"
            )


class TestWriteSchema:
    def test_repositories_share_one_patch_type_per_model(self) -> None:
        first = InMemoryRepository(OffsetRecord)
        second = InMemoryRepository(OffsetRecord)

        assert first._writes._schema.patch_type is second._writes._schema.patch_type

    def test_overlapping_compilers_return_the_published_value(self) -> None:
        barrier = Barrier(2, timeout=5)

        @stored_on_class("__loom_test_value__")
        def compile_value(model: type) -> object:
            barrier.wait()
            return object()

        class DeferredModel:
            pass

        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = pool.map(compile_value, (DeferredModel, DeferredModel))

        assert first is second

    @pytest.mark.parametrize(
        ("nullable", "invalid"), [(False, True), (True, False)], ids=["invalid", "valid"]
    )
    def test_unresolved_model_can_be_retried(self, nullable: bool, invalid: bool) -> None:
        model = type(
            "DeferredRecord",
            (BaseModel,),
            {
                "__module__": __name__,
                "__annotations__": {"id": int, "value": "LaterValue"},
                "id": ColumnField(primary_key=True),
                "value": ColumnField(nullable=nullable),
            },
        )

        with pytest.raises(NameError, match="LaterValue"):
            InMemoryRepository(model)

        model.LaterValue = int | None
        if invalid:
            with pytest.raises(InvalidType, match="nullable contradicts"):
                InMemoryRepository(model)
        else:
            assert InMemoryRepository(model) is not None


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
        ("name", "value"),
        [
            pytest.param("itemId", 1, id="B5"),
            pytest.param("count", -1, id="G2g"),
        ],
    )
    async def test_partial_schema_validates_internal_names_and_constraints(
        self, open_repository: Any, name: str, value: int
    ) -> None:
        async with open_repository(DetailedRecord) as repository:
            with pytest.raises(InvalidUse if name == "itemId" else InvalidValue):
                await repository.update(1, {name: value})

    async def test_B8_nested_struct_is_revalidated(
        self, open_repository: Any, stored_row: Any
    ) -> None:
        detail = make(RecordDetail, amount=-1)
        async with open_repository(DetailedRecord) as repository:
            with pytest.raises(InvalidValue):
                await repository.create({"item_id": 1, "label": "new", "detail": detail})
            assert await stored_row(repository, 1) is None

    async def test_A19_plain_field_is_required_on_create(
        self, open_repository: Any, stored_row: Any
    ) -> None:
        async with open_repository(DetailedRecord) as repository:
            with pytest.raises(InvalidValue):
                await repository.create({"item_id": 1, "detail": {"amount": 3}})
            assert await stored_row(repository, 1) is None

    @pytest.mark.parametrize("empty", [msgspec.UNSET, None, []], ids=["unset", "null", "list"])
    async def test_A18_empty_projection_is_omitted(
        self, open_repository: Any, stored_row: Any, empty: Any
    ) -> None:
        async with open_repository(DetailedRecord) as repository:
            await repository.create(
                {"item_id": 1, "label": "first", "detail": {"amount": 3}, "projection": empty}
            )
            row = await stored_row(repository, 1)
        assert row.get("projection", msgspec.UNSET) is msgspec.UNSET

    async def test_A18_projection_value_is_refused(
        self, open_repository: Any, stored_row: Any
    ) -> None:
        async with open_repository(DetailedRecord) as repository:
            with pytest.raises(InvalidUse):
                await repository.create(
                    {"item_id": 1, "label": "first", "detail": {"amount": 3}, "projection": ["x"]}
                )
            assert await stored_row(repository, 1) is None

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

    async def test_A5_A7_C7_timestamp_uses_the_store_for_nonempty_operations(
        self, open_repository: Any, stored_row: Any
    ) -> None:
        old = datetime(2000, 1, 1, tzinfo=UTC)
        async with open_repository(StampedRecord) as repository:
            await repository.create({"id": 1, "label": "first", "created_at": old})
            original = await stored_row(repository, 1)
            await repository.update(1, {})
            unchanged = await stored_row(repository, 1)
            await repository.update(1, {"label": "second", "updated_at": old})
            updated = await stored_row(repository, 1)

        assert (
            str(original["created_at"])[:4] != "2000",
            original["updated_at"] == unchanged["updated_at"],
            str(updated["updated_at"])[:4] != "2000",
            updated["label"],
        ) == (True, True, True, "second")


class TestReadback:
    async def test_A15_creation_runs_the_invariant_before_writing(
        self, open_repository: Any, stored_row: Any
    ) -> None:
        async with open_repository(CheckedRecord) as repository:
            with pytest.raises(InvalidValue, match="quantity must be non-negative"):
                await repository.create({"id": 1, "quantity": -1})
            assert await stored_row(repository, 1) is None

    async def test_C9_C10_readback_failure_has_the_store_durability(
        self, case: BackendCase, open_repository: Any, stored_row: Any
    ) -> None:
        async with open_repository(CheckedRecord) as repository:
            await repository.create({"id": 1, "quantity": 1})
            with pytest.raises(ValueError, match="quantity must be non-negative"):
                await repository.update(1, {"quantity": -1})
            row = await stored_row(repository, 1)
        assert row["quantity"] == (1 if case.name in {"sqlalchemy", "in-memory"} else -1)

    async def test_C10_the_caller_can_roll_back_a_readback_failure(
        self, case: BackendCase, open_repository: Any, stored_row: Any
    ) -> None:
        if not case.transactions or case.name == "mongo-transactional":
            pytest.skip("requires a transaction with rollback of physical writes")
        async with open_repository(CheckedRecord) as repository:
            await repository.create({"id": 1, "quantity": 1})
            with pytest.raises(ValueError, match="quantity must be non-negative"):
                async with case.open_unit_of_work(repository):
                    await repository.update(1, {"quantity": -1})
            row = await stored_row(repository, 1)
        assert row["quantity"] == 1

    async def test_C10_sqlalchemy_reads_the_returned_row_in_a_joined_session(
        self, case: BackendCase, open_repository: Any, stored_row: Any
    ) -> None:
        if case.name != "sqlalchemy":
            pytest.skip("requires a SQLAlchemy identity map")
        async with open_repository(CheckedRecord) as repository:
            await repository.create({"id": 1, "quantity": 1})
            manager = repository.session_manager
            mapped = get_compiled(CheckedRecord, metadata=manager.metadata)
            with pytest.raises(ValueError, match="quantity must be non-negative"):
                async with case.open_unit_of_work(repository):
                    held = await manager.active_session.get(mapped, 1)
                    assert held is not None
                    await repository.update(1, {"quantity": -1})
            assert (await stored_row(repository, 1))["quantity"] == 1


class TestGeneratedIdentity:
    @pytest.mark.parametrize(
        "command", [{"label": "new"}, {"label": "new", "id": None}], ids=["omitted", "null"]
    )
    async def test_A4_E4_integer_generation_follows_the_binding(
        self, case: BackendCase, open_repository: Any, stored_row: Any, command: dict[str, Any]
    ) -> None:
        if case.name in {"sqlalchemy", "in-memory"}:
            async with open_repository(GeneratedRecord) as repository:
                created = await repository.create(command)
                assert (await stored_row(repository, created.id))["label"] == "new"
        else:
            with pytest.raises(InvalidUse, match="cannot execute generated_id"):
                async with open_repository(GeneratedRecord):
                    pytest.fail("store accepted a sequence declaration")
