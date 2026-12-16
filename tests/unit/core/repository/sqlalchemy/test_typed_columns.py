"""Typed values on the SQLAlchemy write and filter paths: JSON columns, related structs."""

from __future__ import annotations

from datetime import datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

import pytest
from msgspec.structs import replace
from sqlalchemy import and_, bindparam, func, select, text

from loom.core.errors import BoundaryValidationError, UnknownKey
from loom.core.model import BaseModel
from loom.core.stores.repository import CursorCodec
from loom.core.stores.repository.query import (
    FilterGroup,
    FilterOp,
    FilterSpec,
    PaginationMode,
    QuerySpec,
    SortSpec,
)
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import get_compiled
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import make

from ._doubles import (
    _Case,
    _CreateBadge,
    _CreateCase,
    _CreateCustomer,
    _CreateDoc,
    _CreateMark,
    _CreatePass,
    _CreateSlot,
    _CreateSwatch,
    _CreateTag,
    _CreateTicket,
    _Customer,
    _CustomerOut,
    _Doc,
    _Level,
    _Mark,
    _Pass,
    _Shade,
    _Slot,
    _State,
    _Swatch,
    _Tag,
    _Ticket,
    _TypedBadge,
)
from .conftest import LookupValue, QueryCompilerFor

_CODEC = CursorCodec(signing="ephemeral")


_STAMP = datetime(2026, 1, 3, 12, 0)
_AWARE_TIME = time(8, 30, tzinfo=timezone(timedelta(hours=2)))
_NAIVE_TIME = time(8, 30)
# A zone on a time gives it no offset: utcoffset() is None.
_ZONED_TIME = time(8, 30, tzinfo=ZoneInfo("Europe/Madrid"))
_META = {"when": datetime(2026, 1, 3, 12, 0), "price": Decimal("9.5"), "tags": ["a"]}
_META_STORED = {"when": "2026-01-03T12:00:00", "price": "9.5", "tags": ["a"]}


class TestJsonColumns:
    async def test_datetime_and_decimal_inside_a_json_column_round_trip(
        self, typed_session_manager: SessionManager, ephemeral_cursor_codec: CursorCodec
    ) -> None:
        repo: SQLAlchemyRepository[_Doc, int] = SQLAlchemyRepository(
            session_manager=typed_session_manager,
            model=_Doc,
            cursor_codec=ephemeral_cursor_codec,
        )

        created = await repo.create(make(_CreateDoc, stamped_at=_STAMP, meta=_META))
        stored = await repo.get_by_id(created.id)

        assert created.stamped_at == _STAMP
        assert created.meta == _META_STORED
        assert stored is not None
        assert (stored.stamped_at, stored.meta) == (_STAMP, _META_STORED)


class TestEnumColumns:
    async def test_enum_values_are_stored_read_back_and_filtered_by_equality(
        self, typed_session_manager: SessionManager, ephemeral_cursor_codec: CursorCodec
    ) -> None:
        repo: SQLAlchemyRepository[_Case, int] = SQLAlchemyRepository(
            session_manager=typed_session_manager,
            model=_Case,
            cursor_codec=ephemeral_cursor_codec,
        )
        created = await repo.create(make(_CreateCase, state=_State.CLOSED, level=_Level.HIGH))
        await repo.create(make(_CreateCase, state=_State.OPEN, level=_Level.LOW))

        stored = await repo.get_by_id(created.id)
        query = make(
            QuerySpec,
            filters=make(
                FilterGroup,
                filters=(
                    make(FilterSpec, field="state", op=FilterOp.EQ, value=_State.CLOSED),
                    make(FilterSpec, field="level", op=FilterOp.EQ, value=_Level.HIGH),
                ),
            ),
        )
        found = await repo.list_with_query(query)
        async with typed_session_manager.engine.connect() as connection:
            raw = await connection.execute(text("SELECT state, level FROM typed_cases"))

        assert stored is not None
        assert (stored.state, stored.level) == (_State.CLOSED, _Level.HIGH)
        assert [item.id for item in found.items] == [created.id]
        assert sorted(raw.all()) == [("closed", 2), ("open", 1)]


_REF = UUID("6f1c1e0e-7a1b-4c1e-9d1e-1b2c3d4e5f60")
_OTHER_REF = UUID("0b9d2f1c-1111-4c1e-9d1e-1b2c3d4e5f60")


class TestUuidColumns:
    async def test_a_uuid_is_stored_as_hex_read_back_and_filtered_by_equality(
        self, typed_session_manager: SessionManager
    ) -> None:
        repo: SQLAlchemyRepository[_TypedBadge, int] = SQLAlchemyRepository(
            session_manager=typed_session_manager,
            model=_TypedBadge,
            cursor_codec=_CODEC,
        )
        created = await repo.create(make(_CreateBadge, ref=_REF))
        await repo.create(make(_CreateBadge, ref=_OTHER_REF))

        stored = await repo.get_by_id(created.id)
        query = make(
            QuerySpec,
            filters=make(
                FilterGroup, filters=(make(FilterSpec, field="ref", op=FilterOp.EQ, value=_REF),)
            ),
        )
        found = await repo.list_with_query(query)
        async with typed_session_manager.engine.connect() as connection:
            raw = await connection.execute(text("SELECT ref FROM typed_badges ORDER BY id"))

        assert stored is not None
        assert stored.ref == _REF
        assert [item.id for item in found.items] == [created.id]
        assert raw.scalars().all() == [_REF.hex, _OTHER_REF.hex]

    async def test_a_bare_uuid_annotation_round_trips_as_hex(
        self, typed_session_manager: SessionManager
    ) -> None:
        repo: SQLAlchemyRepository[_Pass, int] = SQLAlchemyRepository(
            session_manager=typed_session_manager,
            model=_Pass,
            cursor_codec=_CODEC,
        )

        created = await repo.create(make(_CreatePass, ref=_REF))
        stored = await repo.get_by_id(created.id)
        async with typed_session_manager.engine.connect() as connection:
            raw = await connection.execute(text("SELECT ref FROM typed_passes"))

        assert stored is not None
        assert stored.ref == _REF
        assert raw.scalars().all() == [_REF.hex]

    async def test_a_cursor_walk_sorted_by_a_uuid_pages_in_uuid_order(
        self, typed_session_manager: SessionManager
    ) -> None:
        repo: SQLAlchemyRepository[_TypedBadge, int] = SQLAlchemyRepository(
            session_manager=typed_session_manager,
            model=_TypedBadge,
            cursor_codec=_CODEC,
        )
        refs = [UUID(int=value << 64) for value in (7, 2, 9, 4, 1)]
        await repo.create_many([make(_CreateBadge, ref=ref) for ref in refs])

        walked: list[UUID] = []
        cursor: str | None = None
        pages = 0
        while True:
            page = await repo.list_with_query(
                make(
                    QuerySpec,
                    sort=(SortSpec(field="ref", direction="DESC"),),
                    pagination=PaginationMode.CURSOR,
                    limit=2,
                    cursor=cursor,
                )
            )
            walked += [item.ref for item in page.items]
            pages += 1
            cursor = page.next_cursor
            if cursor is None:
                break

        assert walked == sorted(refs, reverse=True)
        assert pages == 3


_OFFSET_REFUSAL = (("opens_at", "expected a value without a UTC offset"),)
_OFFSET_REQUIRED = (("closes_at", "expected a value with a UTC offset"),)


class TestTimeColumns:
    @pytest.mark.parametrize(
        ("op", "value"), [(FilterOp.EQ, _AWARE_TIME), (FilterOp.IN, [_NAIVE_TIME, _AWARE_TIME])]
    )
    def test_filtering_a_time_column_by_an_aware_time_is_refused(
        self,
        typed_session_manager: SessionManager,
        query_compiler_for: QueryCompilerFor,
        op: FilterOp,
        value: Any,
    ) -> None:
        group = make(FilterGroup, filters=(make(FilterSpec, field="opens_at", op=op, value=value),))
        compiler = query_compiler_for(_Slot)

        with pytest.raises(BoundaryValidationError) as caught:
            compiler.compile_filter(group)

        assert (caught.value.code, caught.value.violations) == ("query_validation", _OFFSET_REFUSAL)

    async def test_looking_up_a_time_column_by_an_aware_time_is_refused(
        self, typed_session_manager: SessionManager, lookup_value: LookupValue
    ) -> None:
        repo: SQLAlchemyRepository[_Slot, int] = SQLAlchemyRepository(
            session_manager=typed_session_manager,
            model=_Slot,
            cursor_codec=_CODEC,
        )

        with pytest.raises(BoundaryValidationError) as caught:
            await lookup_value(repo, "opens_at", _AWARE_TIME)

        assert (caught.value.code, caught.value.violations) == ("query_validation", _OFFSET_REFUSAL)

    async def test_an_aware_time_in_a_json_column_keeps_its_offset(
        self, typed_session_manager: SessionManager
    ) -> None:
        repo: SQLAlchemyRepository[_Slot, int] = SQLAlchemyRepository(
            session_manager=typed_session_manager,
            model=_Slot,
            cursor_codec=_CODEC,
        )

        created = await repo.create(
            make(_CreateSlot, opens_at=_NAIVE_TIME, noted_at=_AWARE_TIME, closes_at=_AWARE_TIME)
        )
        stored = await repo.get_by_id(created.id)

        assert stored is not None
        assert (stored.opens_at, stored.noted_at) == (_NAIVE_TIME, _AWARE_TIME)


class TestTimeOffsetEscapeHatches:
    @pytest.mark.parametrize(
        ("field", "bound"),
        [("closes_at", _AWARE_TIME), ("noted_at", _AWARE_TIME.isoformat())],
    )
    def test_a_column_that_keeps_the_offset_accepts_an_aware_filter_value(
        self,
        typed_session_manager: SessionManager,
        query_compiler_for: QueryCompilerFor,
        field: str,
        bound: object,
    ) -> None:
        group = make(
            FilterGroup, filters=(make(FilterSpec, field=field, op=FilterOp.EQ, value=_AWARE_TIME),)
        )

        clause = query_compiler_for(_Slot).compile_filter(group)

        assert list(clause.compile().params.values()) == [bound]

    def test_plain_time_filter_accepts_a_timezone_without_an_offset(
        self,
        typed_session_manager: SessionManager,
        query_compiler_for: QueryCompilerFor,
    ) -> None:
        group = make(
            FilterGroup,
            filters=(make(FilterSpec, field="opens_at", op=FilterOp.EQ, value=_ZONED_TIME),),
        )
        clause = query_compiler_for(_Slot).compile_filter(group)

        assert list(clause.compile().params.values()) == [_ZONED_TIME]

    @pytest.mark.parametrize(
        ("op", "value"),
        [
            (FilterOp.EQ, _NAIVE_TIME),
            (FilterOp.EQ, _ZONED_TIME),
            (FilterOp.IN, [_AWARE_TIME, _NAIVE_TIME]),
        ],
    )
    def test_a_time_with_time_zone_column_refuses_a_filter_value_without_offset(
        self,
        typed_session_manager: SessionManager,
        query_compiler_for: QueryCompilerFor,
        op: FilterOp,
        value: Any,
    ) -> None:
        group = make(
            FilterGroup, filters=(make(FilterSpec, field="closes_at", op=op, value=value),)
        )
        compiler = query_compiler_for(_Slot)

        with pytest.raises(BoundaryValidationError) as caught:
            compiler.compile_filter(group)

        assert (caught.value.code, caught.value.violations) == (
            "query_validation",
            _OFFSET_REQUIRED,
        )

    async def test_a_time_with_time_zone_column_refuses_a_naive_lookup_value(
        self, typed_session_manager: SessionManager, lookup_value: LookupValue
    ) -> None:
        repo: SQLAlchemyRepository[_Slot, int] = SQLAlchemyRepository(
            session_manager=typed_session_manager,
            model=_Slot,
            cursor_codec=_CODEC,
        )

        with pytest.raises(BoundaryValidationError) as caught:
            await lookup_value(repo, "closes_at", _NAIVE_TIME)

        assert (caught.value.code, caught.value.violations) == (
            "query_validation",
            _OFFSET_REQUIRED,
        )


class TestLookupValues:
    async def test_a_lookup_by_a_plain_enum_matches_what_the_write_stored(
        self, typed_session_manager: SessionManager, lookup_value: LookupValue
    ) -> None:
        repo: SQLAlchemyRepository[_Swatch, int] = SQLAlchemyRepository(
            session_manager=typed_session_manager,
            model=_Swatch,
            cursor_codec=_CODEC,
        )
        await repo.create(make(_CreateSwatch, shade=_Shade.DARK))

        found = await lookup_value(repo, "shade", _Shade.DARK)

        assert found

    @pytest.mark.parametrize(
        ("model", "field"),
        [(_Swatch, "nope"), (_Swatch, "metadata"), (_Ticket, "customer")],
    )
    async def test_a_lookup_on_a_name_that_is_not_a_column_is_refused(
        self,
        typed_session_manager: SessionManager,
        model: type[BaseModel],
        field: str,
        lookup_value: LookupValue,
    ) -> None:
        repo: SQLAlchemyRepository[Any, int] = SQLAlchemyRepository(
            session_manager=typed_session_manager,
            model=model,
            cursor_codec=_CODEC,
        )

        with pytest.raises(UnknownKey):
            await lookup_value(repo, field, 1)


class TestRelatedStructs:
    def test_output_renames_fields_of_a_loaded_related_struct(
        self, typed_session_manager: SessionManager, ephemeral_cursor_codec: CursorCodec
    ) -> None:
        repo: SQLAlchemyRepository[_Ticket, int] = SQLAlchemyRepository(
            session_manager=typed_session_manager,
            model=_Ticket,
            cursor_codec=ephemeral_cursor_codec,
        )
        ticket_sa = get_compiled(_Ticket)
        customer_sa = get_compiled(_Customer)
        assert ticket_sa is not None
        assert customer_sa is not None
        ticket = ticket_sa(id=1, customer_id=7)
        ticket.customer = customer_sa(id=7, full_name="Ann")

        output = repo._to_output(ticket)

        assert output.customer == make(_CustomerOut, id=7, full_name="Ann")

    async def test_dict_annotated_relation_has_the_same_keys_on_read_and_write(
        self, typed_session_manager: SessionManager, ephemeral_cursor_codec: CursorCodec
    ) -> None:
        tickets: SQLAlchemyRepository[_Ticket, int] = SQLAlchemyRepository(
            session_manager=typed_session_manager,
            model=_Ticket,
            cursor_codec=ephemeral_cursor_codec,
        )
        customers: SQLAlchemyRepository[_Customer, int] = SQLAlchemyRepository(
            session_manager=typed_session_manager,
            model=_Customer,
            cursor_codec=ephemeral_cursor_codec,
        )
        tags: SQLAlchemyRepository[_Tag, int] = SQLAlchemyRepository(
            session_manager=typed_session_manager,
            model=_Tag,
            cursor_codec=ephemeral_cursor_codec,
        )
        customer = await customers.create(make(_CreateCustomer, full_name="Ann"))
        ticket = await tickets.create(make(_CreateTicket, customer_id=customer.id))
        tag = await tags.create(make(_CreateTag, ticket_id=ticket.id, label_text="urgent"))
        ticket_sa = get_compiled(_Ticket)
        tag_sa = get_compiled(_Tag)
        assert ticket_sa is not None
        assert tag_sa is not None
        in_memory = ticket_sa(id=ticket.id, customer_id=customer.id)
        in_memory.tags = [tag_sa(id=tag.id, ticket_id=ticket.id, label_text="urgent")]

        read = await tickets.get_by_id(ticket.id, profile="with_tags")
        written = tickets._to_output(in_memory, profile="with_tags")

        assert read is not None
        assert read.tags == written.tags
        assert read.tags == [{"id": tag.id, "ticketId": ticket.id, "labelText": "urgent"}]


class TestFilterValues:
    @pytest.mark.parametrize(
        ("op", "value"),
        [
            (FilterOp.EQ, _Shade.DARK),
            (FilterOp.IN, [_Shade.DARK]),
            (FilterOp.IN, (_Shade.DARK,)),
            (FilterOp.IN, {_Shade.DARK}),
        ],
    )
    async def test_a_plain_enum_filter_value_matches_what_the_write_stored(
        self,
        typed_session_manager: SessionManager,
        op: FilterOp,
        value: Any,
        ephemeral_cursor_codec: CursorCodec,
    ) -> None:
        repo: SQLAlchemyRepository[_Swatch, int] = SQLAlchemyRepository(
            session_manager=typed_session_manager,
            model=_Swatch,
            cursor_codec=ephemeral_cursor_codec,
        )
        await repo.create(make(_CreateSwatch, shade=_Shade.LIGHT))
        dark = await repo.create(make(_CreateSwatch, shade=_Shade.DARK))

        page = await repo.list_with_query(
            make(
                QuerySpec,
                filters=make(
                    FilterGroup, filters=(make(FilterSpec, field="shade", op=op, value=value),)
                ),
            )
        )

        assert [item.id for item in page.items] == [dark.id]

    @pytest.mark.parametrize(("field", "value"), [("shade", _Shade.DARK), ("noted_at", _STAMP)])
    def test_a_json_column_filter_binds_the_value_the_write_hands_sqlalchemy(
        self,
        typed_session_manager: SessionManager,
        query_compiler_for: QueryCompilerFor,
        field: str,
        value: Any,
        ephemeral_cursor_codec: CursorCodec,
    ) -> None:
        repo: SQLAlchemyRepository[_Mark, int] = SQLAlchemyRepository(
            session_manager=typed_session_manager,
            model=_Mark,
            cursor_codec=ephemeral_cursor_codec,
        )
        written = getattr(
            repo.create_object(make(_CreateMark, shade=_Shade.DARK, noted_at=_STAMP)), field
        )

        clause = query_compiler_for(_Mark).compile_filter(
            make(FilterGroup, filters=(make(FilterSpec, field=field, op=FilterOp.EQ, value=value),))
        )

        assert list(clause.compile().params.values()) == [written]

    @pytest.mark.parametrize(
        ("op", "value"),
        [
            (FilterOp.LTE, func.now()),
            (FilterOp.IN, bindparam("stamps", expanding=True)),
            (FilterOp.IN, select(func.now())),
        ],
    )
    def test_a_sqlalchemy_expression_filter_value_is_bound_as_it_is(
        self,
        typed_session_manager: SessionManager,
        query_compiler_for: QueryCompilerFor,
        op: FilterOp,
        value: Any,
    ) -> None:
        column = get_compiled(_Doc).stamped_at
        expected = column <= value if op is FilterOp.LTE else column.in_(value)

        expression = replace(make(FilterSpec, field="stamped_at", op=op, value=""), value=value)
        clause = query_compiler_for(_Doc).compile_filter(make(FilterGroup, filters=(expression,)))

        assert str(clause) == str(and_(expected))
