"""``make`` and ``SampleFactory`` build valid, deterministic loom instances."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Annotated, Any, ClassVar
from urllib.parse import urlparse

import msgspec
import pytest
from polyfactory.fields import PostGenerated, Require, Use

from loom.ai.declarative import PolicySpec
from loom.core.model import (
    BaseModel,
    BigInteger,
    BusinessKey,
    Cardinality,
    ColumnField,
    CreatedAtField,
    KeyHash,
    LoomFrozenStruct,
    ProjectionField,
    RelationField,
)
from loom.core.model.enums import ServerOnUpdate
from loom.core.model.redaction import MASK, Dsn, RedactedMap, Secret
from loom.core.stores.database import PoolConfig
from loom.core.stores.repository.query import MAX_PAGE_LIMIT, MIN_PAGE_LIMIT, PageParams
from loom.core.stores.sql.config import SqlConnectionConfig
from loom.testing import SampleFactory, make

BUILDS = 200


@dataclass(frozen=True)
class Address:
    city: str
    zip_code: int


class Customer(LoomFrozenStruct, frozen=True, kw_only=True):
    name: str
    age: Annotated[int, msgspec.Meta(ge=18, le=65)]
    address: Address


@dataclass(frozen=True)
class Window:
    first: int
    last: int

    def __post_init__(self) -> None:
        if self.first > self.last:
            raise ValueError("first must not exceed last")


@dataclass(frozen=True)
class Report:
    title: str
    window: Window


class WindowFactory(SampleFactory[Window]):
    __set_as_default_factory_for_type__ = True

    first = Use(lambda: 1)
    last = Use(lambda: 9)


class TestMake:
    def test_builds_a_dataclass(self):
        assert isinstance(make(Address), Address)

    def test_builds_a_msgspec_struct_with_a_nested_dataclass(self):
        customer = make(Customer)

        assert isinstance(customer, Customer)
        assert isinstance(customer.address, Address)

    def test_given_fields_win_over_generated_ones(self):
        customer = make(Customer, name="Ada", address=Address(city="Lyon", zip_code=69000))

        assert (customer.name, customer.address.city) == ("Ada", "Lyon")

    def test_same_call_builds_the_same_values(self) -> None:
        first, second = make(Customer), make(Customer)

        assert first == second

    def test_registered_factory_builds_a_nested_type(self):
        report = make(Report)

        assert (report.window.first, report.window.last) == (1, 9)

    def test_annotated_range_is_respected(self):
        ages = [
            SampleFactory.create_factory(Customer, __random_seed__=seed).build().age
            for seed in range(BUILDS)
        ]

        assert all(18 <= age <= 65 for age in ages)

    def test_page_params_are_never_invalid(self):
        pages = [
            SampleFactory.create_factory(PageParams, __random_seed__=seed).build()
            for seed in range(BUILDS)
        ]

        assert all(
            MIN_PAGE_LIMIT <= page.limit <= MAX_PAGE_LIMIT and page.page >= 1 for page in pages
        )

    def test_page_params_built_by_make_is_valid(self):
        assert make(PageParams).limit <= MAX_PAGE_LIMIT

    def test_invalid_given_value_still_fails_the_type_rule(self):
        with pytest.raises(ValueError, match="limit must be in"):
            make(PageParams, limit=MAX_PAGE_LIMIT + 1)


@dataclass(frozen=True)
class _Counted:
    total: Annotated[int, BigInteger]


@dataclass(frozen=True)
class _Registered:
    value: int


class _RegisteredFactory(SampleFactory[_Registered]):
    __set_as_default_factory_for_type__ = True


class TestMakeRegressions:
    def test_a_field_with_column_metadata_builds(self) -> None:
        built = make(_Counted, total=7)

        assert built == _Counted(total=7)

    def test_a_registered_factory_builds_the_same_values_on_every_call(self) -> None:
        first = make(_Registered)

        assert [make(_Registered) for _ in range(3)] == [first, first, first]


class _Laddered(msgspec.Struct, frozen=True):
    name: str
    ladder: tuple[str, ...] = ()


class _LadderedFactory(SampleFactory[_Laddered]):
    __set_as_default_factory_for_type__ = True
    __use_defaults__ = True

    ladder = Use(lambda: ("plain",))


class _ChildLadderedFactory(_LadderedFactory):
    pass


class TestDeclaredFieldsWinOverDefaults:
    def test_a_declared_field_wins_over_the_model_default(self) -> None:
        assert make(_Laddered).ladder == ("plain",)

    def test_a_field_declared_on_a_parent_factory_still_wins(self) -> None:
        assert _ChildLadderedFactory.build().ladder == ("plain",)

    def test_a_given_value_wins_over_the_declared_field(self) -> None:
        assert make(_Laddered, ladder=("given",)).ladder == ("given",)


class _Holder(msgspec.Struct):
    token: Secret[str]
    maybe: Secret[str] | None
    count: Secret[int]


class _Nesting(msgspec.Struct):
    holder: _Holder


class TestSecretFields:
    @pytest.mark.parametrize(
        ("model", "secrets"),
        [
            pytest.param(
                _Holder, lambda built: [built.token, built.maybe, built.count], id="plain"
            ),
            pytest.param(_Nesting, lambda built: [built.holder.token], id="nested"),
        ],
    )
    def test_a_secret_field_is_built_and_stays_masked(
        self, model: type, secrets: Callable[[Any], list[Secret[Any]]]
    ) -> None:
        for secret in secrets(make(model)):
            assert (isinstance(secret, Secret), repr(secret)) == (True, MASK)


class _WithDsn(msgspec.Struct):
    dsn: Dsn


class _WithHeaders(msgspec.Struct):
    headers: RedactedMap


class TestLoomValueTypeFields:
    def test_a_dsn_field_is_a_parseable_https_address_with_a_host(self) -> None:
        address = urlparse(make(_WithDsn).dsn.reveal())

        assert (address.scheme, bool(address.hostname)) == ("https", True)

    def test_a_redacted_map_field_holds_text_entries(self) -> None:
        headers = make(_WithHeaders).headers.reveal()

        assert (bool(headers), all(isinstance(v, str) for v in headers.values())) == (True, True)


@dataclass(frozen=True)
class _Retry:
    retries: int = 3
    tags: list[str] = field(default_factory=list)


class _Shipment(msgspec.Struct, frozen=True):
    carrier: str = "post"
    stops: list[str] = msgspec.field(default_factory=list)
    note: str | msgspec.UnsetType = msgspec.UNSET


class _Order(BaseModel):
    __tablename__ = "make_defaults_orders"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    region: str = ColumnField()
    quantity: int = ColumnField(default=0)
    plain: int = 4
    maybe: str | None = None
    note: str = msgspec.UNSET
    created_at: datetime = CreatedAtField()
    touched_at: datetime = ColumnField(server_onupdate=ServerOnUpdate.NOW)
    lines: list[dict[str, Any]] = RelationField(
        foreign_key="order_id", cardinality=Cardinality.ONE_TO_MANY
    )
    line_count: int = ProjectionField(loader=None)


class _Tally(BaseModel):
    __tablename__ = "make_defaults_tallies"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    first: str | int = 1
    second: str | int = 2
    third: str | int = 3
    region: str | msgspec.UnsetType = ColumnField()


class _Tagged(BaseModel):
    __tablename__ = "make_defaults_tagged"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    region: Annotated[int | msgspec.UnsetType, "tag"] = ColumnField()


class _Vault(BaseModel):
    __tablename__ = "make_defaults_vaults"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    pin: Annotated[Secret[int] | msgspec.UnsetType, "tag"] = ColumnField()


class _Gauge(BaseModel):
    __tablename__ = "make_defaults_gauges"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    value: int = ColumnField()


class _GaugeFactory(SampleFactory[_Gauge]):
    __set_as_default_factory_for_type__ = True

    @classmethod
    def get_model_fields(cls) -> list[Any]:
        fields = super().get_model_fields()
        for meta in fields:
            if meta.name == "value":
                meta.constraints = {"ge": 7, "le": 7}
        return fields


class _Optional(BaseModel):
    __tablename__ = "make_defaults_optional"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    region: str | None | msgspec.UnsetType = ColumnField()


class _Marker(BaseModel):
    __tablename__ = "make_defaults_markers"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    marker: msgspec.UnsetType = ColumnField()


class _Size(msgspec.Struct):
    size: int


class _Ticket(BaseModel):
    __tablename__ = "make_defaults_tickets"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    value: _Size | msgspec.UnsetType = ColumnField()


class _TicketFactory(SampleFactory[_Ticket]):
    __set_as_default_factory_for_type__ = True

    value = Require()


@dataclass(frozen=True)
class _Part:
    size: int = 1


@dataclass(frozen=True)
class _Budget:
    seen: int
    part: _Part = field(default_factory=_Part)


class _BudgetFactory(SampleFactory[_Budget]):
    __set_as_default_factory_for_type__ = True

    seen = PostGenerated(lambda _name, values: len(values))


class _Ledger(BaseModel):
    __tablename__ = "make_defaults_ledgers"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    size: int = ColumnField(default=3)


class _Summary(_Ledger):
    size: ClassVar[int]


EU_7_SHA256 = "ae2ba321021dd6733d674e59a82e2638dfc26dd4eee8c10eb5941ff2e35ae9a0"


class _Keyed(BaseModel):
    __tablename__ = "make_defaults_keyed"
    __business_key__ = BusinessKey("region", "number")
    id: str = ColumnField(primary_key=True, derived=KeyHash.sha256())
    region: str = ColumnField()
    number: str = ColumnField()


class TestDeclaredDefaults:
    @pytest.mark.parametrize(
        ("built", "attribute", "default"),
        [
            pytest.param(lambda: make(_Retry), "retries", 3, id="dataclass-default"),
            pytest.param(lambda: make(_Retry), "tags", [], id="dataclass-default-factory"),
            pytest.param(lambda: make(_Shipment), "carrier", "post", id="struct-default"),
            pytest.param(lambda: make(_Shipment), "stops", [], id="struct-default-factory"),
            pytest.param(lambda: make(_Shipment), "note", msgspec.UNSET, id="struct-unset"),
            pytest.param(lambda: make(_Order), "quantity", 0, id="column-default"),
            pytest.param(lambda: make(_Summary), "size", 3, id="classvar-over-column-default"),
            pytest.param(
                lambda: make(PolicySpec, retries=0), "max_usd", None, id="policy-spend-cap"
            ),
            pytest.param(lambda: make(PoolConfig), "size", None, id="pool-size"),
        ],
    )
    def test_a_field_with_a_default_keeps_it(
        self, built: Callable[[], Any], attribute: str, default: object
    ) -> None:
        assert getattr(built(), attribute) == default

    def test_a_given_value_wins_over_the_default(self) -> None:
        assert make(_Retry, retries=0).retries == 0

    def test_a_mapping_for_a_defaulted_field_builds_it(self) -> None:
        connection = make(SqlConnectionConfig, sql_endpoint={"path": "/reports"})

        assert connection.sql_endpoint.path == "/reports"

    def test_a_post_generated_field_does_not_see_a_kept_default(self) -> None:
        assert make(_Budget).seen == 0


class TestBaseModelColumns:
    @pytest.mark.parametrize(
        ("model", "value_types"),
        [
            pytest.param(_Order, str, id="plain-type"),
            pytest.param(_Tally, str, id="unset-in-type"),
            pytest.param(_Tagged, int, id="unset-in-annotated-type"),
            pytest.param(_Optional, (str, type(None)), id="unset-in-optional-type"),
        ],
    )
    def test_an_unset_column_nothing_fills_is_generated(
        self, model: type[Any], value_types: type | tuple[type, ...]
    ) -> None:
        assert isinstance(make(model).region, value_types)

    def test_an_unset_secret_column_reveals_a_generated_value(self) -> None:
        assert isinstance(make(_Vault).pin.reveal(), int)

    def test_a_column_typed_only_unset_stays_unset(self) -> None:
        assert make(_Marker).marker is msgspec.UNSET

    def test_a_required_column_takes_the_given_mapping(self) -> None:
        assert make(_Ticket, value={"size": 5}).value == {"size": 5}

    def test_the_model_fields_keep_the_unset_default(self) -> None:
        fields = SampleFactory.create_factory(_Order).get_model_fields()

        assert {meta.name: meta.default for meta in fields}["region"] is msgspec.UNSET

    def test_constraints_a_registered_reader_sets_survive_generation(self) -> None:
        assert make(_Gauge).value == 7

    @pytest.mark.parametrize(
        ("attribute", "left"),
        [
            pytest.param("id", None, id="autoincrement"),
            pytest.param("created_at", msgspec.UNSET, id="server-default"),
            pytest.param("touched_at", msgspec.UNSET, id="server-onupdate"),
            pytest.param("line_count", msgspec.UNSET, id="projection"),
        ],
    )
    def test_a_field_loom_or_the_store_fills_is_left_to_it(
        self, attribute: str, left: object
    ) -> None:
        assert getattr(make(_Order), attribute) == left

    def test_a_derived_key_is_derived_from_the_business_key(self) -> None:
        assert make(_Keyed, region="eu", number="7").id == EU_7_SHA256
