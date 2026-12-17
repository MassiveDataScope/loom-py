"""Business keys: the canonical form, the derived id and the declarations that startup checks."""

from __future__ import annotations

import re
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum, IntEnum, StrEnum
from typing import Annotated, Any
from uuid import UUID

import msgspec
import pytest

from loom.core.config import ConfigError
from loom.core.errors import BoundaryValidationError, InvalidType, InvalidUse, InvalidValue
from loom.core.model import (
    BaseModel,
    BusinessKey,
    ColumnField,
    CreatedAtField,
    DerivedField,
    DerivedKey,
    Field,
    KeyHash,
    KeyMismatch,
    LoomStructMeta,
    ModelConstraints,
    ModelKeys,
    UpdatedAtField,
)
from loom.core.model.enums import ServerDefault, ServerOnUpdate
from loom.core.model.keys import canonical_form, is_canonical_type
from loom.testing import make
from tests.helpers.keys import derived_id

from .conftest import ModelFactory

NAMESPACE = UUID("6ba7b811-9dad-11d1-80b4-00c04fd430c8")
UUID5 = KeyHash.uuid5(NAMESPACE)
SHA256 = KeyHash.sha256()
_LISTING_ID = "7df2ac38-4698-5d74-832d-8bc4805bd1eb"
_LISTING_CODE = "16115b82fc2a2f6ee6f6430b366a56dd49fc435605a7070f919b4e646e8b703a"


class AcmeTier(StrEnum):
    GOLD = "gold"


class AcmeRank(IntEnum):
    FIRST = 1


class AcmeBlank(Enum):
    EMPTY = ""


class AcmeWrappedBlank(Enum):
    INNER = AcmeBlank.EMPTY


class AcmeListing(BaseModel):
    __tablename__ = "acme_listings"
    __business_key__ = BusinessKey("portal", "external_id")

    id: str = ColumnField(primary_key=True, derived=UUID5)
    portal: str = ColumnField()
    external_id: str = ColumnField()
    title: str | None = None


class AcmeCoded(AcmeListing):
    __tablename__ = "acme_coded"

    code: str = ColumnField(derived=SHA256)


class _ListingCommand(msgspec.Struct):
    portal: str
    external_id: str


class AcmeSlot(BaseModel):
    __tablename__ = "acme_slots"
    __business_key__ = BusinessKey("portal", "slot")

    id: int = ColumnField(primary_key=True, autoincrement=True)
    portal: str = ColumnField()
    slot: int = ColumnField()


class _KeyNotReadyYet:
    def __get__(self, instance: object, owner: type) -> BusinessKey:
        raise LookupError("the registry is not ready")


_ISO_PLUS_TWO = timezone(timedelta(hours=2))


class TestCanonicalForm:
    @pytest.mark.parametrize(
        ("value", "canonical"),
        [
            ("plain", "plain"),
            ("Café", "Café"),
            ("Mixed Case ", "Mixed Case "),
            (7, "7"),
            (-3, "-3"),
            (True, "true"),
            (False, "false"),
            (AcmeTier.GOLD, "gold"),
            (AcmeRank.FIRST, "1"),
            (Decimal("1.10"), "1.1"),
            (Decimal("1E+2"), "100"),
            (Decimal("-0.0"), "0"),
            (datetime(2026, 1, 2, 3, 4, 5, 6, tzinfo=_ISO_PLUS_TWO), "2026-01-02T01:04:05.000006Z"),
            (datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC), "2026-01-02T03:04:05.000000Z"),
            (date(2026, 1, 2), "2026-01-02"),
            (UUID("A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11"), "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
        ],
        ids=lambda value: type(value).__name__ + ":" + str(value),
    )
    def test_each_value_has_one_canonical_string(self, value: object, canonical: str) -> None:
        assert canonical_form(value) == canonical

    @pytest.mark.parametrize(
        ("value", "error"),
        [
            (datetime(2026, 1, 2), ValueError),
            (Decimal("NaN"), ValueError),
            (1.5, TypeError),
            (b"raw", TypeError),
            (None, TypeError),
        ],
        ids=["naive-datetime", "non-finite-decimal", "float", "bytes", "none"],
    )
    def test_a_value_without_a_canonical_form_is_refused(
        self, value: object, error: type[Exception]
    ) -> None:
        with pytest.raises(error):
            canonical_form(value)

    @pytest.mark.parametrize(
        ("python_type", "expected"),
        [
            (str, True),
            (int, True),
            (bool, True),
            (datetime, True),
            (AcmeTier, True),
            (float, False),
        ],
    )
    def test_the_field_types_with_a_canonical_form(self, python_type: type, expected: bool) -> None:
        assert is_canonical_type(python_type) is expected

    def test_an_enum_whose_values_have_no_canonical_form_is_not_a_key_type(self) -> None:
        coords = Enum("Coords", {"ORIGIN": (0, 0)})

        assert is_canonical_type(coords) is False


class TestGoldenVectors:
    """Fixed input to fixed output: a change here is a change of every stored id."""

    @pytest.mark.parametrize(
        ("values", "uuid5", "sha256"),
        [
            (
                {"portal": "idealista", "external_id": "123"},
                "f90f18f3-4e23-5dcc-b138-8fa5956aecbe",
                "10caa70de3729efba45ec72438146c4490e66b826ce5900312dd4e74bf870e21",
            ),
            (
                {"portal": "café", "external_id": "é"},
                "a1c45d5f-b1f4-543e-a676-101351d42de7",
                "1e81a1cf260bc4d501fbd7bd14dd0d1d298d39e9031cec85df1d13a1b1c4dba1",
            ),
            (
                {
                    "a": 1,
                    "b": True,
                    "amount": Decimal("1.10"),
                    "d": datetime(2026, 1, 2, 3, 4, 5, 6, tzinfo=_ISO_PLUS_TWO),
                    "e": date(2026, 1, 2),
                    "f": UUID("A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11"),
                },
                "ec0163ac-f96b-5319-901a-61e457c1f777",
                "5b75fd5ba87173c40bd6dfcb0c525293d49b7b8ea338c874e10c5b7d50d73e6b",
            ),
        ],
        ids=["ascii", "unicode", "every-type"],
    )
    def test_the_formulas_give_the_pinned_ids(
        self, values: dict[str, Any], uuid5: str, sha256: str
    ) -> None:
        assert derived_id(UUID5, **values) == uuid5
        assert derived_id(SHA256, **values) == sha256


class TestKeyFor:
    @pytest.mark.parametrize(
        ("row", "reason"),
        [
            ({"portal": "p"}, "is missing"),
            *(
                ({"portal": "p", "external_id": empty}, "has no value")
                for empty in (None, "", AcmeBlank.EMPTY, AcmeWrappedBlank.INNER)
            ),
        ],
        ids=["missing", "none", "empty-text", "empty-enum", "enum-wrapping-an-empty-enum"],
    )
    def test_an_incomplete_key_names_the_model_and_field(
        self, row: dict[str, object], reason: str
    ) -> None:
        with pytest.raises(BoundaryValidationError, match=f"AcmeListing: .*'external_id' {reason}"):
            AcmeListing.key_for(row)

    @pytest.mark.parametrize(
        ("values", "message"),
        [
            ({"label": "", "at": datetime(2026, 1, 1)}, "'label' has no value"),
            ({"at": datetime(2026, 1, 1), "label": ""}, "'at'.*naive datetime"),
        ],
        ids=["empty-text-first", "naive-datetime-first"],
    )
    def test_the_first_field_in_key_order_without_a_usable_value_is_named(
        self, values: dict[str, object], message: str
    ) -> None:
        with pytest.raises(BoundaryValidationError, match=message):
            derived_id(UUID5, **values)

    def test_the_namespace_is_part_of_the_formula(self) -> None:
        other = KeyHash.uuid5(UUID(int=1))

        assert derived_id(other, v="x") != derived_id(UUID5, v="x")

    def test_a_model_that_derives_no_key_refuses_the_call(self) -> None:
        with pytest.raises(InvalidType, match="derives no key"):
            AcmeSlot.key_for({"portal": "p", "slot": 1})

    @pytest.mark.parametrize(
        "row",
        [
            {"external_id": "123", "portal": "idealista", "title": "x", "extra": 1},
            make(AcmeListing, id="whatever", portal="idealista", external_id="123", title="y"),
            make(_ListingCommand, portal="idealista", external_id="123"),
        ],
        ids=["mapping-with-extra-columns", "model-instance", "command"],
    )
    def test_any_row_shape_reads_only_the_business_key_in_its_declared_order(
        self, row: object
    ) -> None:
        assert AcmeListing.key_for(row) == "f90f18f3-4e23-5dcc-b138-8fa5956aecbe"

    def test_the_getters_are_built_once_per_model(self) -> None:
        assert ModelKeys.derived_key(AcmeListing) is ModelKeys.derived_key(AcmeListing)

    def test_a_model_cannot_declare_key_for_as_a_field(self, model_factory: ModelFactory) -> None:
        with pytest.raises(TypeError, match="AcmeDraft.key_for cannot be a field"):
            model_factory(
                __annotations__={"id": int, "key_for": str},
                id=ColumnField(primary_key=True),
            )


class TestBusinessKey:
    def test_it_needs_a_field(self) -> None:
        with pytest.raises(ValueError, match="at least one field"):
            BusinessKey()

    def test_it_refuses_a_repeated_field(self) -> None:
        with pytest.raises(ValueError, match="repeats a field"):
            BusinessKey("portal", "portal")


class TestBusinessKeyDeclaration:
    def test_a_model_without_one_has_none(self, model_factory: ModelFactory) -> None:
        assert ModelKeys.business_key(model_factory(id=ColumnField(primary_key=True))) is None

    def test_first_lookup_reads_the_business_key_added_by_a_class_decorator(self) -> None:
        def add_business_key(model: type[BaseModel]) -> type[BaseModel]:
            model.__business_key__ = BusinessKey("reference")
            return model

        @add_business_key
        class Order(BaseModel):
            __tablename__ = "orders"
            reference: str = ColumnField()

        assert ModelKeys.business_key(Order) == BusinessKey("reference")

    @pytest.mark.parametrize(
        ("key_tail", "key_hash"),
        [((), None), (("stamp",), SHA256)],
        ids=["sole-field", "before-store-fill"],
    )
    @pytest.mark.parametrize(
        ("name", "reason"),
        [
            ("missing", "names unknown column 'missing'"),
            ("portal", "field 'portal' is nullable; a business key never is"),
            ("ratio", "field 'ratio' is float, which has no canonical form"),
        ],
        ids=["unknown", "nullable", "noncanonical"],
    )
    def test_refuses_the_first_invalid_business_key_field_at_declaration(
        self,
        model_factory: ModelFactory,
        name: str,
        reason: str,
        key_tail: tuple[str, ...],
        key_hash: KeyHash | None,
    ) -> None:
        with pytest.raises(InvalidValue) as failure:
            model_factory(
                __annotations__={
                    "id": str,
                    "portal": str | None,
                    "ratio": float,
                    "stamp": datetime,
                },
                id=ColumnField(primary_key=True, derived=key_hash),
                stamp=CreatedAtField(),
                __business_key__=BusinessKey(name, *key_tail),
            )

        assert str(failure.value) == f"AcmeDraft: __business_key__ {reason}"

    def test_refuses_a_business_key_of_the_wrong_type(self, model_factory: ModelFactory) -> None:
        with pytest.raises(InvalidType) as failure:
            model_factory(__business_key__=("portal",))

        assert (
            str(failure.value)
            == "AcmeDraft: __business_key__ must be a BusinessKey, got ('portal',)"
        )

    def test_it_is_a_unique_constraint(self) -> None:
        assert make(ModelConstraints, model=AcmeSlot).unique() == (("portal", "slot"),)

    def test_a_unique_declared_by_hand_is_not_repeated(self, model_factory: ModelFactory) -> None:
        model = model_factory(
            __annotations__={"id": int, "portal": str, "slot": int},
            id=ColumnField(primary_key=True),
            portal=ColumnField(),
            slot=ColumnField(),
            __business_key__=BusinessKey("portal", "slot"),
            __unique__=[("slot", "portal")],
        )

        assert make(ModelConstraints, model=model).unique() == (("slot", "portal"),)


class TestDerivedDeclaration:
    def test_a_model_deriving_its_id_exposes_the_formula(self) -> None:
        derived = ModelKeys.derived_key(AcmeListing)

        assert derived is not None
        assert (derived.field, derived.business_key.fields) == ("id", ("portal", "external_id"))

    def test_a_model_without_a_derived_field_derives_none(self) -> None:
        assert ModelKeys.derived_key(AcmeSlot) is None

    @pytest.mark.parametrize(
        ("annotations", "key", "columns", "error", "reason"),
        [
            ({}, (), {}, InvalidValue, "'id' needs a __business_key__ to derive from"),
            (
                {"code": str},
                ("portal",),
                {"id": ColumnField(primary_key=True), "code": ColumnField(derived=SHA256)},
                InvalidValue,
                "'code' must be the model's single primary-key field",
            ),
            (
                {"tenant": str},
                ("portal",),
                {"tenant": ColumnField(primary_key=True)},
                InvalidValue,
                "'id' must be the model's single primary-key field",
            ),
            ({"id": int}, ("portal",), {}, InvalidType, "'id' must be annotated str"),
            ({}, ("id",), {}, InvalidValue, "'id' cannot be part of its own business key"),
            (
                {"code": str, "other": str},
                ("portal",),
                {
                    "id": ColumnField(primary_key=True),
                    "code": ColumnField(derived=SHA256),
                    "other": ColumnField(derived=SHA256),
                },
                InvalidValue,
                "is declared on code, other; only one field derives",
            ),
            (
                {"code": int},
                ("portal",),
                {
                    "id": ColumnField(primary_key=True, derived=UUID5),
                    "code": ColumnField(derived=SHA256),
                },
                InvalidType,
                "'code' must be annotated str",
            ),
            (
                {"code": str},
                ("portal", "code"),
                {
                    "id": ColumnField(primary_key=True, derived=UUID5),
                    "code": ColumnField(derived=SHA256),
                },
                InvalidValue,
                "'code' cannot be part of its own business key",
            ),
        ],
        ids=[
            "no-business-key",
            "not-primary",
            "composite-primary",
            "non-text",
            "self-key",
            "two-derived-beside-a-plain-id",
            "not-text-companion",
            "companion-inside-its-own-key",
        ],
    )
    def test_refuses_an_invalid_derived_field(
        self,
        model_factory: ModelFactory,
        annotations: dict[str, type],
        key: tuple[str, ...],
        columns: dict[str, object],
        error: type[Exception],
        reason: str,
    ) -> None:
        model = model_factory(
            __annotations__={"id": str, "portal": str, **annotations},
            __business_key__=BusinessKey(*key) if key else None,
            **{
                "id": ColumnField(primary_key=True, derived=SHA256),
                "portal": ColumnField(),
                **columns,
            },
        )

        with pytest.raises(error) as failure:
            ModelKeys.derived_key(model)

        assert str(failure.value) == f"AcmeDraft: derived key {reason}"

    @pytest.mark.parametrize("on_update", [ServerOnUpdate.NOW, " NOW "], ids=["enum", "string"])
    def test_a_derived_companion_cannot_declare_an_automatic_update(
        self, model_factory: ModelFactory, on_update: ServerOnUpdate | str
    ) -> None:
        with pytest.raises(
            InvalidType, match=r"AcmeDraft\.code: .* cannot declare server_onupdate"
        ):
            model_factory(
                __annotations__={"id": str, "code": str, "portal": str},
                id=ColumnField(primary_key=True, derived=UUID5),
                code=ColumnField(derived=SHA256, server_onupdate=on_update),
                __business_key__=BusinessKey("portal"),
            )

    @pytest.mark.parametrize(
        ("annotations", "columns", "field"),
        [
            (
                {"id": Annotated[str, Field(primary_key=True, derived=UUID5)], "portal": str},
                {},
                "id",
            ),
            (
                {"id": str, "code": Annotated[str, Field(derived=SHA256)], "portal": str},
                {"id": ColumnField(primary_key=True, derived=UUID5)},
                "code",
            ),
            (
                {"id": Annotated[str, Field(derived=SHA256)], "portal": str},
                {"id": ColumnField(primary_key=True)},
                "id",
            ),
            (
                {"id": str, "code": Annotated[str, Field(derived=SHA256)], "portal": str},
                {
                    "id": ColumnField(primary_key=True, derived=UUID5),
                    "code": ColumnField(),
                },
                "code",
            ),
            (
                {"id": Annotated[str, Field(derived=SHA256), Field()], "portal": str},
                {"id": ColumnField(primary_key=True, derived=SHA256)},
                "id",
            ),
        ],
        ids=[
            "primary-key",
            "beside-the-id",
            "primary-key-also-in-column-field",
            "beside-the-id-also-in-column-field",
            "in-a-field-before-the-last",
        ],
    )
    def test_a_field_derived_through_annotated_is_refused(
        self,
        model_factory: ModelFactory,
        annotations: dict[str, Any],
        columns: dict[str, Any],
        field: str,
    ) -> None:
        model = model_factory(
            __annotations__=annotations,
            portal=ColumnField(),
            __business_key__=BusinessKey("portal"),
            **columns,
        )
        message = f"AcmeDraft.{field}: declare a derived field with ColumnField(derived=...)"

        with pytest.raises(InvalidValue, match=re.escape(message)):
            ModelKeys.derived_key(model)

    def test_a_child_is_declared_while_its_parents_business_key_cannot_be_read_yet(
        self, model_factory: ModelFactory
    ) -> None:
        parent = model_factory(
            __annotations__={"id": int},
            id=ColumnField(primary_key=True),
            __business_key__=_KeyNotReadyYet(),
        )

        child = LoomStructMeta("AcmeDraftChild", (parent,), {"__tablename__": "acme_children"})

        assert issubclass(child, parent)


class _FixedIdKey(DerivedKey):
    def id_for(self, row: object) -> str:
        return "fixed"


_FIXED_ID_KEY = make(
    _FixedIdKey,
    model="AcmeListing",
    field="id",
    business_key=AcmeListing.__business_key__,
    key_hash=UUID5,
    companions=(),
)


@dataclass(frozen=True, slots=True)
class _CountedIdKey(DerivedKey):
    calls: list[object] = dataclass_field(default_factory=list)

    def id_for(self, row: object) -> str:
        self.calls.append(row)
        return DerivedKey.id_for(self, row)


class _CodedRow(msgspec.Struct):
    portal: str
    external_id: str
    id: str | msgspec.UnsetType = msgspec.UNSET
    code: str | msgspec.UnsetType = msgspec.UNSET


class TestDerivedKey:
    def test_the_id_is_the_formula_over_the_business_key_in_its_order(self) -> None:
        derived = ModelKeys.derived_key(AcmeListing)
        assert derived is not None

        assert derived.id_for({"external_id": "123", "portal": "idealista", "title": "x"}) == (
            "f90f18f3-4e23-5dcc-b138-8fa5956aecbe"
        )

    def test_a_supplied_id_that_matches_is_kept(self) -> None:
        derived = ModelKeys.derived_key(AcmeListing)
        assert derived is not None
        row = {"portal": "idealista", "external_id": "123"}

        completed = derived.complete({**row, "id": "f90f18f3-4e23-5dcc-b138-8fa5956aecbe"})

        assert completed["id"] == "f90f18f3-4e23-5dcc-b138-8fa5956aecbe"

    def test_a_supplied_id_that_does_not_match_names_the_formula_and_no_id(self) -> None:
        derived = ModelKeys.derived_key(AcmeListing)
        assert derived is not None

        with pytest.raises(BoundaryValidationError) as raised:
            derived.complete({"portal": "idealista", "external_id": "123", "id": "other"})

        assert (raised.value.message, raised.value.violations) == (
            "AcmeListing.id is derived from (portal, external_id) with "
            "uuid5(6ba7b811-9dad-11d1-80b4-00c04fd430c8); "
            "the id given does not match the derived one",
            (("id", "does not match the derived id"),),
        )

    def test_a_supplied_value_for_a_field_derived_beside_the_id_that_does_not_match_is_refused(
        self,
    ) -> None:
        derived = ModelKeys.derived_key(AcmeCoded)
        assert derived is not None

        with pytest.raises(BoundaryValidationError) as raised:
            derived.complete({"portal": "north", "external_id": "7", "code": "other"})

        assert (raised.value.message, raised.value.violations) == (
            "AcmeCoded.code is derived from (portal, external_id) with sha256; "
            "the value given does not match the derived one",
            (("code", "does not match the derived value"),),
        )

    def test_filling_a_derived_field_beside_a_supplied_id_does_not_recompute_the_id(
        self,
    ) -> None:
        key = make(
            _CountedIdKey,
            model="AcmeCoded",
            field="id",
            business_key=AcmeCoded.__business_key__,
            key_hash=UUID5,
            companions=(make(DerivedField, name="code", key_hash=SHA256),),
            calls=[],
        )
        row = make(_CodedRow, portal="north", external_id="7", id="supplied", code=msgspec.UNSET)

        key.fill_unset(row)

        assert (row.id, row.code, key.calls) == ("supplied", _LISTING_CODE, [])

    def test_complete_stores_the_id_an_id_for_override_gives(self) -> None:
        assert _FIXED_ID_KEY.complete({"portal": "north", "external_id": "7"})["id"] == "fixed"

    def test_verify_expects_the_id_an_id_for_override_gives(self) -> None:
        assert _FIXED_ID_KEY.verify([{"id": "fixed", "portal": "north", "external_id": "7"}]) == ()

    def test_updating_a_business_key_field_is_refused(self) -> None:
        derived = ModelKeys.derived_key(AcmeListing)
        assert derived is not None

        with pytest.raises(InvalidUse, match="AcmeListing.portal: cannot change derived key"):
            derived.refuse_change(["title", "portal"])

    def test_updating_other_fields_is_allowed(self) -> None:
        derived = ModelKeys.derived_key(AcmeListing)
        assert derived is not None

        derived.refuse_change(["title"])


class TestVerifyKeys:
    def test_it_reports_the_rows_whose_id_does_not_match_with_the_expected_id(self) -> None:
        good = {
            "id": "f90f18f3-4e23-5dcc-b138-8fa5956aecbe",
            "portal": "idealista",
            "external_id": "123",
        }
        bad = {"id": "stale", "portal": "idealista", "external_id": "123"}

        mismatches = ModelKeys.verify(AcmeListing, [good, bad])

        assert [(m.row, m.expected) for m in mismatches] == [(bad, good["id"])]

    def test_it_reports_each_drifted_derived_field_of_a_row_by_name(self) -> None:
        key = {"portal": "north", "external_id": "7"}
        good = {**key, "id": _LISTING_ID, "code": _LISTING_CODE}
        drifted = {**key, "id": "stale", "code": "stale"}

        mismatches = ModelKeys.verify(AcmeCoded, [good, drifted])

        assert [(m.row, m.field, m.expected) for m in mismatches] == [
            (drifted, "id", _LISTING_ID),
            (drifted, "code", _LISTING_CODE),
        ]

    @pytest.mark.parametrize(
        "empty",
        ["", AcmeBlank.EMPTY, AcmeWrappedBlank.INNER],
        ids=["empty-text", "empty-enum", "enum-wrapping-an-empty-enum"],
    )
    def test_a_row_with_an_empty_business_key_part_is_refused(self, empty: object) -> None:
        row = {"id": _LISTING_ID, "portal": "north", "external_id": empty}

        with pytest.raises(
            BoundaryValidationError, match="AcmeListing: .*'external_id' has no value"
        ):
            ModelKeys.verify(AcmeListing, [row])

    def test_a_mismatch_names_its_field(self) -> None:
        with pytest.raises(TypeError, match="field"):
            KeyMismatch({"id": "stale"}, _LISTING_ID)

    def test_a_model_that_derives_no_key_has_nothing_to_verify(self) -> None:
        with pytest.raises(InvalidType, match="derives no key"):
            ModelKeys.verify(AcmeSlot, [])


class AcmeAudited(BaseModel):
    __tablename__ = "acme_audited"
    __business_key__ = BusinessKey("portal")

    id: str = ColumnField(primary_key=True, derived=SHA256)
    portal: str = ColumnField()
    title: str = ColumnField(default="")

    def __post_init__(self) -> None:
        if self.id is msgspec.UNSET:
            raise ValueError("the id was not derived before the application's check")
        if self.title == "bad":
            raise ValueError("bad title")


class AcmeLater(AcmeListing):
    __tablename__ = "acme_later"

    note: str = ColumnField(default="")


class AcmeObserved(BaseModel):
    __tablename__ = "acme_observed"
    __business_key__ = BusinessKey("sensor", "observed_at")

    id: str = ColumnField(primary_key=True, derived=SHA256)
    sensor: str = ColumnField()
    observed_at: datetime = ColumnField()


class TestModelDerivesItsId:
    @pytest.mark.parametrize(
        ("model", "supplied", "expected"),
        [
            (AcmeListing, {}, "f90f18f3-4e23-5dcc-b138-8fa5956aecbe"),
            (AcmeListing, {"id": "stored"}, "stored"),
            (AcmeLater, {}, "f90f18f3-4e23-5dcc-b138-8fa5956aecbe"),
        ],
        ids=["computed", "supplied-kept", "subclass"],
    )
    def test_construction_derives_the_id_unless_one_is_supplied(
        self, model: type[Any], supplied: dict[str, str], expected: str
    ) -> None:
        assert model(portal="idealista", external_id="123", **supplied).id == expected

    def test_a_model_with_every_business_key_field_computes_each_derived_field(self) -> None:
        coded = AcmeCoded(portal="north", external_id="7")

        assert (coded.id, coded.code) == (_LISTING_ID, _LISTING_CODE)

    @pytest.mark.parametrize(
        ("model", "values"),
        [
            (AcmeListing, {"portal": "north"}),
            (AcmeListing, {"portal": "north", "external_id": ""}),
            (AcmeObserved, {"sensor": "", "observed_at": datetime(2026, 1, 1)}),
        ],
        ids=["field-left-out", "empty-text", "empty-text-beside-a-naive-datetime"],
    )
    def test_a_model_missing_a_business_key_value_leaves_the_id_unset(
        self, model: type[Any], values: dict[str, object]
    ) -> None:
        built = model(**values)

        assert built.id is msgspec.UNSET

    @pytest.mark.parametrize(
        ("id_field", "expected"),
        [({}, "f90f18f3-4e23-5dcc-b138-8fa5956aecbe"), ({"id": "stored"}, "stored")],
        ids=["missing", "stored"],
    )
    def test_decoding_a_row_derives_the_id_only_when_missing(
        self, id_field: dict[str, str], expected: str
    ) -> None:
        row = {"portal": "idealista", "externalId": "123", **id_field}
        assert msgspec.convert(row, AcmeListing).id == expected

    def test_the_model_is_frozen_once_built(self) -> None:
        listing = AcmeListing(portal="idealista", external_id="123")

        with pytest.raises(AttributeError):
            listing.portal = "fotocasa"  # type: ignore[misc]

    def test_the_application_post_init_runs_after_the_id_is_derived(self) -> None:
        assert AcmeAudited(portal="idealista").id != msgspec.UNSET

    def test_the_application_post_init_still_validates(self) -> None:
        with pytest.raises(ValueError, match="bad title"):
            AcmeAudited(portal="idealista", title="bad")

    def test_a_value_without_a_canonical_form_is_refused_at_construction(self) -> None:
        with pytest.raises(BoundaryValidationError, match="'observed_at'.*naive datetime"):
            AcmeObserved(sensor="s", observed_at=datetime(2026, 1, 1))

    def test_a_model_that_derives_nothing_computes_no_id(self) -> None:
        assert make(AcmeSlot, portal="p", slot=1, id=msgspec.UNSET).id is msgspec.UNSET


_NFC_JOSE = "Jos\u00e9"
_NFD_JOSE = "Jose\u0301"


class AcmePlainListing(BaseModel):
    __tablename__ = "acme_plain_listings"

    id: str = ColumnField(primary_key=True)
    portal: str = ColumnField()


class TestModelStoresTheTextItHashes:
    def test_construction_stores_a_decomposed_key_field_in_nfc(self) -> None:
        listing = AcmeListing(portal="idealista", external_id=_NFD_JOSE)

        assert listing.external_id == _NFC_JOSE
        assert listing.id == AcmeListing(portal="idealista", external_id=_NFC_JOSE).id

    def test_decoding_a_decomposed_row_stores_it_in_nfc(self) -> None:
        row = {"portal": "idealista", "externalId": _NFD_JOSE}

        assert msgspec.convert(row, AcmeListing).external_id == _NFC_JOSE

    def test_a_supplied_id_is_verified_against_the_normalized_key(self) -> None:
        derived = ModelKeys.derived_key(AcmeListing)
        assert derived is not None
        supplied = AcmeListing.key_for({"portal": "idealista", "external_id": _NFC_JOSE})

        completed = derived.complete(
            {"id": supplied, "portal": "idealista", "external_id": _NFD_JOSE}
        )

        assert completed["external_id"] == _NFC_JOSE

    def test_a_normalized_value_is_left_as_the_same_object(self) -> None:
        text = "".join(["Jos", "\u00e9"])

        assert AcmeListing(portal="idealista", external_id=text).external_id is text

    def test_a_field_outside_the_business_key_is_left_as_given(self) -> None:
        listing = AcmeListing(portal="idealista", external_id="123", title=_NFD_JOSE)

        assert listing.title == _NFD_JOSE

    def test_a_model_without_a_derived_key_is_left_as_given(self) -> None:
        assert AcmePlainListing(id="1", portal=_NFD_JOSE).portal == _NFD_JOSE


class TestServerSetKeyFields:
    _STORE_FILL_ERROR = (
        "AcmeDraft.{name} is in __business_key__, but the store fills it (server_default, "
        "server_onupdate or autoincrement), so the key is unknown until the row is stored; "
        "let the application set it: ColumnField(default=<function returning the value>), "
        "or a field the command gives, such as observed_at; "
        "a UNIQUE that includes it is __unique__, not __business_key__"
    )

    @pytest.mark.parametrize(
        "key_hash",
        [SHA256, None],
        ids=["derived-id", "supplied-id"],
    )
    @pytest.mark.parametrize(
        ("annotation", "spec"),
        [
            (datetime, CreatedAtField()),
            (datetime | None, CreatedAtField()),
            (datetime, UpdatedAtField()),
            (datetime, ColumnField(server_onupdate=ServerOnUpdate.NOW)),
            (str, ColumnField(server_default=ServerDefault.UUID4)),
        ],
        ids=["created_at", "nullable-created_at", "updated_at", "on-update", "server-default"],
    )
    def test_a_store_filled_field_cannot_feed_the_key(
        self, model_factory: ModelFactory, annotation: Any, spec: Any, key_hash: KeyHash | None
    ) -> None:
        with pytest.raises(ConfigError) as failure:
            model_factory(
                __annotations__={"id": str, "stamp": annotation},
                id=ColumnField(primary_key=True, derived=key_hash),
                stamp=spec,
                __business_key__=BusinessKey("stamp"),
            )

        assert str(failure.value) == self._STORE_FILL_ERROR.format(name="stamp")

    def test_an_autoincrement_primary_key_cannot_feed_the_key(
        self, model_factory: ModelFactory
    ) -> None:
        with pytest.raises(ConfigError) as failure:
            model_factory(
                __annotations__={"id": int},
                id=ColumnField(primary_key=True, autoincrement=True),
                __business_key__=BusinessKey("id"),
            )

        assert str(failure.value) == self._STORE_FILL_ERROR.format(name="id")

    def test_a_business_time_field_the_application_sets_is_accepted(self) -> None:
        assert ModelKeys.derived_key(AcmeObserved) is not None
