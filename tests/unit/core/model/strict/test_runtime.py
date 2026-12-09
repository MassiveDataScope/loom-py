"""StrictStruct at run time, and LoomFrozenStruct unchanged."""

from __future__ import annotations

import msgspec
import pytest
from typing_extensions import override

from loom.core.errors import InvalidType, InvalidValue
from loom.core.model import LoomFrozenStruct, StrictStruct
from loom.core.model.redaction import Secret
from loom.testing import make

_QUANTITY_ERROR = "^quantity must be positive$"
_TOKEN_ERROR = "^token must be Secret$"


class Quote(StrictStruct):
    amount_cents: int
    password: Secret[str] | None = None


class Child(Quote):
    note: str = ""


class Open(StrictStruct, forbid_unknown_fields=False):
    row_id: int


class Order(StrictStruct):
    quantity: int = 1
    checks: list[str] = msgspec.field(default_factory=list)

    def __post_init__(self) -> None:
        if self.quantity < 1:
            raise InvalidValue("quantity must be positive")
        self.checks.append("order")


class DraftOrder(Order):
    token: Secret[str] | None = None


class SavedDraft(DraftOrder):
    pass


class CheckedDraft(DraftOrder):
    @override
    def __post_init__(self) -> None:
        super().__post_init__()
        self.checks.append("checked draft")


class DraftMixin:
    def __post_init__(self) -> None:
        raise AssertionError("foreign post-init hook ran")


class MixedDraft(DraftMixin, DraftOrder):
    pass


class ParentFirstDraft(DraftOrder, DraftMixin):
    pass


class ReorderedDraftMeta(type(DraftOrder)):
    @override
    def mro(cls) -> list[type]:
        order = super().mro()
        order.remove(DraftMixin)
        order.insert(order.index(DraftOrder), DraftMixin)
        return order


class ReorderedDraft(DraftOrder, DraftMixin, metaclass=ReorderedDraftMeta):
    token: Secret[str] | None = msgspec.field(default="plain")


class TestStrictStructRuntime:
    def test_strict_struct_rejects_unknown_fields(self) -> None:
        with pytest.raises(msgspec.ValidationError, match="unknown field"):
            msgspec.json.decode(b'{"amount_cents": 1, "extra": 2}', type=Quote)

    @pytest.mark.parametrize("model", (Quote, Child), ids=("parent", "child"))
    def test_strict_struct_requires_keyword_arguments(self, model: type[Quote]) -> None:
        with pytest.raises(TypeError):
            model(1)  # type: ignore[misc]  # pyright: ignore[reportCallIssue]

    def test_strict_struct_is_frozen(self) -> None:
        quote = make(Quote)
        with pytest.raises(AttributeError):
            quote.amount_cents = 2  # type: ignore[misc]  # pyright: ignore[reportAttributeAccessIssue]

    def test_strict_struct_rejects_plain_passwords(self) -> None:
        with pytest.raises(TypeError, match="password must be Secret"):
            Quote(amount_cents=1, password="plain")  # type: ignore[arg-type]

    def test_strict_struct_encodes_a_missing_password_as_null(self) -> None:
        quote = make(Quote, amount_cents=5)

        assert msgspec.json.encode(quote) == b'{"amount_cents":5,"password":null}'

    def test_a_subclass_can_accept_unknown_fields(self) -> None:
        assert msgspec.json.decode(b'{"row_id": 1, "x": 2}', type=Open) == make(Open, row_id=1)

    def test_a_subclass_can_accept_positional_arguments(self) -> None:
        class Positional(StrictStruct, kw_only=False):
            a: int

        assert Positional(1) == make(Positional, a=1)

    def test_a_subclass_cannot_unfreeze(self) -> None:
        with pytest.raises(InvalidValue, match="frozen=False is not allowed"):

            class Mutable(StrictStruct, frozen=False):  # type: ignore[misc]  # pyright: ignore[reportGeneralTypeIssues]
                a: int

    @pytest.mark.parametrize(
        "model",
        [
            pytest.param(DraftOrder, id="child"),
            pytest.param(SavedDraft, id="grandchild"),
            pytest.param(ParentFirstDraft, id="parent_first"),
        ],
    )
    def test_inherited_post_init_validates_quantity(self, model: type[DraftOrder]) -> None:
        with pytest.raises(InvalidValue, match=_QUANTITY_ERROR):
            make(model, quantity=0)

    def test_parent_first_post_init_validates_decoded_quantity(self) -> None:
        with pytest.raises(msgspec.ValidationError, match=_QUANTITY_ERROR) as wrapped:
            msgspec.json.decode(b'{"quantity": 0}', type=ParentFirstDraft)

        assert isinstance(wrapped.value.__cause__, InvalidValue)

    def test_mixin_first_post_init_skips_parent_validation(self) -> None:
        draft = make(MixedDraft, quantity=0)

        assert draft.quantity == 0

    @pytest.mark.parametrize(
        "model",
        (DraftOrder, MixedDraft, ParentFirstDraft, ReorderedDraft),
        ids=("inherited_hook", "mixin_first", "parent_first", "custom_mro"),
    )
    def test_post_init_checks_redaction_of_new_fields(self, model: type[DraftOrder]) -> None:
        with pytest.raises(InvalidType, match=_TOKEN_ERROR):
            make(model, token="plain")

    def test_json_decode_uses_redaction_when_custom_mro_selects_foreign_hook(self) -> None:
        with pytest.raises(msgspec.ValidationError, match=_TOKEN_ERROR):
            msgspec.json.decode(b"{}", type=ReorderedDraft)

    def test_super_calls_the_parent_post_init_through_an_inheriting_class(self) -> None:
        draft = make(CheckedDraft, checks=[])

        assert draft.checks == ["order", "checked draft"]


class _Plain(msgspec.Struct, frozen=True):
    name: str


class _Loom(LoomFrozenStruct):
    name: str


class TestLoomFrozenStructConfig:
    def test_loom_frozen_struct_config_is_unchanged(self) -> None:
        names = [n for n in dir(_Plain.__struct_config__) if not n.startswith("_")]
        loom, plain = _Loom.__struct_config__, _Plain.__struct_config__
        assert [getattr(loom, n) for n in names] == [getattr(plain, n) for n in names]
