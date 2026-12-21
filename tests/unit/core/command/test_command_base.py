from __future__ import annotations

import msgspec
import pytest

from loom.core.command import Command, Computed, Internal, Patch
from loom.core.errors import BoundaryValidationError
from loom.testing import make


class AcmeCreateUser(Command, frozen=True):
    email: str
    name: str
    age: int | None = None


class CreateWithInternal(Command, frozen=True):
    email: str
    tenant_id: Internal[int] = 0
    is_adult: Computed[bool] = False


class CreateWithInternalList(Command, frozen=True):
    email: str
    tags: Internal[list[str]] = msgspec.field(default_factory=list)


class StrictCreateWithInternal(CreateWithInternal, frozen=True, forbid_unknown_fields=True):
    pass


class UpdateUserCamel(Command, frozen=True, rename="camel"):
    full_name: Patch[str | None]


class TestCommandCreation:
    @pytest.mark.parametrize(
        "overrides, tenant", [({}, 0), ({"tenant_id": 5}, 5)], ids=["default", "explicit"]
    )
    def test_constructs_a_command(self, overrides: dict[str, int], tenant: int) -> None:
        cmd = CreateWithInternal(email="a@b.com", **overrides)
        assert (cmd.email, cmd.tenant_id, cmd.is_adult) == ("a@b.com", tenant, False)


class TestCommandFromPayload:
    @pytest.mark.parametrize(
        "payload",
        [{"orderId": 7}, {"order_id": 7}, {"order_id": 7, "token": "t"}],
        ids=["encoded", "python", "supplied-internal"],
    )
    def test_tracks_child_field_after_warming_parent(self, payload: dict[str, int | str]) -> None:
        class Parent(Command):
            token: Internal[str]

            def __init_subclass__(cls) -> None:
                pass

        class Child(Parent):
            order_id: int

        Parent.from_payload({})

        assert Child.from_payload(payload) == (
            make(Child, order_id=7, token=None),
            frozenset({"order_id"}),
        )

    @pytest.mark.parametrize(
        ("extra", "age", "fields"),
        [
            pytest.param({"age": 30}, 30, {"email", "name", "age"}, id="full"),
            pytest.param({}, None, {"email", "name"}, id="defaults"),
            pytest.param({"unknown": "x"}, None, {"email", "name"}, id="unknown"),
        ],
    )
    def test_decodes_the_payload_and_tracks_known_fields(
        self, extra: dict[str, int | str], age: int | None, fields: set[str]
    ) -> None:
        cmd, fields_set = AcmeCreateUser.from_payload(
            {"email": "a@b.com", "name": "Alice", **extra}
        )
        assert (cmd.email, cmd.name, cmd.age, fields_set) == ("a@b.com", "Alice", age, fields)

    def test_missing_required_field_raises(self) -> None:
        with pytest.raises(BoundaryValidationError):
            AcmeCreateUser.from_payload({"email": "a@b.com"})

    def test_fields_set_tracks_payload_keys(self) -> None:
        _, fields_set = CreateWithInternal.from_payload({"email": "a@b.com"})
        assert fields_set == frozenset({"email"})

    @pytest.mark.parametrize(
        "key",
        ["tenant_id", "tenantId", "is_adult", "isAdult"],
        ids=["internal-python", "internal-wire", "calculated-python", "calculated-wire"],
    )
    def test_drops_fields_a_payload_cannot_set(self, key: str) -> None:
        assert CreateWithInternal.from_payload({"email": "a@b.com", key: 42}) == (
            make(CreateWithInternal, email="a@b.com", tenant_id=0, is_adult=False),
            frozenset({"email"}),
        )

    @pytest.mark.parametrize("extra", [{}, {"tags": ["x"]}], ids=["omitted", "supplied"])
    def test_keeps_the_default_factory_of_a_field_a_payload_cannot_set(
        self, extra: dict[str, list[str]]
    ) -> None:
        command, _ = CreateWithInternalList.from_payload({"email": "a@b.com", **extra})

        assert command.tags == []

    @pytest.mark.parametrize(
        "key",
        ["tenant_id", "tenantId", "isAdult", "nope"],
        ids=["internal-python", "internal-wire", "calculated-wire", "undeclared"],
    )
    def test_strict_command_refuses_a_field_a_payload_cannot_set_as_unknown(self, key: str) -> None:
        with pytest.raises(BoundaryValidationError) as raised:
            StrictCreateWithInternal.from_payload({"email": "a@b.com", key: 42})

        message = f"Object contains unknown field `{key}`"
        assert raised.value.violations == ((key, message),)

    def test_fields_set_maps_camelcase_keys_to_internal_names(self) -> None:
        cmd, fields_set = UpdateUserCamel.from_payload({"fullName": "Alice"})
        assert cmd.full_name == "Alice"
        assert fields_set == frozenset({"full_name"})
