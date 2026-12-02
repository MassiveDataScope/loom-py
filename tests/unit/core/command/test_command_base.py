from __future__ import annotations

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
    @pytest.mark.parametrize("key", ["orderId", "order_id"], ids=["encoded", "python"])
    def test_tracks_child_field_after_warming_parent(self, key: str) -> None:
        class Parent(Command):
            token: Internal[str]

            def __init_subclass__(cls) -> None:
                pass

        class Child(Parent):
            order_id: int

        Parent.from_payload({})

        assert Child.from_payload({key: 7}) == (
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

    def test_fields_set_maps_camelcase_keys_to_internal_names(self) -> None:
        cmd, fields_set = UpdateUserCamel.from_payload({"fullName": "Alice"})
        assert cmd.full_name == "Alice"
        assert fields_set == frozenset({"full_name"})
