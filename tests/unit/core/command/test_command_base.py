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
    def test_create_with_command_fields(self) -> None:
        cmd = CreateWithInternal(email="a@b.com")
        assert cmd.email == "a@b.com"
        assert cmd.tenant_id == 0
        assert cmd.is_adult is False

    def test_create_override_internal(self) -> None:
        cmd = CreateWithInternal(email="a@b.com", tenant_id=5)
        assert cmd.tenant_id == 5


class TestCommandFromPayload:
    def test_tracks_encoded_child_field_after_warming_parent(self) -> None:
        class Parent(Command):
            token: Internal[str]

            def __init_subclass__(cls) -> None:
                pass

        class Child(Parent):
            order_id: int

        Parent.from_payload({})

        assert Child.from_payload({"orderId": 7}) == (
            make(Child, order_id=7, token=None),
            frozenset({"order_id"}),
        )

    def test_full_payload(self) -> None:
        cmd, fields_set = AcmeCreateUser.from_payload(
            {"email": "a@b.com", "name": "Alice", "age": 30}
        )
        assert cmd.email == "a@b.com"
        assert cmd.name == "Alice"
        assert cmd.age == 30
        assert fields_set == frozenset({"email", "name", "age"})

    def test_partial_payload_with_defaults(self) -> None:
        cmd, fields_set = AcmeCreateUser.from_payload({"email": "a@b.com", "name": "Alice"})
        assert cmd.age is None
        assert fields_set == frozenset({"email", "name"})

    def test_missing_required_field_raises(self) -> None:
        with pytest.raises(BoundaryValidationError):
            AcmeCreateUser.from_payload({"email": "a@b.com"})

    def test_fields_set_tracks_payload_keys(self) -> None:
        _, fields_set = CreateWithInternal.from_payload({"email": "a@b.com"})
        assert fields_set == frozenset({"email"})

    def test_extra_keys_ignored_in_fields_set(self) -> None:
        _, fields_set = AcmeCreateUser.from_payload(
            {"email": "a@b.com", "name": "Alice", "unknown": "x"}
        )
        assert fields_set == frozenset({"email", "name"})

    def test_fields_set_maps_camelcase_keys_to_internal_names(self) -> None:
        cmd, fields_set = UpdateUserCamel.from_payload({"fullName": "Alice"})
        assert cmd.full_name == "Alice"
        assert fields_set == frozenset({"full_name"})
