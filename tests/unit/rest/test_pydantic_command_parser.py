from __future__ import annotations

from typing import Annotated, Any

import msgspec
import pydantic
import pytest

from loom.core.command import Command, Computed, Internal, Patch
from loom.rest.parser import PydanticCommandParser
from loom.testing import make


class CreateUser(Command, frozen=True):
    email: str
    name: str
    slug: Computed[str] = ""
    tenant_id: Internal[str] = ""


class UpdateUser(Command, frozen=True):
    email: Patch[str | None]
    name: Patch[str | None]
    tenant_id: Internal[str] = ""


LegacyOrderId = Annotated[int, pydantic.Field(validation_alias="legacy")]


class TestCompileSchema:
    def test_schema_has_exactly_the_public_fields(self) -> None:
        schema = PydanticCommandParser().compile_schema(CreateUser)
        assert set(schema.model_fields) == {"email", "name"}

    def test_schema_is_cached(self) -> None:
        adapter = PydanticCommandParser()
        first = adapter.compile_schema(CreateUser)
        second = adapter.compile_schema(CreateUser)

        assert first is second


class TestRegister:
    def test_register_populates_cache(self) -> None:
        adapter = PydanticCommandParser()
        adapter.register(CreateUser, UpdateUser)

        assert CreateUser in adapter._cache
        assert UpdateUser in adapter._cache


class TestParse:
    @pytest.mark.parametrize(
        ("annotation", "default", "payload"),
        [
            (LegacyOrderId, 0, {"legacy": 7}),
            (LegacyOrderId, msgspec.NODEFAULT, {"legacy": 7}),
            (
                Annotated[int, pydantic.Field(validation_alias=pydantic.AliasPath("legacy", "id"))],
                0,
                {"legacy": {"id": 7}},
            ),
            (
                Annotated[
                    int,
                    pydantic.Field(
                        validation_alias=pydantic.AliasChoices(
                            "legacy", pydantic.AliasPath("old", "id")
                        )
                    ),
                ],
                0,
                {"old": {"id": 7}},
            ),
            (LegacyOrderId | msgspec.UnsetType, msgspec.UNSET, {"legacy": 7}),
            (LegacyOrderId | None, None, {"legacy": 7}),
            (LegacyOrderId, 0, {"legacy": 7, "order_id": 8, "orderId": 9}),
        ],
        ids=["defaulted", "required", "path", "choices", "unset-union", "optional", "precedence"],
    )
    def test_keeps_existing_validation_aliases(
        self,
        annotation: Any,
        default: int | msgspec.NoDefaultType | msgspec.UnsetType | None,
        payload: dict[str, Any],
    ) -> None:
        command = msgspec.defstruct(
            "Order",
            [("order_id", annotation, default)],
            bases=(Command,),
        )

        assert PydanticCommandParser().parse(command, payload) == (
            make(command, order_id=7),
            frozenset({"order_id"}),
        )

    @pytest.mark.parametrize(
        "order",
        [{"order_id": 7}, {"orderId": 7}, {"order_id": 7, "orderId": 9}],
        ids=["python", "encoded", "both"],
    )
    def test_keeps_inherited_internal_fields_hidden_when_parent_skips_super(
        self, order: dict[str, int]
    ) -> None:
        class Parent(Command):
            token: Internal[str]

            def __init_subclass__(cls) -> None:
                pass

        class Child(Parent):
            order_id: int

        Parent.from_payload({})
        parsed = PydanticCommandParser().parse(Child, {**order, "token": "client"})

        assert parsed == (make(Child, order_id=7, token=None), frozenset({"order_id"}))

    def test_returns_correct_command_and_fields_set(self) -> None:
        adapter = PydanticCommandParser()
        cmd, fields_set = adapter.parse(CreateUser, {"email": "a@b.com", "name": "Alice"})

        assert cmd == make(CreateUser, email="a@b.com", name="Alice", slug="", tenant_id="")
        assert fields_set == frozenset({"email", "name"})

    def test_patch_command_tracks_partial_fields(self) -> None:
        adapter = PydanticCommandParser()
        cmd, fields_set = adapter.parse(UpdateUser, {"email": "new@b.com"})

        assert cmd == make(UpdateUser, email="new@b.com", name=None, tenant_id="")
        assert fields_set == frozenset({"email"})

    def test_validation_error_propagates(self) -> None:
        adapter = PydanticCommandParser()

        with pytest.raises(pydantic.ValidationError):
            adapter.parse(CreateUser, {"email": "a@b.com"})
