from __future__ import annotations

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


class TestCompileSchema:
    def test_schema_has_exactly_the_public_fields(self) -> None:
        schema = PydanticCommandParser().compile_schema(CreateUser)
        assert issubclass(schema, pydantic.BaseModel)
        assert set(schema.model_fields) == {"email", "name"}

    def test_schema_is_cached(self) -> None:
        adapter = PydanticCommandParser()
        first = adapter.compile_schema(CreateUser)
        assert adapter.compile_schema(CreateUser) is first


class TestRegister:
    def test_register_populates_cache(self) -> None:
        adapter = PydanticCommandParser()
        adapter.register(CreateUser, UpdateUser)
        assert {CreateUser, UpdateUser} <= adapter._cache.keys()


class TestParse:
    def test_keeps_inherited_internal_fields_hidden_when_parent_skips_super(self) -> None:
        class Parent(Command):
            token: Internal[str]

            def __init_subclass__(cls) -> None:
                pass

        class Child(Parent):
            order_id: int

        Parent.from_payload({})
        parsed = PydanticCommandParser().parse(Child, {"order_id": 7, "token": "client"})

        assert parsed == (make(Child, order_id=7, token=None), frozenset({"order_id"}))

    @pytest.mark.parametrize(
        ("command", "payload", "defaults"),
        [
            pytest.param(
                CreateUser,
                {"email": "a@b.com", "name": "Alice"},
                {"slug": "", "tenant_id": ""},
                id="create",
            ),
            pytest.param(
                UpdateUser,
                {"email": "new@b.com"},
                {"name": msgspec.UNSET, "tenant_id": ""},
                id="patch",
            ),
        ],
    )
    def test_decodes_registered_schema_and_tracks_payload_fields(
        self,
        command: type[Command],
        payload: dict[str, str],
        defaults: dict[str, str | msgspec.UnsetType],
    ) -> None:
        adapter = PydanticCommandParser()
        adapter.register(command)
        assert adapter.parse(command, payload) == (
            make(command, **payload, **defaults),
            frozenset(payload),
        )

    def test_validation_error_propagates(self) -> None:
        with pytest.raises(pydantic.ValidationError):
            PydanticCommandParser().parse(CreateUser, {"email": "a@b.com"})
