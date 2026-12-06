from __future__ import annotations

import sys

import msgspec
import pytest

from loom.core.command import Command, Internal, Patch
from loom.core.errors import InvalidType
from loom.testing import make


class AcmePatchUser(Command, frozen=True):
    email: Patch[str | None]
    name: Patch[str | None]
    tenant_id: Internal[int] = 0


class TestPatchCommand:
    def test_patch_constructor_defaults_to_unset(self) -> None:
        assert make(AcmePatchUser, email=None).name is msgspec.UNSET

    def test_partial_payload_tracks_fields_set(self) -> None:
        cmd, fields_set = AcmePatchUser.from_payload({"email": "a@b.com"})
        assert cmd.email == "a@b.com"
        assert cmd.name is msgspec.UNSET
        assert fields_set == frozenset({"email"})

    def test_explicit_none_vs_omitted(self) -> None:
        cmd, fields_set = AcmePatchUser.from_payload({"email": None, "name": "Alice"})
        assert cmd.email is None
        assert cmd.name == "Alice"
        assert "email" in fields_set
        assert "name" in fields_set

    def test_omitted_field_not_in_fields_set(self) -> None:
        cmd, fields_set = AcmePatchUser.from_payload({"name": "Alice"})
        assert cmd.email is msgspec.UNSET
        assert "email" not in fields_set
        assert "name" in fields_set

    def test_internal_field_default_not_in_fields_set(self) -> None:
        cmd, fields_set = AcmePatchUser.from_payload({"email": "a@b.com"})
        assert cmd.tenant_id == 0
        assert "tenant_id" not in fields_set

    def test_empty_payload_valid(self) -> None:
        cmd, fields_set = AcmePatchUser.from_payload({})
        assert cmd.email is msgspec.UNSET
        assert cmd.name is msgspec.UNSET
        assert cmd.tenant_id == 0
        assert fields_set == frozenset()

    @pytest.mark.parametrize(
        "annotation", ["Patch[MissingLabel]", Patch["MissingLabel"]], ids=["string", "forward-ref"]
    )
    def test_unresolved_patch_type_fails_at_definition(self, annotation: object) -> None:
        with pytest.raises(
            InvalidType,
            match=r"UpdateLabel\.label.*annotation.*MissingLabel.*Define MissingLabel.*= UNSET",
        ):
            Command.define(
                "UpdateLabel",
                [("label", annotation, msgspec.NODEFAULT)],
                module=__name__,
            )

    @pytest.mark.parametrize("default", [msgspec.UNSET, "initial"], ids=["unset", "value"])
    def test_explicit_default_allows_a_forward_reference(self, default: object) -> None:
        command_type = Command.define(
            "UpdateLabel",
            [("label", "Patch[LaterLabel]", default)],
            module=__name__,
        )

        assert command_type().label == default

    def test_json_schema_lists_only_required_fields_as_required(self) -> None:
        command_type = Command.define(
            "UpdateLabel",
            [("owner_id", "str", msgspec.NODEFAULT), ("label", "Patch[str]", msgspec.NODEFAULT)],
            module=__name__,
        )

        assert msgspec.json.schema(command_type)["$defs"]["UpdateLabel"]["required"] == ["ownerId"]

    @pytest.mark.skipif(sys.version_info < (3, 14), reason="Requires native deferred annotations")
    def test_native_forward_annotation_fails_at_definition(self) -> None:
        source = "class UpdateLabel(Command):\n    label: Patch[LaterLabel]"
        namespace = {"__name__": __name__, "Command": Command, "Patch": Patch}
        code = compile(source, "<command>", "exec", dont_inherit=True)

        with pytest.raises(InvalidType, match=r"UpdateLabel\.label.*LaterLabel"):
            exec(code, namespace)
