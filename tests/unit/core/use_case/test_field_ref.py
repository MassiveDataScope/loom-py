from __future__ import annotations

import pytest

from loom.core.command import Command, Patch
from loom.core.use_case import F, PredicateOp


class AcmeEmailPatch(Command, frozen=True):
    email: Patch[str | None]


class TestFieldRef:
    def test_builds_ref_from_command_class(self) -> None:
        ref = F(AcmeEmailPatch).email

        assert ref.root is AcmeEmailPatch
        assert ref.path == ("email",)
        assert ref.leaf == "email"

    def test_supports_nested_path(self) -> None:
        ref = F("user").profile.name

        assert ref.root == "user"
        assert ref.path == ("profile", "name")
        assert ref.leaf == "name"

    @pytest.mark.parametrize("name", ["resolve", "is_present"])
    def test_method_name_reaches_a_top_level_field(self, name: str) -> None:
        assert getattr(F("user"), name).path == (name,)

    @pytest.mark.parametrize("name", ["resolve", "is_present"])
    def test_method_name_is_reserved_after_a_segment(self, name: str) -> None:
        assert callable(getattr(F("user").profile, name))

    def test_supports_or_expression(self) -> None:
        expr = F(AcmeEmailPatch).email | F(AcmeEmailPatch).email
        assert expr.op is PredicateOp.OR

    def test_supports_and_expression(self) -> None:
        expr = F(AcmeEmailPatch).email & F(AcmeEmailPatch).email
        assert expr.op is PredicateOp.AND
