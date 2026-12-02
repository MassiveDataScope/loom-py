from __future__ import annotations

import pytest

from loom.core.command import Command, Computed, Internal, Patch
from loom.core.command.introspection import CommandFields


class MixedCommand(Command, frozen=True):
    email: str
    tenant_id: Internal[int] = 0
    is_adult: Computed[bool] = False
    nickname: str = "anon"


class PatchCommand(Command, frozen=True):
    email: Patch[str | None]


class PlainCommand(Command, frozen=True):
    email: str


class TestCommandFields:
    def test_requires_the_command_type_positionally(self) -> None:
        with pytest.raises(TypeError, match="positional-only"):
            CommandFields.of(command_type=MixedCommand)  # type: ignore[call-arg]

    def test_returns_only_command_fields(self) -> None:
        assert set(CommandFields.of(MixedCommand).by_name) == {"tenant_id", "is_adult"}

    def test_by_name_refuses_assignment(self) -> None:
        markers = CommandFields.of(MixedCommand).by_name
        with pytest.raises(TypeError):
            markers["copy"] = markers["tenant_id"]  # type: ignore[index]

    def test_constructor_snapshots_the_supplied_markers(self) -> None:
        markers = dict(CommandFields.of(MixedCommand).by_name)
        fields = CommandFields(MixedCommand, markers)
        markers.clear()

        assert set(fields.by_name) == {"tenant_id", "is_adult"}

    def test_constructor_refuses_assignment(self) -> None:
        fields = CommandFields(MixedCommand, {})
        with pytest.raises(TypeError):
            fields.by_name["copy"] = CommandFields.of(MixedCommand).by_name["tenant_id"]  # type: ignore[index]

    def test_empty_for_no_command_fields(self) -> None:
        assert CommandFields.of(PlainCommand).by_name == {}

    def test_excludes_internal_and_calculated(self) -> None:
        assert CommandFields.of(MixedCommand).input == {}

    def test_only_calculated(self) -> None:
        assert set(CommandFields.of(MixedCommand).calculated) == {"is_adult"}

    def test_only_internal(self) -> None:
        assert set(CommandFields.of(MixedCommand).internal) == {"tenant_id"}

    @pytest.mark.parametrize(
        ("command", "names"),
        [(PatchCommand, {"email"}), (PlainCommand, set())],
        ids=["patch", "plain"],
    )
    def test_patch_markers(self, command: type[Command], names: set[str]) -> None:
        fields = CommandFields.of(command)
        assert (set(fields.patch), fields.is_patch) == (names, bool(names))
