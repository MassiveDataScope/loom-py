from __future__ import annotations

import pytest

from loom.core.command import Command, Computed, Internal, Patch
from loom.core.command.introspection import CommandFields
from loom.testing import make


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

    @pytest.mark.parametrize("direct", [True, False], ids=["constructor", "of"])
    def test_by_name_refuses_assignment(self, direct: bool) -> None:
        fields = CommandFields.of(MixedCommand)
        if direct:
            fields = make(CommandFields, command_type=MixedCommand, by_name=dict(fields.by_name))
        with pytest.raises(TypeError):
            fields.by_name["copy"] = fields.by_name["tenant_id"]  # type: ignore[index]

    def test_constructor_snapshots_the_supplied_markers(self) -> None:
        markers = dict(CommandFields.of(MixedCommand).by_name)
        fields = make(CommandFields, command_type=MixedCommand, by_name=markers)
        markers.clear()

        assert set(fields.by_name) == {"tenant_id", "is_adult"}

    @pytest.mark.parametrize(
        ("command", "all_markers", "user_input", "internal", "calculated"),
        [
            (MixedCommand, {"tenant_id", "is_adult"}, set(), {"tenant_id"}, {"is_adult"}),
            (PatchCommand, {"email"}, {"email"}, set(), set()),
            (PlainCommand, set(), set(), set(), set()),
        ],
        ids=["marked", "patch", "plain"],
    )
    def test_classifies_markers(
        self,
        command: type[Command],
        all_markers: set[str],
        user_input: set[str],
        internal: set[str],
        calculated: set[str],
    ) -> None:
        fields = CommandFields.of(command)

        assert (
            set(fields.by_name),
            set(fields.input),
            set(fields.internal),
            set(fields.calculated),
        ) == (all_markers, user_input, internal, calculated)

    @pytest.mark.parametrize(
        ("command", "names"),
        [(PatchCommand, {"email"}), (PlainCommand, set())],
        ids=["patch", "plain"],
    )
    def test_patch_markers(self, command: type[Command], names: set[str]) -> None:
        fields = CommandFields.of(command)
        assert (set(fields.patch), fields.is_patch) == (names, bool(names))
