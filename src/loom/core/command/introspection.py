"""Metadata and public input shape of a command type."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import get_type_hints

from loom.core.command.field import CommandField
from loom.core.model.class_store import stored_on_class


@dataclass(frozen=True, slots=True)
class CommandFields:
    """A struct type and a read-only snapshot of its effective field markers."""

    command_type: type
    by_name: Mapping[str, CommandField]

    def __post_init__(self) -> None:
        object.__setattr__(self, "by_name", MappingProxyType(dict(self.by_name)))

    @staticmethod
    @stored_on_class("__loom_command_markers__")
    def markers_from_annotations(command_type: type) -> Mapping[str, CommandField]:
        """Resolve the command's effective markers once, at first use."""
        annotations = get_type_hints(command_type, include_extras=True)
        return MappingProxyType(
            {
                name: marker
                for name, annotation in annotations.items()
                if (marker := CommandField.from_annotation(annotation)) is not None
            }
        )

    @staticmethod
    def of(command_type: type, /) -> CommandFields:
        """Snapshot the resolved command markers for a struct's class hierarchy."""
        markers = getattr(command_type, "__command_fields__", {})
        if markers is None:
            markers = CommandFields.markers_from_annotations(command_type)
        return CommandFields(command_type, markers)

    @property
    def input(self) -> dict[str, CommandField]:
        """Return user-supplied markers, excluding internal and calculated fields."""
        return {
            name: cf for name, cf in self.by_name.items() if not cf.internal and not cf.calculated
        }

    @property
    def calculated(self) -> dict[str, CommandField]:
        """Return the markers for calculated fields."""
        return {name: cf for name, cf in self.by_name.items() if cf.calculated}

    @property
    def internal(self) -> dict[str, CommandField]:
        """Return the markers for internal fields."""
        return {name: cf for name, cf in self.by_name.items() if cf.internal}

    @property
    def patch(self) -> dict[str, CommandField]:
        """Return the markers for patch fields."""
        return {name: cf for name, cf in self.by_name.items() if cf.patch}

    @property
    def is_patch(self) -> bool:
        """Whether any field is marked as a patch field."""
        return any(cf.patch for cf in self.by_name.values())
