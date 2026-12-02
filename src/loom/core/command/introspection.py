"""Metadata and public input shape of a command type."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Annotated, get_args, get_origin, get_type_hints

from loom.core.command.field import CommandField


@dataclass(frozen=True, slots=True)
class CommandFields:
    """A struct type and a read-only snapshot of its effective field markers."""

    command_type: type
    by_name: Mapping[str, CommandField]

    def __post_init__(self) -> None:
        object.__setattr__(self, "by_name", MappingProxyType(dict(self.by_name)))

    @staticmethod
    def markers_from_annotations(command_type: type) -> dict[str, CommandField]:
        """Read the first command field marker on each annotated field."""
        result: dict[str, CommandField] = {}
        type_hints = get_type_hints(command_type, include_extras=True)
        for name, annotation in type_hints.items():
            if get_origin(annotation) is not Annotated:
                continue
            args = get_args(annotation)
            for metadata in args[1:]:
                if isinstance(metadata, CommandField):
                    result[name] = metadata
                    break
        return result

    @staticmethod
    def of(command_type: type, /) -> CommandFields:
        """Snapshot the field markers resolved on the struct's class hierarchy."""
        markers = getattr(command_type, "__command_fields__", {})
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
