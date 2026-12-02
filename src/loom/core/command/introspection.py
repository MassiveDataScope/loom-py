"""Metadata and public input shape of a command type."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Annotated, Any, get_args, get_origin, get_type_hints

import msgspec

from loom.core.command.field import CommandField
from loom.core.model.class_store import stored_on_class
from loom.core.model.inference import Annotation


@dataclass(frozen=True, slots=True)
class CommandFields:
    """The command's field markers and the type that declares them."""

    command_type: type
    by_name: Mapping[str, CommandField]

    @classmethod
    def from_command_type(cls, command_type: type) -> CommandFields:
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
        return cls(command_type, MappingProxyType(result))

    @staticmethod
    @stored_on_class("__command_fields__")
    def of(command_type: type) -> CommandFields:
        """Return the markers stored on a command class, or empty markers for other types."""
        inherited = getattr(command_type, "__command_fields__", None)
        by_name = (
            inherited.by_name if isinstance(inherited, CommandFields) else MappingProxyType({})
        )
        return CommandFields(command_type, by_name)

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

    def public_struct(self) -> type[msgspec.Struct]:
        """Build the public request struct, excluding internal and calculated fields."""
        struct_fields = {field.name: field for field in msgspec.structs.fields(self.command_type)}
        excluded = self.internal.keys() | self.calculated.keys()
        patch_fields = self.patch

        definitions: list[tuple[Any, ...]] = []
        for name, sf in struct_fields.items():
            if name in excluded:
                continue

            annotation = Annotation(sf.type).without(msgspec.UnsetType)
            if name in patch_fields:
                definitions.append((name, annotation | None, None))
                continue

            if sf.default is msgspec.NODEFAULT:
                definitions.append((name, annotation))
                continue

            definitions.append((name, annotation, sf.default))

        use_camel = any(field.encode_name != field.name for field in struct_fields.values())
        return msgspec.defstruct(
            f"{self.command_type.__name__}Request",
            definitions,
            kw_only=True,
            rename="camel" if use_camel else None,
        )
