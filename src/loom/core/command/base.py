from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, ClassVar, Self, cast

import msgspec

from loom.core.command.field import CommandField
from loom.core.command.introspection import CommandFields
from loom.core.errors import InvalidType
from loom.core.model import loom_type_of
from loom.core.model.class_store import stored_on_class
from loom.core.model.inference import ClassAnnotations


class _CommandMeta(msgspec.StructMeta):
    """Compile command markers and implicit Patch defaults at class definition."""

    def __new__(
        cls, name: str, bases: tuple[type, ...], namespace: dict[str, Any], **kwargs: Any
    ) -> Any:
        annotations = ClassAnnotations(namespace)
        markers: dict[str, CommandField] = {}
        for base in reversed(bases):
            markers.update(getattr(base, "__command_fields__", {}))
        unresolved: dict[str, NameError | AttributeError] = {}
        for field, raw in annotations.hints.items():
            markers.pop(field, None)
            try:
                annotation = annotations.resolve_references(raw)
            except (NameError, AttributeError) as exc:
                unresolved[field] = exc
                continue
            marker = CommandField.from_annotation(annotation)
            if marker is not None:
                markers[field] = marker
                if marker.patch:
                    namespace.setdefault(field, msgspec.UNSET)
        namespace["__annotations__"] = annotations.hints
        namespace["__command_fields__"] = MappingProxyType(markers)
        command = super().__new__(cls, name, bases, namespace, **kwargs)
        if unresolved:
            fields = command.__struct_fields__
            defaults = dict(
                zip(reversed(fields), reversed(command.__struct_defaults__), strict=False)
            )
            for field, error in unresolved.items():
                if field in fields and defaults.get(field, msgspec.NODEFAULT) is msgspec.NODEFAULT:
                    reference = error.name or str(error)
                    raise InvalidType(
                        f"{name}.{field}: cannot resolve annotation {annotations.hints[field]!r}. "
                        f"Define {reference} before the command, or write `= UNSET`."
                    ) from error
        return command


class Command(
    msgspec.Struct,
    metaclass=_CommandMeta,
    frozen=True,
    kw_only=True,
    omit_defaults=True,
    rename="camel",
):
    """Base for all command structs."""

    __command_fields__: ClassVar[Mapping[str, CommandField]]
    __patch__: ClassVar[bool] = False

    @classmethod
    def define(cls, name: str, fields: list[tuple[str, Any, Any]], *, module: str) -> type[Command]:
        """Build a command subclass from field annotations and defaults."""
        namespace = {
            field: default for field, _, default in fields if default is not msgspec.NODEFAULT
        }
        namespace["__module__"] = module
        namespace["__annotations__"] = {field: annotation for field, annotation, _ in fields}
        return type(name, (cls,), namespace, kw_only=True, frozen=True)

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> tuple[Self, frozenset[str]]:
        """Build a command and report which internal field names the payload supplied."""
        mapping = _PayloadMapping.of(cls)
        normalized, seen = mapping.normalize(payload)
        fields_set = frozenset(seen)
        mapping.fill_required_defaults(normalized, seen, CommandFields.of(cls))
        return loom_type_of(cls).from_builtins(normalized), fields_set


@dataclass(frozen=True, slots=True)
class _PayloadMapping:
    """A command's struct fields and their internal and external names."""

    struct_fields: Mapping[str, msgspec.structs.FieldInfo]
    to_external: Mapping[str, str]
    to_internal: Mapping[str, str]

    @staticmethod
    @stored_on_class("__loom_payload_mapping__")
    def of(command_type: type) -> _PayloadMapping:
        """Read and cache the encoded names for this struct type."""
        struct_fields = {
            field.name: field
            for field in msgspec.structs.fields(cast("type[Command]", command_type))
        }
        to_external = {name: field.encode_name or name for name, field in struct_fields.items()}
        to_internal = {
            field.encode_name: field.name
            for field in struct_fields.values()
            if field.encode_name and field.encode_name != field.name
        }
        return _PayloadMapping(struct_fields, to_external, to_internal)

    def normalize(self, payload: dict[str, Any]) -> tuple[dict[str, Any], set[str]]:
        """Translate known keys to encoded names and record the supplied fields."""
        normalized: dict[str, Any] = {}
        seen_internal_keys: set[str] = set()

        for raw_key, value in payload.items():
            if raw_key in self.to_internal:
                normalized[raw_key] = value
                seen_internal_keys.add(self.to_internal[raw_key])
                continue
            if raw_key in self.struct_fields:
                normalized[self.to_external[raw_key]] = value
                seen_internal_keys.add(raw_key)
                continue
            normalized[raw_key] = value

        return normalized, seen_internal_keys

    def fill_required_defaults(
        self, normalized: dict[str, Any], seen_internal_keys: set[str], fields: CommandFields
    ) -> None:
        """Supply None for omitted internal and calculated fields without defaults."""
        for name, meta in fields.by_name.items():
            if name in seen_internal_keys:
                continue
            field = self.struct_fields.get(name)
            if field is None:
                continue
            if field.default is not msgspec.NODEFAULT:
                continue
            if not (meta.internal or meta.calculated):
                continue
            normalized[self.to_external[name]] = None
