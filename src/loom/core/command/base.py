from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, ClassVar, Self, cast

import msgspec

from loom.core.command.field import CommandField
from loom.core.command.introspection import CommandFields
from loom.core.errors import BoundaryValidationError, InvalidType, InvalidValue
from loom.core.model import loom_type_of
from loom.core.model.class_store import stored_on_class
from loom.core.model.inference import ClassAnnotations


class _CommandMeta(msgspec.StructMeta):
    """Compile command markers and implicit Patch defaults at class definition."""

    def __new__(
        cls, name: str, bases: tuple[type, ...], namespace: dict[str, Any], **kwargs: Any
    ) -> Any:
        annotations = ClassAnnotations(namespace)
        markers = cls._inherited_markers(bases)
        unresolved = cls._resolve_markers(annotations, namespace, markers)
        namespace["__annotations__"] = annotations.hints
        namespace["__command_fields__"] = MappingProxyType(markers)
        command = cast(
            "type[msgspec.Struct]", super().__new__(cls, name, bases, namespace, **kwargs)
        )
        if unresolved:
            cls._refuse_unresolved_fields(command, namespace, unresolved)
        return command

    @staticmethod
    def _inherited_markers(bases: tuple[type, ...]) -> dict[str, CommandField]:
        markers: dict[str, CommandField] = {}
        for base in reversed(bases):
            markers.update(getattr(base, "__command_fields__", {}))
        return markers

    @classmethod
    def _resolve_markers(
        cls,
        annotations: ClassAnnotations,
        namespace: dict[str, Any],
        markers: dict[str, CommandField],
    ) -> dict[str, Exception]:
        unresolved: dict[str, Exception] = {}
        for field, raw in annotations.hints.items():
            markers.pop(field, None)
            try:
                annotation = annotations.resolve(raw)
            except (NameError, AttributeError, TypeError, SyntaxError) as exc:
                unresolved[field] = exc
                continue
            marker = CommandField.from_annotation(annotation)
            if marker is not None:
                markers[field] = marker
                if marker.patch:
                    namespace[field] = cls._unset_default(
                        field, namespace.get(field, msgspec.UNSET)
                    )
        return unresolved

    @staticmethod
    def _unset_default(field: str, default: Any) -> Any:
        """Return the ``UNSET`` default of a ``Patch`` field, keeping the name it is encoded with.

        Raises:
            InvalidValue: When it declares another default, which an update would write.
        """
        name = None
        declared: tuple[Any, ...] = (default,)
        if isinstance(default, type(msgspec.field())):
            name = default.name
            declared = (default.default, default.default_factory)
        if any(value is not msgspec.UNSET and value is not msgspec.NODEFAULT for value in declared):
            raise InvalidValue(
                f"{field}: a Patch field takes no default, because an update would write it "
                "whenever the client does not send the field. Remove the default."
            )
        return msgspec.field(default=msgspec.UNSET, name=name)

    @staticmethod
    def _refuse_unresolved_fields(
        command: type[msgspec.Struct],
        namespace: dict[str, Any],
        unresolved: dict[str, Exception],
    ) -> None:
        """Refuse a command field whose annotation or marker could not be compiled."""
        for field in command.__struct_fields__:
            if field in unresolved:
                error = unresolved[field]
                reference = getattr(error, "name", None) or "referenced types"
                annotation = namespace["__annotations__"][field]
                raise InvalidType(
                    f"{command.__name__}.{field}: cannot resolve annotation {annotation!r}. "
                    f"Define {reference} before the command."
                ) from error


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
        """Build a command and report which input fields the payload supplied.

        A key that names an internal or calculated field is treated as an
        unknown key: ignored, or refused when the command forbids unknown
        fields. Only a ``Compute`` step sets such a field.

        Args:
            payload: Builtin values keyed by Python or wire field name.

        Returns:
            The command and the Python names of the input fields supplied.

        Raises:
            BoundaryValidationError: The payload fails validation, or the
                command forbids unknown fields and a key names one it does
                not know or one the payload cannot set.
        """
        mapping = _PayloadMapping.of(cls)
        normalized, seen = mapping.normalize(payload)
        fields_set = frozenset(seen)
        mapping.fill_required_defaults(normalized)
        return loom_type_of(cls).from_builtins(normalized), fields_set


@dataclass(frozen=True, slots=True)
class _PayloadMapping:
    """A command's struct fields, their internal and external names, and its input fields."""

    struct_fields: Mapping[str, msgspec.structs.FieldInfo]
    to_external: Mapping[str, str]
    to_internal: Mapping[str, str]
    input_names: frozenset[str]
    forbids_unknown: bool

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
        fields = CommandFields.of(command_type)
        input_names = frozenset(
            struct_fields.keys() - (fields.by_name.keys() - fields.input.keys())
        )
        config = cast("type[Command]", command_type).__struct_config__
        return _PayloadMapping(
            struct_fields, to_external, to_internal, input_names, config.forbid_unknown_fields
        )

    def normalize(self, payload: dict[str, Any]) -> tuple[dict[str, Any], set[str]]:
        """Translate input keys to encoded names and record the supplied input fields.

        A key naming a field outside the input is dropped like an unknown key,
        or refused with the unknown-key error when the command forbids unknown
        fields.

        Raises:
            BoundaryValidationError: The command forbids unknown fields and a
                key names an internal or calculated field.
        """
        normalized: dict[str, Any] = {}
        supplied: set[str] = set()

        for raw_key, value in payload.items():
            name = self.to_internal.get(raw_key, raw_key)
            if name not in self.struct_fields:
                normalized[raw_key] = value
                continue
            if name in self.input_names:
                normalized[self.to_external[name]] = value
                supplied.add(name)
                continue
            if self.forbids_unknown:
                message = f"Object contains unknown field `{raw_key}`"
                raise BoundaryValidationError(message, ((raw_key, message),))

        return normalized, supplied

    def fill_required_defaults(self, normalized: dict[str, Any]) -> None:
        """Supply None for internal and calculated fields without defaults."""
        for name, field in self.struct_fields.items():
            if name in self.input_names or not field.required:
                continue
            normalized[self.to_external[name]] = None
