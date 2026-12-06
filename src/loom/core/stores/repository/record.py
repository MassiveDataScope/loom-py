"""The values a struct persists when it is created, and the key it persists under."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, ClassVar, cast

import msgspec

from loom.core.errors import InvalidUse, InvalidValue
from loom.core.model.enums import Cardinality, ServerDefault, ServerOnUpdate
from loom.core.model.inference import AnnotatedClass, Annotation
from loom.core.model.introspection import ModelDeclaration, ModelKeys
from loom.core.model.relation import Relation


class RecordLayout:
    """The field names and tag of one struct type."""

    _layouts: ClassVar[dict[type[msgspec.Struct], RecordLayout]] = {}

    def __init__(self, struct_type: type[msgspec.Struct]) -> None:
        config = struct_type.__struct_config__
        self._tag = None if config.tag_field is None else (config.tag_field, config.tag)
        fields = msgspec.structs.fields(struct_type)
        self._field_names = {field.encode_name: field.name for field in fields}

        self._unsettable = tuple(
            field.name
            for field in fields
            if field.default is msgspec.UNSET or Annotation(field.type).admits(msgspec.UnsetType)
        )

    @classmethod
    def from_struct(cls, struct_type: type[msgspec.Struct]) -> RecordLayout:
        """Return the layout of *struct_type*, building it on first use."""
        layout = cls._layouts.get(struct_type)
        if layout is None:
            layout = cls._layouts[struct_type] = cls(struct_type)
        return layout

    def to_values(self, row: msgspec.Struct) -> dict[str, Any]:
        """Return the field values of *row* keyed by field name, ``UNSET`` fields left out.

        A field left at its default is included, whatever ``omit_defaults``
        the struct declares, and a tagged struct carries its tag field. Values
        are not converted.
        """
        values = msgspec.structs.asdict(row)
        for name in self._unsettable:
            if values[name] is msgspec.UNSET:
                del values[name]
        if self._tag is not None:
            values[self._tag[0]] = self._tag[1]
        return values

    def write_values(self, row: msgspec.Struct) -> dict[str, Any]:
        """Read a write command's raw values before any encoding."""
        if type(row).__struct_config__.array_like:
            raise InvalidUse("array-like structs cannot be write commands")
        return self.to_values(row)

    def sent_values(self, row: msgspec.Struct, values: dict[str, Any]) -> dict[str, Any]:
        """Keep the prepared values whose keys msgspec sends."""
        return {
            name: values[name]
            for encoded in msgspec.to_builtins(row)
            if (name := self._field_names.get(encoded, encoded)) in values
        }


@dataclass(frozen=True, slots=True)
class RecordWrites:
    """Prepare a model's column writes and refuse values for its read-only relations."""

    model: type

    def creation_values(self, row: msgspec.Struct | Mapping[str, Any]) -> dict[str, Any]:
        """Return writable column values for creation, with defaults and the struct's derived id."""
        values = self.command_values(row)
        return self.with_derived_key(values) if isinstance(row, msgspec.Struct) else values

    def update_values(self, row: msgspec.Struct | Mapping[str, Any]) -> dict[str, Any]:
        """Return writable column values sent by a patch."""
        values = self.command_values(row)
        if isinstance(row, msgspec.Struct):
            return RecordLayout.from_struct(type(row)).sent_values(row, values)
        return values

    def command_values(self, row: msgspec.Struct | Mapping[str, Any]) -> dict[str, Any]:
        """Read an unencoded command and refuse values for read-only relations."""
        values = self._raw_values(row)
        self._drop_relations(values)
        return {name: value for name, value in values.items() if value is not msgspec.UNSET}

    def refuse_invalid_command(self, row: msgspec.Struct | Mapping[str, Any]) -> None:
        """Refuse an invalid write command before a creation hook receives it."""
        self._drop_relations(self._raw_values(row))

    def _raw_values(self, row: msgspec.Struct | Mapping[str, Any]) -> dict[str, Any]:
        if isinstance(row, msgspec.Struct):
            values = RecordLayout.from_struct(type(row)).write_values(row)
            tag = type(row).__struct_config__.tag_field
            if (
                tag is not None
                and tag not in cast(type[msgspec.Struct], self.model).__struct_fields__
            ):
                del values[tag]
        else:
            values = dict(row)
        return values

    def _drop_relations(self, values: dict[str, Any]) -> None:
        for name, relation in ModelDeclaration(self.model).relations.items():
            value = values.pop(name, msgspec.UNSET)
            if value is msgspec.UNSET or value is None or (isinstance(value, list) and not value):
                continue
            raise self._relation_error(name, relation)

    def _relation_error(self, name: str, relation: Relation) -> InvalidUse:
        match relation.cardinality:
            case Cardinality.MANY_TO_ONE:
                route = (
                    f"set the foreign-key column that references `{relation.foreign_key}`"
                    if "." in relation.foreign_key
                    else f"set `{relation.foreign_key}`"
                )
            case Cardinality.MANY_TO_MANY:
                route = f"write `{relation.secondary}` rows"
            case _:
                hint = AnnotatedClass(self.model).type_hints().get(name)
                target = Annotation(hint).model_type()
                table, _, _ = relation.foreign_key.rpartition(".")
                child = (
                    target.__name__
                    if target is not None and ModelDeclaration(target).persistible_model is not None
                    else table
                )
                rows = f"`{child}` rows" if child else "the related rows"
                route = f"write {rows} with their repository"
        return InvalidUse(f"{self.model.__name__}.{name} is read-only; {route}")

    def with_derived_key(self, values: dict[str, Any]) -> dict[str, Any]:
        """Fill the id the model derives from its business key."""
        derived = ModelKeys.derived_key(self.model)
        return values if derived is None else derived.complete(values)

    def refuse_key_change(self, written: Iterable[str]) -> None:
        """Refuse an update that writes a field of a derived key."""
        derived = ModelKeys.derived_key(self.model)
        if derived is not None:
            derived.refuse_change(written)


@dataclass(frozen=True, slots=True)
class ServerStamps:
    """The timestamp fields a store without server defaults stamps itself.

    Each stamping gives every field it fills one shared instant, *now*, which the
    store reads from its clock in its storage form.

    Attributes:
        on_create: Fields stamped with the current UTC time when a create leaves them empty.
        on_update: Fields stamped with the current UTC time on every update.
    """

    on_create: frozenset[str]
    on_update: frozenset[str]

    @classmethod
    def of(cls, model: type) -> ServerStamps:
        """Read the stamped fields from the model's ``NOW`` server defaults and updates."""
        fields = ModelDeclaration(model).column_fields
        return cls(
            on_create=frozenset(
                name
                for name, info in fields.items()
                if info.field.server_default is ServerDefault.NOW
            ),
            on_update=frozenset(
                name
                for name, info in fields.items()
                if ServerOnUpdate.is_now(info.field.server_onupdate)
            ),
        )

    def with_create_stamps(self, values: dict[str, Any], now: datetime) -> dict[str, Any]:
        """Return a copy of *values* with each ``on_create`` field it leaves empty holding *now*.

        A field is empty when *values* lacks it or holds ``None``; a supplied
        value is kept.
        """
        empty = (name for name in self.on_create if values.get(name) is None)
        return {**values, **dict.fromkeys(empty, now)}

    def with_update_stamps(self, changes: dict[str, Any], now: datetime) -> dict[str, Any]:
        """Return a copy of *changes* with every ``on_update`` field holding *now*.

        A value *changes* sends for an ``on_update`` field is overwritten.
        """
        return {**changes, **dict.fromkeys(self.on_update, now)}


@dataclass(frozen=True, slots=True)
class PrimaryKey:
    """The primary-key fields of one model and the id form a repository takes for them.

    A single-column key is its value; a composite key is a tuple holding every
    key value in key order.

    Attributes:
        model_name: The model the key belongs to, named in refusals.
        names: The primary-key field names, in key order.
    """

    model_name: str
    names: tuple[str, ...]

    def values_of(self, obj_id: Any) -> tuple[Any, ...]:
        """Return the key values *obj_id* names, one per key field.

        Raises:
            InvalidValue: If the key is composite and *obj_id* is not a tuple of
                one value per key field.
        """
        if len(self.names) == 1:
            return (obj_id,)
        if isinstance(obj_id, tuple) and len(obj_id) == len(self.names):
            return obj_id
        raise InvalidValue(
            f"{self.model_name} has the composite primary key ({', '.join(self.names)}); "
            f"pass a tuple of {len(self.names)} values in that order"
        )

    def values_in(self, row: Any) -> tuple[Any, ...]:
        """Return the key values *row* holds, ``None`` for a field it lacks."""
        return tuple(getattr(row, name, None) for name in self.names)

    def id_of(self, row: Any) -> Any:
        """Return the id of *row* in the form :meth:`values_of` accepts."""
        values = self.values_in(row)
        return values[0] if len(values) == 1 else values
