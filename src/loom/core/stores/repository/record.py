"""The values a struct persists when it is created, and the key it persists under."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, ClassVar

import msgspec

from loom.core.errors import InvalidUse, InvalidValue
from loom.core.model.enums import Cardinality, ServerDefault, ServerOnUpdate
from loom.core.model.inference import AnnotatedClass, Annotation
from loom.core.model.introspection import ModelDeclaration, ModelKeys
from loom.core.model.relation import Relation


class RecordLayout:
    """The fields of one struct type that can hold ``msgspec.UNSET``, and its tag.

    A layout is built once per struct type; :meth:`from_struct` returns the same
    object for the same type.
    """

    _layouts: ClassVar[dict[type[msgspec.Struct], RecordLayout]] = {}

    def __init__(self, struct_type: type[msgspec.Struct]) -> None:
        config = struct_type.__struct_config__
        self._tag = None if config.tag_field is None else (config.tag_field, config.tag)
        self._unsettable = tuple(
            field.name
            for field in msgspec.structs.fields(struct_type)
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


@dataclass(frozen=True, slots=True)
class RecordWrites:
    """Prepare a model's column writes and refuse values for its read-only relations."""

    model: type

    def creation_values(self, row: msgspec.Struct | Mapping[str, Any]) -> dict[str, Any]:
        """Drop omitted relation values and fill the derived id of a create struct.

        Raises:
            InvalidUse: A relation carries a value other than UNSET, None or an empty list.
        """
        values = (
            RecordLayout.from_struct(type(row)).to_values(row)
            if isinstance(row, msgspec.Struct)
            else dict(row)
        )
        for name, relation in ModelDeclaration(self.model).relations.items():
            value = values.pop(name, msgspec.UNSET)
            if value is msgspec.UNSET or value is None or (isinstance(value, list) and not value):
                continue
            raise self._relation_error(name, relation)
        return self.with_derived_key(values) if isinstance(row, msgspec.Struct) else values

    def refuse_relation_updates(self, row: msgspec.Struct | Mapping[str, Any]) -> None:
        """Refuse any relation key in the update before the adapter encodes the values."""
        tag = None
        if isinstance(row, msgspec.Struct):
            keys: Mapping[str, Any] = msgspec.structs.asdict(row)
            tag = type(row).__struct_config__.tag_field
        else:
            keys = row
        for name, relation in ModelDeclaration(self.model).relations.items():
            if name in keys or name == tag:
                raise self._relation_error(name, relation)

    def _relation_error(self, name: str, relation: Relation) -> InvalidUse:
        match relation.cardinality:
            case Cardinality.MANY_TO_ONE:
                route = self._foreign_key_route(relation.foreign_key)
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

    def _foreign_key_route(self, reference: str) -> str:
        if "." not in reference:
            return f"set `{reference}`"
        columns = [
            name
            for name, info in ModelDeclaration(self.model).column_fields.items()
            if (foreign_key := info.field.foreign_key) is not None
            and (
                foreign_key == reference
                or foreign_key.endswith(f".{reference}")
                or reference.endswith(f".{foreign_key}")
            )
        ]
        if len(columns) == 1:
            return f"set `{columns[0]}`"
        return f"set the foreign-key column referencing `{reference}`"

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
