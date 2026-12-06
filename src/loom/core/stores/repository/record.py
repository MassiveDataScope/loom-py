"""Compile a model's write rules and prepare records for store adapters."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, time
from enum import StrEnum
from types import MappingProxyType
from typing import Any, ClassVar

import msgspec

from loom.core.errors import BoundaryValidationError, InvalidUse, InvalidValue
from loom.core.errors.codes import ErrorCode
from loom.core.model.convert import to_struct
from loom.core.model.enums import Cardinality, StoreFill
from loom.core.model.inference import AnnotatedClass, Annotation
from loom.core.model.introspection import ColumnFieldInfo, ModelDeclaration, ModelKeys
from loom.core.model.keys import DerivedKey
from loom.core.model.relation import Relation
from loom.core.model.types import ColumnKind


class RecordLayout:
    """The internal and encoded field names of one struct type."""

    _layouts: ClassVar[dict[type[msgspec.Struct], RecordLayout]] = {}

    def __init__(self, struct_type: type[msgspec.Struct]) -> None:
        self._config = struct_type.__struct_config__
        self._encoded = dict(
            zip(struct_type.__struct_fields__, struct_type.__struct_encode_fields__, strict=True)
        )

    @classmethod
    def from_struct(cls, struct_type: type[msgspec.Struct]) -> RecordLayout:
        """Return the layout of *struct_type*, building it on first use."""
        layout = cls._layouts.get(struct_type)
        if layout is None:
            layout = cls._layouts[struct_type] = cls(struct_type)
        return layout

    def to_values(self, row: msgspec.Struct) -> dict[str, Any]:
        """Read the present Python fields of a named command."""
        if self._config.array_like:
            raise InvalidUse("array-like structs cannot be write commands")
        return {
            name: value
            for name, value in msgspec.structs.asdict(row).items()
            if value is not msgspec.UNSET
        }

    def validation_values(self, row: msgspec.Struct) -> Any:
        """Expand a nested struct using its wire shape and all present fields."""
        raw = msgspec.structs.asdict(row)
        if self._config.array_like:
            encoded_items = [type(self).validation_input(value) for value in raw.values()]
            if self._config.tag is not None:
                encoded_items.insert(0, self._config.tag)
            while encoded_items and encoded_items[-1] is msgspec.UNSET:
                encoded_items.pop()
            return encoded_items
        encoded = {
            self._encoded[name]: type(self).validation_input(value)
            for name, value in raw.items()
            if value is not msgspec.UNSET
        }
        if self._config.tag_field is not None:
            encoded[self._config.tag_field] = self._config.tag
        return encoded

    @classmethod
    def validation_input(cls, value: Any) -> Any:
        """Expand nested structs so conversion validates their fields again."""
        if isinstance(value, msgspec.Struct):
            return cls.from_struct(type(value)).validation_values(value)
        if isinstance(value, Mapping):
            return {key: cls.validation_input(item) for key, item in value.items()}
        if isinstance(value, (list, tuple, set, frozenset)):
            return [cls.validation_input(item) for item in value]
        return value


class FixedReason(StrEnum):
    """Why a field is immutable in a patch."""

    PRIMARY_KEY = "primary key"
    DERIVED_KEY = "derived key"


@dataclass(frozen=True, slots=True)
class RecordWrite:
    """The validated column values and declared fills of one operation."""

    values: Mapping[str, Any]
    store_fills: Mapping[str, StoreFill]

    def __post_init__(self) -> None:
        object.__setattr__(self, "values", MappingProxyType(dict(self.values)))
        object.__setattr__(self, "store_fills", MappingProxyType(dict(self.store_fills)))

    @property
    def is_empty(self) -> bool:
        """Whether the operation has no writes to perform."""
        return not self.values and not self.store_fills


@dataclass(frozen=True, slots=True)
class RecordWrites:
    """Compile the decisions for one model in one store."""

    model: type[msgspec.Struct]
    generators: frozenset[StoreFill]
    _primary_key: PrimaryKey = field(init=False, repr=False)
    _columns: Mapping[str, ColumnFieldInfo] = field(init=False, repr=False)
    _read_only: Mapping[str, str] = field(init=False, repr=False)
    _fixed: Mapping[str, FixedReason] = field(init=False, repr=False)
    _creation_fills: Mapping[str, StoreFill] = field(init=False, repr=False)
    _update_fills: Mapping[str, StoreFill] = field(init=False, repr=False)
    _required: frozenset[str] = field(init=False, repr=False)
    _non_nullable: frozenset[str] = field(init=False, repr=False)
    _offsets: Mapping[str, bool] = field(init=False, repr=False)
    _partial: type[msgspec.Struct] = field(init=False, repr=False)
    _derived: DerivedKey | None = field(init=False, repr=False)

    def __post_init__(self) -> None:
        declaration = ModelDeclaration(self.model)
        columns = declaration.column_fields
        names = declaration.id_attributes
        derived = ModelKeys.derived_key(self.model)
        fixed = dict.fromkeys(names, FixedReason.PRIMARY_KEY)
        if derived is not None:
            fixed.update(
                dict.fromkeys(
                    (*derived.business_key.fields, *(item.name for item in derived.companions)),
                    FixedReason.DERIVED_KEY,
                )
            )
        read_only = {
            name: self._relation_refusal(name, relation)
            for name, relation in declaration.relations.items()
        }
        read_only.update(
            {name: f"{self.model.__name__}.{name} is read-only" for name in declaration.projections}
        )
        creation = {
            name: fill
            for name, info in columns.items()
            if (fill := info.field.fill_on_create) is not None
        }
        update = {
            name: fill
            for name, info in columns.items()
            if (fill := info.field.fill_on_update) is not None
        }
        for name, fill in creation.items():
            if fill is StoreFill.GENERATED_ID and name not in names:
                raise InvalidUse(
                    f"{self.model.__name__}.{name}: autoincrement requires a primary key"
                )
            if fill is StoreFill.OBJECT_ID and (
                names != (name,) or columns[name].python_type is not str
            ):
                raise InvalidUse(
                    f"{self.model.__name__}.{name}: OBJECT_ID requires a str primary key"
                )
        for name, fill in (*creation.items(), *update.items()):
            if fill not in self.generators:
                raise InvalidUse(f"{self.model.__name__}.{name}: the store cannot execute {fill}")
        fields = msgspec.structs.fields(self.model)
        partial = msgspec.defstruct(
            f"{self.model.__name__}Patch",
            [
                (
                    info.name,
                    info.type | msgspec.UnsetType,
                    msgspec.field(name=info.encode_name, default=msgspec.UNSET),
                )
                for info in fields
                if info.name in columns and info.name not in fixed and info.name not in update
            ],
            kw_only=True,
        )
        object.__setattr__(self, "_primary_key", PrimaryKey(self.model.__name__, names))
        object.__setattr__(self, "_columns", columns)
        object.__setattr__(self, "_read_only", MappingProxyType(read_only))
        object.__setattr__(self, "_fixed", MappingProxyType(fixed))
        object.__setattr__(self, "_creation_fills", MappingProxyType(creation))
        object.__setattr__(self, "_update_fills", MappingProxyType(update))
        object.__setattr__(
            self,
            "_required",
            frozenset(
                info.name
                for info in fields
                if info.name in columns
                and info.default is msgspec.UNSET
                and not columns[info.name].field.nullable
            ),
        )
        object.__setattr__(
            self,
            "_non_nullable",
            frozenset(
                name for name, info in columns.items() if not info.field.nullable or name in names
            ),
        )
        object.__setattr__(
            self,
            "_offsets",
            MappingProxyType(
                {
                    name: bool(info.column_type.option("timezone"))
                    for name, info in columns.items()
                    if info.column_type is not None
                    and info.kind in (ColumnKind.TIME, ColumnKind.DATETIME)
                }
            ),
        )
        object.__setattr__(self, "_partial", partial)
        object.__setattr__(self, "_derived", derived)

    def creation(self, command: msgspec.Struct | Mapping[str, Any]) -> RecordWrite:
        """Validate a creation with the full model and identify destination values."""
        values = self._input(command)
        fills = {
            name: fill
            for name, fill in self._creation_fills.items()
            if fill is StoreFill.NOW
            or name not in values
            or (name in self._primary_key.names and values[name] is None)
        }
        for name in fills:
            values.pop(name, None)
        if self._derived is not None and values.get(self._derived.field) is None:
            values.pop(self._derived.field, None)
        try:
            model = to_struct(
                self.model,
                {name: RecordLayout.validation_input(value) for name, value in values.items()},
            )
            columns = {
                name: getattr(model, name)
                for name in self._columns
                if name not in fills and getattr(model, name) is not msgspec.UNSET
            }
            if self._derived is not None:
                self._derived.complete(columns)
        except (ValueError, BoundaryValidationError) as exc:
            raise InvalidValue(str(exc)) from exc

        missing = (self._required | set(self._primary_key.names)) - columns.keys() - fills.keys()
        if missing:
            raise InvalidValue(
                f"{self.model.__name__}: required columns missing: {', '.join(sorted(missing))}"
            )
        self._validate_columns(columns)
        return RecordWrite(columns, fills)

    def patch(self, obj_id: Any, command: msgspec.Struct | Mapping[str, Any]) -> RecordWrite:
        """Validate a column patch and reject changes to the record's identity."""
        values = self._input(command)
        try:
            identity = self._primary_key.values_of(obj_id)
        except InvalidValue as exc:
            raise InvalidUse(str(exc)) from exc
        keys = dict(zip(self._primary_key.names, identity, strict=True))
        for name in self._fixed.keys() & values.keys():
            reason = self._fixed[name]
            if reason is FixedReason.PRIMARY_KEY and values[name] == keys[name]:
                del values[name]
            else:
                raise InvalidUse(f"{self.model.__name__}.{name}: cannot change {reason}")
        for name in self._update_fills:
            values.pop(name, None)
        try:
            partial = to_struct(
                self._partial,
                {name: RecordLayout.validation_input(value) for name, value in values.items()},
            )
        except (ValueError, BoundaryValidationError) as exc:
            raise InvalidValue(str(exc)) from exc
        columns = {name: getattr(partial, name) for name in values}
        self._validate_columns(columns)
        return RecordWrite(columns, self._update_fills if columns else {})

    def plain_input(self, command: object) -> dict[str, Any]:
        """Read model attributes from the in-memory single-create payload."""
        return {
            name: getattr(command, name, msgspec.UNSET)
            for name in (*self._columns, *self._read_only)
        }

    def creator_input(self, command: msgspec.Struct | Mapping[str, Any]) -> dict[str, Any]:
        """Read a named command and check shape before an optional creator runs."""
        if isinstance(command, msgspec.Struct):
            values = RecordLayout.from_struct(type(command)).to_values(command)
        elif isinstance(command, Mapping):
            values = dict(command)
        else:
            raise InvalidUse("write commands must be named structs or mappings")
        self._remove_read_only(values)
        return values

    def _input(self, command: msgspec.Struct | Mapping[str, Any]) -> dict[str, Any]:
        values = self.creator_input(command)
        unknown = values.keys() - self._columns.keys()
        if unknown:
            raise InvalidUse(
                f"{self.model.__name__}: unknown write fields: {sorted(map(repr, unknown))}"
            )
        return {name: value for name, value in values.items() if value is not msgspec.UNSET}

    def _remove_read_only(self, values: dict[str, Any]) -> None:
        for name in self._read_only.keys() & values.keys():
            value = values.pop(name)
            if (
                value is not msgspec.UNSET
                and value is not None
                and not (isinstance(value, list) and not value)
            ):
                raise InvalidUse(self._read_only[name])

    def _validate_columns(self, values: Mapping[str, Any]) -> None:
        time_errors = []
        for name, value in values.items():
            if value is None and name in self._non_nullable:
                raise InvalidValue(f"{self.model.__name__}.{name}: expected a non-null value")
            if (
                name not in self._offsets
                or not isinstance(value, (datetime, time))
                or (value.utcoffset() is not None) == self._offsets[name]
            ):
                continue
            if isinstance(value, datetime):
                offset = "with" if self._offsets[name] else "without"
                raise InvalidValue(
                    f"{self.model.__name__}.{name}: expected a value {offset} a UTC offset"
                )
            action = "must" if self._offsets[name] else "must not"
            time_errors.append((name, f"time {action} carry a UTC offset"))
        if time_errors:
            violations = tuple(sorted(time_errors))
            message = "; ".join(f"{name}: {reason}" for name, reason in violations)
            raise BoundaryValidationError(message, violations, code=ErrorCode.BOUNDARY_VALIDATION)

    def _relation_refusal(self, name: str, relation: Relation) -> str:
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
        return f"{self.model.__name__}.{name} is read-only; {route}"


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
