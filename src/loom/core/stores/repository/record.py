"""Compile a model's write rules and prepare records for store adapters."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, ClassVar, cast

import msgspec

from loom.core.errors import BoundaryValidationError, InvalidUse, InvalidValue
from loom.core.model.class_store import stored_on_class
from loom.core.model.convert import to_struct
from loom.core.model.enums import Cardinality, StoreFill
from loom.core.model.inference import AnnotatedClass, Annotation
from loom.core.model.introspection import ColumnFieldInfo, ModelDeclaration, ModelKeys
from loom.core.model.keys import DerivedKey, PrimaryKey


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

    @classmethod
    def command_values(cls, command: msgspec.Struct | Mapping[str, Any]) -> dict[str, Any]:
        """Read Python names from a struct or mapping supplied as a write command."""
        if isinstance(command, msgspec.Struct):
            return cls.from_struct(type(command)).to_values(command)
        if isinstance(command, Mapping):
            return dict(command)
        raise InvalidUse("write commands must be named structs or mappings")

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
class WriteSchema:
    """The write metadata and partial struct compiled once per model."""

    model: type[msgspec.Struct]
    columns: Mapping[str, ColumnFieldInfo]
    primary_key: PrimaryKey
    derived: DerivedKey | None
    read_only: frozenset[str]
    creation_fills: Mapping[str, StoreFill]
    update_fills: Mapping[str, StoreFill]
    required: frozenset[str]
    patch_type: type[msgspec.Struct]

    @staticmethod
    @stored_on_class("__loom_write_schema__")
    def of(model: type) -> WriteSchema:
        """Compile the model's write schema and reuse it across repositories."""
        model = cast("type[msgspec.Struct]", model)
        declaration = ModelDeclaration(model)
        columns = declaration.column_fields
        primary_key = declaration.primary_key
        derived = ModelKeys.derived_key(model)
        creation_fills = {
            name: fill
            for name, info in columns.items()
            if (fill := info.field.fill_on_create) is not None
        }
        update_fills = {
            name: fill
            for name, info in columns.items()
            if (fill := info.field.fill_on_update) is not None
        }
        fixed = set(primary_key.names) | update_fills.keys()
        if derived is not None:
            fixed.update(derived.fixed_fields)
        fields = msgspec.structs.fields(model)
        patch_type = msgspec.defstruct(
            f"{model.__name__}Patch",
            [
                (
                    field.name,
                    field.type | msgspec.UnsetType,
                    msgspec.field(name=field.encode_name, default=msgspec.UNSET),
                )
                for field in fields
                if field.name in columns and field.name not in fixed
            ],
            kw_only=True,
        )
        return WriteSchema(
            model=model,
            columns=MappingProxyType(columns),
            primary_key=primary_key,
            derived=derived,
            read_only=frozenset(declaration.relations.keys() | declaration.projections.keys()),
            creation_fills=MappingProxyType(creation_fills),
            update_fills=MappingProxyType(update_fills),
            required=frozenset(
                field.name
                for field in fields
                if field.name in columns
                and field.default is msgspec.UNSET
                and not columns[field.name].field.nullable
            ),
            patch_type=patch_type,
        )

    def named_values(self, command: msgspec.Struct | Mapping[str, Any]) -> dict[str, Any]:
        """Read a named command and refuse populated read-only fields or unknown names."""
        values = RecordLayout.command_values(command)
        for name in self.read_only & values.keys():
            value = values.pop(name)
            if (
                value is not msgspec.UNSET
                and value is not None
                and not (isinstance(value, list) and not value)
            ):
                raise InvalidUse(self._read_only_message(name))
        unknown = values.keys() - self.columns.keys()
        if unknown:
            raise InvalidUse(
                f"{self.model.__name__}: unknown write fields: {sorted(map(repr, unknown))}"
            )
        return {name: value for name, value in values.items() if value is not msgspec.UNSET}

    def check(self, columns: Mapping[str, Any]) -> None:
        """Refuse nulls on non-nullable columns and report every mismatched UTC offset."""
        offset_errors = []
        for name, value in columns.items():
            info = self.columns[name]
            if value is None and not info.field.nullable:
                raise InvalidValue(f"{self.model.__name__}.{name}: expected a non-null value")
            takes_offset = info.takes_utc_offset
            if ColumnFieldInfo.has_wrong_utc_offset(value, takes_offset):
                offset = "with" if takes_offset else "without"
                offset_errors.append(
                    f"{self.model.__name__}.{name}: expected a value {offset} a UTC offset"
                )
        if offset_errors:
            raise InvalidValue("; ".join(sorted(offset_errors)))

    def _read_only_message(self, name: str) -> str:
        prefix = f"{self.model.__name__}.{name} is read-only"
        relation = ModelDeclaration(self.model).relations.get(name)
        if relation is None:
            return prefix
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
        return f"{prefix}; {route}"


class RecordWrites:
    """Prepare a model's writes for a store that supports the declared fills."""

    def __init__(self, model: type[msgspec.Struct], generators: frozenset[StoreFill]) -> None:
        self._schema = WriteSchema.of(model)
        self._schema.primary_key.require_declared()
        for fills in (self._schema.creation_fills, self._schema.update_fills):
            for name, fill in fills.items():
                if fill not in generators:
                    raise InvalidUse(f"{model.__name__}.{name}: the store cannot execute {fill}")

    def creation(self, command: msgspec.Struct | Mapping[str, Any]) -> RecordWrite:
        """Validate a creation with the full model and identify destination values."""
        schema = self._schema
        values = schema.named_values(command)
        fills = {
            name: fill
            for name, fill in schema.creation_fills.items()
            if fill is StoreFill.NOW
            or name not in values
            or (name in schema.primary_key.names and values[name] is None)
        }
        for name in fills:
            values.pop(name, None)
        derived = schema.derived
        if derived is not None and values.get(derived.field) is None:
            values.pop(derived.field, None)
        try:
            model = to_struct(schema.model, RecordLayout.validation_input(values))
            columns = {
                name: value
                for name in schema.columns
                if name not in fills and (value := getattr(model, name)) is not msgspec.UNSET
            }
            if derived is not None:
                derived.complete(columns)
        except (ValueError, BoundaryValidationError) as exc:
            raise InvalidValue(str(exc)) from exc

        missing = (schema.required | set(schema.primary_key.names)) - columns.keys() - fills.keys()
        if missing:
            raise InvalidValue(
                f"{schema.model.__name__}: required columns missing: {', '.join(sorted(missing))}"
            )
        schema.check(columns)
        return RecordWrite(columns, fills)

    def patch(self, obj_id: Any, command: msgspec.Struct | Mapping[str, Any]) -> RecordWrite:
        """Validate a column patch and reject changes to the record's identity."""
        schema = self._schema
        values = schema.primary_key.without_same_id(schema.named_values(command), obj_id)
        if schema.derived is not None:
            schema.derived.refuse_change(values)
        for name in schema.update_fills:
            values.pop(name, None)
        try:
            partial = to_struct(schema.patch_type, RecordLayout.validation_input(values))
        except (ValueError, BoundaryValidationError) as exc:
            raise InvalidValue(str(exc)) from exc
        columns = {name: getattr(partial, name) for name in values}
        schema.check(columns)
        return RecordWrite(columns, schema.update_fills if columns else {})
