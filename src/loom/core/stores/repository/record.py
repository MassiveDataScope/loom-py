"""Compile a model's write rules and prepare records for store adapters."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from datetime import datetime
from itertools import chain
from types import MappingProxyType
from typing import Any, cast

import msgspec

from loom.core.errors import BoundaryValidationError, InvalidUse, InvalidValue
from loom.core.model.class_store import stored_on_class
from loom.core.model.convert import to_struct
from loom.core.model.enums import StoreFill
from loom.core.model.introspection import ColumnFieldInfo, ModelDeclaration, ModelKeys
from loom.core.model.keys import DerivedKey, PrimaryKey
from loom.core.model.types import ColumnType


class RecordLayout:
    """The internal and encoded field names of one struct type."""

    def __init__(self, struct_type: type[msgspec.Struct]) -> None:
        self._config = struct_type.__struct_config__
        self._encoded = dict(
            zip(struct_type.__struct_fields__, struct_type.__struct_encode_fields__, strict=True)
        )

    @staticmethod
    @stored_on_class("__loom_record_layout__")
    def from_struct(struct_type: type) -> RecordLayout:
        """Return the layout of *struct_type*, building it on first use."""
        return RecordLayout(cast("type[msgspec.Struct]", struct_type))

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
            for name in self._encoded
            if (value := getattr(row, name)) is not msgspec.UNSET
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


@dataclass(frozen=True, slots=True, init=False)
class RecordWrite:
    """The validated column values and declared fills of one operation."""

    values: Mapping[str, Any]
    store_fills: Mapping[str, StoreFill]
    _schema: WriteSchema = dataclass_field(repr=False, compare=False)

    @classmethod
    def _from_owned(
        cls, values: dict[str, Any], fills: Mapping[str, StoreFill], schema: WriteSchema
    ) -> RecordWrite:
        write = object.__new__(cls)
        object.__setattr__(write, "values", MappingProxyType(values))
        object.__setattr__(
            write, "store_fills", MappingProxyType(fills) if isinstance(fills, dict) else fills
        )
        object.__setattr__(write, "_schema", schema)
        return write

    @property
    def is_empty(self) -> bool:
        """Whether the operation has no writes to perform."""
        return not self.values and not self.store_fills

    def materialize(
        self, clock: Callable[[], datetime], generators: Mapping[StoreFill, Callable[[], Any]]
    ) -> dict[str, Any]:
        """Execute the declared client fills and return model-level column values."""
        values = dict(self.values)
        now = None
        for name, fill in self.store_fills.items():
            column = self._schema.columns[name]
            value: Any
            if fill is StoreFill.NOW:
                if now is None:
                    now = clock()
                column_type = column.column_type
                value = (
                    now.replace(tzinfo=None)
                    if column_type is not None and column_type.takes_utc_offset is False
                    else now
                )
            else:
                value = generators[fill]()
                if fill in (StoreFill.UUID4, StoreFill.OBJECT_ID) and column.python_type is str:
                    value = str(value)
            values[name] = value
        return values


@dataclass(frozen=True, slots=True)
class WriteSchema:
    """The write metadata and partial struct compiled once per model."""

    model: type[msgspec.Struct]
    columns: Mapping[str, ColumnFieldInfo]
    primary_key: PrimaryKey
    derived: DerivedKey | None
    read_only: Mapping[str, Any]
    non_nullable: frozenset[str]
    temporal: Mapping[str, ColumnType]
    creation_fills: Mapping[str, StoreFill]
    update_fills: Mapping[str, StoreFill]
    stamped: frozenset[str]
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
        creation_fills = declaration.creation_fills(model)
        update_fills = {
            name: fill
            for name, info in columns.items()
            if (fill := info.field.fill_on_update) is not None
        }
        stamped = frozenset(
            {name for name, fill in creation_fills.items() if fill is StoreFill.NOW}
            | update_fills.keys()
        )
        fixed = set(primary_key.names) | stamped
        if derived is not None:
            fixed.update(derived.fixed_fields)
        fields = msgspec.structs.fields(model)
        read_only = {
            name: field.default
            for name, field in (declaration.relations | declaration.projections).items()
        }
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
            read_only=MappingProxyType(read_only),
            non_nullable=frozenset(
                name for name, info in columns.items() if not info.field.nullable
            ),
            temporal=MappingProxyType(
                {
                    name: column_type
                    for name, info in columns.items()
                    if (column_type := info.column_type) is not None
                    and column_type.takes_utc_offset is not None
                }
            ),
            creation_fills=creation_fills,
            update_fills=MappingProxyType(update_fills),
            stamped=stamped,
            required=frozenset(
                field.name
                for field in fields
                if field.name in columns
                and field.default is msgspec.UNSET
                and not columns[field.name].field.nullable
            )
            | frozenset(primary_key.names),
            patch_type=patch_type,
        )

    def named_values(self, command: msgspec.Struct | Mapping[str, Any]) -> dict[str, Any]:
        """Read a named command and refuse populated read-only fields or unknown names."""
        values = RecordLayout.command_values(command)
        self.refuse_read_only(values)
        for name in self.read_only.keys() & values.keys():
            del values[name]
        unknown = values.keys() - self.columns.keys()
        if unknown:
            raise InvalidUse(
                f"{self.model.__name__}: unknown write fields: {sorted(map(repr, unknown))}"
            )
        if isinstance(command, Mapping):
            return {name: value for name, value in values.items() if value is not msgspec.UNSET}
        return values

    def refuse_read_only(self, values: Mapping[str, Any]) -> None:
        """Refuse a read-only field whose value differs from its declared default."""
        for name in self.read_only.keys() & values.keys():
            value = values[name]
            if value is not msgspec.UNSET and value != self.read_only[name]:
                raise InvalidUse(ModelDeclaration(self.model).read_only_message(name))

    @property
    def create_input_names(self) -> set[str]:
        """Return the columns exposed in a generated create command."""
        excluded = set(self.primary_key.names) | self.creation_fills.keys()
        if self.derived is not None:
            excluded.update(field.name for field in self.derived.companions)
        return self.columns.keys() - excluded

    def check(self, columns: Mapping[str, Any]) -> None:
        """Refuse nulls on non-nullable columns and report every mismatched UTC offset."""
        nulls = {name for name in self.non_nullable if columns.get(name, msgspec.UNSET) is None}
        if nulls:
            name = next(name for name in columns if name in nulls)
            raise InvalidValue(f"{self.model.__name__}.{name}: expected a non-null value")
        offset_errors = [
            f"{self.model.__name__}.{name}: {refusal}"
            for name, column_type in self.temporal.items()
            if (refusal := column_type.utc_offset_refusal(columns.get(name))) is not None
        ]
        if offset_errors:
            raise InvalidValue("; ".join(sorted(offset_errors)))

    def prepare_creation(self, values: dict[str, Any]) -> dict[str, StoreFill]:
        """Remove omitted identities and selected store values, returning the selected fills."""
        for name in self.primary_key.names:
            if values.get(name) is None and (
                name in self.creation_fills
                or (self.derived is not None and name == self.derived.field)
            ):
                values.pop(name, None)
        fills = {
            name: fill
            for name, fill in self.creation_fills.items()
            if fill is StoreFill.NOW or name not in values
        }
        for name in fills:
            values.pop(name, None)
        return fills


class RecordWrites:
    """Prepare a model's writes for a store that supports the declared fills."""

    def __init__(
        self,
        model: type[msgspec.Struct],
        generators: frozenset[StoreFill],
        *,
        key_generators: frozenset[StoreFill] | None = None,
    ) -> None:
        self._schema = WriteSchema.of(model)
        self._schema.primary_key.require_declared()
        for name, fill in chain(
            self._schema.creation_fills.items(), self._schema.update_fills.items()
        ):
            supported = generators
            if key_generators is not None and name in self._schema.primary_key.names:
                supported = key_generators
            if fill not in supported:
                raise InvalidUse(f"{model.__name__}.{name}: the store cannot execute {fill}")

    def creation(self, command: msgspec.Struct | Mapping[str, Any]) -> RecordWrite:
        """Validate a creation with the full model and identify destination values."""
        schema = self._schema
        values = schema.named_values(command)
        fills = schema.prepare_creation(values)
        derived = schema.derived
        try:
            model = to_struct(schema.model, RecordLayout.validation_input(values))
            columns = {
                name: value
                for name in schema.columns
                if name not in fills and (value := getattr(model, name)) is not msgspec.UNSET
            }
            if derived is not None:
                derived.check(columns)
        except (ValueError, BoundaryValidationError) as exc:
            raise InvalidValue(str(exc)) from exc

        missing = schema.required - columns.keys() - fills.keys()
        if missing:
            raise InvalidValue(
                f"{schema.model.__name__}: required columns missing: {', '.join(sorted(missing))}"
            )
        schema.check(columns)
        return RecordWrite._from_owned(columns, fills, schema)

    def patch(self, obj_id: Any, command: msgspec.Struct | Mapping[str, Any]) -> RecordWrite:
        """Validate a column patch and reject changes to the record's identity."""
        schema = self._schema
        values = schema.primary_key.without_same_id(schema.named_values(command), obj_id)
        if schema.derived is not None:
            schema.derived.refuse_change(values)
        for name in schema.stamped:
            values.pop(name, None)
        try:
            partial = to_struct(schema.patch_type, RecordLayout.validation_input(values))
        except (ValueError, BoundaryValidationError) as exc:
            raise InvalidValue(str(exc)) from exc
        columns = {name: getattr(partial, name) for name in values}
        schema.check(columns)
        return RecordWrite._from_owned(columns, schema.update_fills if columns else {}, schema)
