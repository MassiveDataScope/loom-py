"""Compile a model's write rules and prepare records for store adapters."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import partial
from itertools import chain
from types import MappingProxyType
from typing import Any, cast
from uuid import UUID, uuid4

import msgspec

from loom.core.errors import BoundaryValidationError, InvalidUse, InvalidValue
from loom.core.model.class_store import stored_on_class
from loom.core.model.convert import to_struct
from loom.core.model.enums import StoreFill
from loom.core.model.inference import Annotation
from loom.core.model.introspection import ColumnFieldInfo, ModelDeclaration, ModelKeys
from loom.core.model.keys import DerivedKey, PrimaryKey
from loom.core.model.types import ColumnKind, ColumnType

UTC_NOW = partial(datetime.now, UTC)
_CLOCK_EXAMPLE = datetime(2000, 1, 1, tzinfo=UTC)
_UUID4_EXAMPLE = UUID("00000000-0000-4000-8000-000000000000")
_OBJECT_ID_EXAMPLE = "000000000000000000000000"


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


@dataclass(frozen=True, slots=True)
class RecordWrite:
    """The validated column values and declared fills of one operation."""

    values: Mapping[str, Any]
    store_fills: Mapping[str, StoreFill]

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
        update_fills = declaration.update_fills(model)
        stamped = frozenset(
            {name for name, fill in creation_fills.items() if fill is StoreFill.NOW}
            | update_fills.keys()
        )
        fixed = set(primary_key.names) | stamped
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
            update_fills=update_fills,
            stamped=stamped,
            required=frozenset(
                field.name
                for field in fields
                if field.name in columns
                and not columns[field.name].field.derived
                and (
                    field.default is msgspec.NODEFAULT
                    and field.default_factory is msgspec.NODEFAULT
                    or field.default is msgspec.UNSET
                    and (field.name in primary_key.names or not columns[field.name].field.nullable)
                )
            ),
            patch_type=patch_type,
        )

    def named_values(self, command: msgspec.Struct | Mapping[str, Any]) -> dict[str, Any]:
        """Read a named command and refuse populated read-only fields or unknown names."""
        values = RecordLayout.command_values(command)
        for name in self.read_only & values.keys():
            self._check_read_only(name, values.pop(name))
        unknown = values.keys() - self.columns.keys()
        if unknown:
            raise InvalidUse(
                f"{self.model.__name__}: unknown write fields: {sorted(map(repr, unknown))}"
            )
        return {name: value for name, value in values.items() if value is not msgspec.UNSET}

    def refuse_read_only(self, values: Mapping[str, Any]) -> None:
        """Refuse populated relation or projection fields on an input."""
        for name in self.read_only & values.keys():
            self._check_read_only(name, values[name])

    def _check_read_only(self, name: str, value: Any) -> None:
        if value is msgspec.UNSET or value is None or (isinstance(value, list) and not value):
            return
        raise InvalidUse(ModelDeclaration(self.model).read_only_message(name))

    @property
    def create_input_names(self) -> set[str]:
        """Return the columns exposed in a generated create command."""
        excluded = {
            name
            for name, fill in self.creation_fills.items()
            if fill is not StoreFill.UUID4 or name in self.primary_key.names
        }
        excluded.update(name for name, info in self.columns.items() if info.field.derived)
        return self.columns.keys() - excluded

    def require_columns(self, values: Mapping[str, Any], fills: Mapping[str, StoreFill]) -> None:
        """Refuse required columns supplied by neither the command nor a fill."""
        missing = self.required - values.keys() - fills.keys()
        if missing:
            raise InvalidValue(
                f"{self.model.__name__}: required columns missing: {', '.join(sorted(missing))}"
            )

    def refuse_nulls(self, columns: Mapping[str, Any]) -> None:
        """Report all null values supplied for non-nullable columns."""
        nulls = sorted(
            name for name, value in columns.items() if value is None and name in self.non_nullable
        )
        if nulls:
            raise InvalidValue(
                "; ".join(
                    f"{self.model.__name__}.{name}: expected a non-null value" for name in nulls
                )
            )

    def check_offsets(self, columns: Mapping[str, Any]) -> None:
        """Report every mismatched UTC offset on the supplied columns."""
        errors = [
            f"{self.model.__name__}.{name}: {refusal}"
            for name, value in columns.items()
            if (column_type := self.temporal.get(name)) is not None
            and (refusal := column_type.utc_offset_refusal(value)) is not None
        ]
        if errors:
            raise InvalidValue("; ".join(sorted(errors)))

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


@dataclass(frozen=True, slots=True)
class WriteCapabilities:
    """The fills a repository can execute and the client clock it uses.

    A missing clock delegates NOW to the destination. A sequence, when
    available, is also owned by the destination. An identity policy can
    restrict key fills independently of those supported by ordinary columns.
    """

    clock: Callable[[], datetime] | None = UTC_NOW
    sequence: bool = False
    object_id: Callable[[], Any] | None = None
    key_fills: frozenset[StoreFill] | None = None

    def supports(self, fill: StoreFill, *, key: bool) -> bool:
        """Whether the destination can execute this fill for the column."""
        if key and self.key_fills is not None and fill not in self.key_fills:
            return False
        match fill:
            case StoreFill.GENERATED_ID:
                return self.sequence
            case StoreFill.OBJECT_ID:
                return self.object_id is not None
            case StoreFill.NOW | StoreFill.UUID4:
                return True


class RecordWrites:
    """Prepare a model's writes for a store that supports the declared fills."""

    def __init__(self, model: type[msgspec.Struct], capabilities: WriteCapabilities) -> None:
        self.schema = WriteSchema.of(model)
        self.schema.primary_key.require_declared()
        self._capabilities = capabilities
        generated: dict[str, StoreFill] = {}
        for name, fill in chain(
            self.schema.creation_fills.items(), self.schema.update_fills.items()
        ):
            if not capabilities.supports(fill, key=name in self.schema.primary_key.names):
                raise InvalidUse(f"{model.__name__}.{name}: the store cannot execute {fill}")
            match fill:
                case StoreFill.UUID4 | StoreFill.OBJECT_ID:
                    generated[name] = fill
                case StoreFill.NOW if capabilities.clock is not None:
                    generated[name] = fill
        for field in msgspec.structs.fields(model):
            if (client_fill := generated.get(field.name)) is not None:
                self._check_generated_value(field, client_fill)

    def _check_generated_value(self, field: msgspec.structs.FieldInfo, fill: StoreFill) -> None:
        """Check the client fill's modeled type and constraints at repository construction."""
        column = self.schema.columns[field.name]
        sample: Any
        match fill:
            case StoreFill.NOW:
                sample = column.now_value(_CLOCK_EXAMPLE)
            case StoreFill.UUID4:
                sample = str(_UUID4_EXAMPLE) if column.python_type is str else _UUID4_EXAMPLE
            case StoreFill.OBJECT_ID:
                sample = _OBJECT_ID_EXAMPLE
            case _:
                return
        refusal = f"{self.schema.model.__name__}.{field.name}: {fill} cannot satisfy the field"
        column_type = column.column_type
        if (
            isinstance(sample, str)
            and column_type is not None
            and column_type.kind is ColumnKind.STRING
        ):
            length = column_type.args[0] if column_type.args else column_type.option("length")
            if length is not None and len(sample) > length:
                raise InvalidUse(refusal)
        annotation = Annotation(field.type)
        if annotation.mentions(
            lambda value: isinstance(value, msgspec.Meta) and value.pattern is not None
        ):
            raise InvalidUse(f"{refusal} with a pattern constraint")
        try:
            msgspec.convert(sample, type=field.type)
        except (msgspec.ValidationError, TypeError) as exc:
            raise InvalidUse(refusal) from exc

    def creation(self, command: msgspec.Struct | Mapping[str, Any]) -> RecordWrite:
        """Validate a creation with the full model and identify destination values."""
        schema = self.schema
        values = schema.named_values(command)
        fills = schema.prepare_creation(values)
        derived = schema.derived
        schema.refuse_nulls(values)
        schema.require_columns(values, fills)
        try:
            model = to_struct(schema.model, RecordLayout.validation_input(values))
            columns = {
                name: value
                for name in schema.columns
                if name not in fills and (value := getattr(model, name)) is not msgspec.UNSET
            }
            if derived is not None:
                derived.check_creation(values, columns)
        except (ValueError, BoundaryValidationError) as exc:
            raise InvalidValue(str(exc)) from exc

        schema.check_offsets(columns)
        return RecordWrite(MappingProxyType(columns), MappingProxyType(fills))

    def patch(self, obj_id: Any, command: msgspec.Struct | Mapping[str, Any]) -> RecordWrite:
        """Validate a column patch and reject changes to the record's identity."""
        schema = self.schema
        values = schema.primary_key.without_same_id(schema.named_values(command), obj_id)
        if schema.derived is not None:
            schema.derived.refuse_change(values)
        for name in schema.stamped & values.keys():
            del values[name]
        if not values:
            return RecordWrite(MappingProxyType({}), MappingProxyType({}))
        schema.refuse_nulls(values)
        try:
            partial = to_struct(schema.patch_type, RecordLayout.validation_input(values))
        except (ValueError, BoundaryValidationError) as exc:
            raise InvalidValue(str(exc)) from exc
        columns = {name: getattr(partial, name) for name in values}
        schema.check_offsets(columns)
        return RecordWrite(MappingProxyType(columns), schema.update_fills)

    def refuse_read_only(self, command: object) -> None:
        """Check named read-only fields before a custom creator receives its input."""
        if isinstance(command, (msgspec.Struct, Mapping)):
            self.schema.refuse_read_only(RecordLayout.command_values(command))

    def materialize(self, write: RecordWrite) -> Mapping[str, Any]:
        """Execute client fills, leaving destination fills to the adapter."""
        if not write.store_fills:
            return write.values
        values = dict(write.values)
        clock = self._capabilities.clock
        object_id = self._capabilities.object_id
        now = None
        for name, fill in write.store_fills.items():
            column = self.schema.columns[name]
            match fill:
                case StoreFill.NOW if clock is not None:
                    if now is None:
                        now = clock()
                    values[name] = column.now_value(now)
                case StoreFill.UUID4:
                    key = uuid4()
                    values[name] = str(key) if column.python_type is str else key
                case StoreFill.OBJECT_ID if object_id is not None:
                    values[name] = object_id()
        return values
