"""Compile a model's write rules and prepare records for store adapters."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum
from functools import partial
from itertools import chain
from types import MappingProxyType
from typing import Annotated, Any, Generic, cast
from uuid import uuid4

import msgspec

from loom.core.errors import BoundaryValidationError, InvalidUse, InvalidValue
from loom.core.model.class_store import stored_on_class
from loom.core.model.convert import to_column_value, to_struct
from loom.core.model.enums import StoreFill
from loom.core.model.inference import Annotation
from loom.core.model.introspection import ColumnFieldInfo, ModelDeclaration, ModelKeys
from loom.core.model.keys import DerivedKey, PrimaryKey
from loom.core.model.types import ColumnType
from loom.core.stores.repository.capabilities import OnConflict
from loom.core.stores.repository.mutation import MutationEvent
from loom.core.stores.repository.repository import OutputT
from loom.core.stores.uow.scope import InvocationScope

UTC_NOW = partial(datetime.now, UTC)
CLIENT_FILL_GENERATORS: Mapping[StoreFill, Callable[[], Any]] = MappingProxyType(
    {StoreFill.NOW: UTC_NOW, StoreFill.UUID4: uuid4}
)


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
    def columns(self) -> frozenset[str]:
        """Model columns written by value or by a store fill."""
        return frozenset(self.values.keys() | self.store_fills.keys())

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
        fixed = derived.fixed_fields - set(primary_key.names) if derived is not None else set()
        stamped = declaration.stamped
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
                if field.name in columns and field.name not in fixed and field.name not in stamped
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
            required=frozenset(name for name, info in columns.items() if info.required),
            patch_type=patch_type,
        )

    def mutation_tags(self, entity: str, row: Any, obj_id: Any) -> frozenset[str]:
        """Build cache dependency tags from the record's column values."""
        tags = {f"{entity}:list"}
        if obj_id is not None:
            tags.add(f"{entity}:id:{obj_id}")
        for name, info in self.columns.items():
            value = getattr(row, name, None)
            if value is None or value is msgspec.UNSET:
                continue
            if isinstance(value, Enum):
                value = value.value
            if info.is_json:
                with suppress(TypeError, ValueError):
                    value = to_column_value(value, json=True)
            tags.add(f"{entity}:{name}:{value}")
        return frozenset(tags)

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

    def refuse_read_only(self, command: msgspec.Struct | Mapping[str, Any]) -> None:
        """Refuse populated relation or projection fields on an input."""
        values = RecordLayout.command_values(command)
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

    def remove_identity_echo(self, values: dict[str, Any], obj_id: Any) -> None:
        """Remove matching key fields before validating the remaining patch."""
        key = self.primary_key
        try:
            identity = key.values_of(obj_id)
        except InvalidValue as exc:
            raise InvalidUse(str(exc)) from exc
        for name, expected in zip(key.names, identity, strict=True):
            if name not in values:
                continue
            supplied = RecordLayout.validation_input(values.pop(name))
            try:
                typed = msgspec.convert(supplied, type=self.columns[name].source.annotation)
            except msgspec.ValidationError:
                key.refuse_change(name)
            if typed != expected:
                key.refuse_change(name)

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
    """Each supported fill's client generator, or None for a destination fill."""

    fills: Mapping[StoreFill, Callable[[], Any] | None]
    key_fills: frozenset[StoreFill] | None = None

    def supports(self, fill: StoreFill, *, key: bool) -> bool:
        """Whether the destination can execute this fill for the column."""
        return fill in self.fills and (not key or self.key_fills is None or fill in self.key_fills)


class RecordWrites:
    """Prepare a model's writes for a store that supports the declared fills."""

    def __init__(self, model: type[msgspec.Struct], capabilities: WriteCapabilities) -> None:
        self.schema = WriteSchema.of(model)
        self.schema.primary_key.require_declared()
        self._capabilities = capabilities
        checked: set[tuple[str, StoreFill]] = set()
        for name, fill in chain(
            self.schema.creation_fills.items(), self.schema.update_fills.items()
        ):
            if (name, fill) in checked:
                continue
            checked.add((name, fill))
            if not capabilities.supports(fill, key=name in self.schema.primary_key.names):
                raise InvalidUse(f"{model.__name__}.{name}: the store cannot execute {fill}")
            if (generator := capabilities.fills[fill]) is not None:
                self._check_generated_value(name, fill, generator)

    def _check_generated_value(
        self, name: str, fill: StoreFill, generator: Callable[[], Any]
    ) -> None:
        """Refuse unsupported constraints and check a sample for type and width."""
        column = self.schema.columns[name]
        annotation = column.source.annotation
        field = f"{self.schema.model.__name__}.{name}"
        if fill in (StoreFill.UUID4, StoreFill.OBJECT_ID) and Annotation(annotation).mentions(
            lambda value: isinstance(value, msgspec.Meta) and value.pattern is not None
        ):
            raise InvalidUse(f"{field}: generated values cannot be guaranteed to match a pattern")
        column_type = column.column_type
        length = column_type.length if column_type is not None else None
        generated = generator()
        try:
            value = column.fill_value(fill, generated)
            msgspec.convert(value, type=annotation)
            if length is not None and isinstance(value, str):
                msgspec.convert(value, type=Annotated[str, msgspec.Meta(max_length=length)])
        except (msgspec.ValidationError, TypeError) as exc:
            raise InvalidUse(f"{field}: {fill} cannot satisfy the field") from exc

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
        values = schema.named_values(command)
        schema.remove_identity_echo(values, obj_id)
        if schema.derived is not None:
            schema.derived.refuse_change(values)
        for name in ModelDeclaration(schema.model).stamped & values.keys():
            del values[name]
        if not values:
            return RecordWrite(MappingProxyType({}), MappingProxyType({}))
        schema.refuse_nulls(values)
        try:
            partial = to_struct(schema.patch_type, RecordLayout.validation_input(values))
        except ValueError as exc:
            raise InvalidValue(str(exc)) from exc
        columns = {name: getattr(partial, name) for name in values}
        schema.check_offsets(columns)
        return RecordWrite(MappingProxyType(columns), schema.update_fills)

    def materialize(self, write: RecordWrite) -> RecordWrite:
        """Execute client fills, leaving destination fills to the adapter."""
        if not write.store_fills:
            return write
        values = dict(write.values)
        store_fills = {}
        now = None
        for name, fill in write.store_fills.items():
            generator = self._capabilities.fills[fill]
            if generator is None:
                store_fills[name] = fill
                continue
            if fill is StoreFill.OBJECT_ID:
                values[name] = generator()
                continue
            if fill is StoreFill.NOW:
                if now is None:
                    now = generator()
                generated = now
            else:
                generated = generator()
            values[name] = self.schema.columns[name].fill_value(fill, generated)
        return RecordWrite(MappingProxyType(values), MappingProxyType(store_fills))

    def record_mutation(
        self, op: str, rows: Sequence[msgspec.Struct], writes: Sequence[RecordWrite]
    ) -> None:
        """Record one event with the returned identities and decided columns."""
        schema = self.schema
        declaration = ModelDeclaration(schema.model)
        entity = (
            declaration.table_name
            if declaration.persistible_model is not None
            else schema.model.__name__.lower()
        )
        ids = tuple(schema.primary_key.id_of(row) for row in rows)
        InvocationScope.record_mutation(
            MutationEvent(
                entity=entity,
                op=op,
                ids=ids,
                changed_fields=frozenset().union(*(write.columns for write in writes)),
                tags=frozenset().union(
                    *(
                        schema.mutation_tags(entity, row, obj_id)
                        for row, obj_id in zip(rows, ids, strict=True)
                    )
                ),
            )
        )


class RecordCreation(ABC, Generic[OutputT]):
    """Create records through a store's bulk insert step."""

    _writes: RecordWrites

    async def create(self, data: msgspec.Struct | Mapping[str, Any]) -> OutputT:
        """Store one record, raising Conflict if the key already exists."""
        (created,) = await self.create_many((data,), on_conflict=OnConflict.ERROR)
        return created

    async def create_many(
        self,
        data: Sequence[msgspec.Struct | Mapping[str, Any]],
        *,
        on_conflict: OnConflict = OnConflict.ERROR,
    ) -> tuple[OutputT, ...]:
        """Prepare the entire batch and return the inserted records in input order.

        With ERROR an existing key raises Conflict. IGNORE omits records whose
        key is already stored.
        """
        writes = [self._writes.materialize(self._writes.creation(item)) for item in data]
        if not writes:
            return ()
        created = await self._insert(writes, on_conflict)
        if created:
            self._writes.record_mutation("create", created, writes)
        return created

    @abstractmethod
    async def _insert(
        self, writes: Sequence[RecordWrite], on_conflict: OnConflict
    ) -> tuple[OutputT, ...]:
        """Encode a prepared batch before I/O, then insert and return its stored rows."""


class RecordUpdate(ABC, Generic[OutputT]):
    """Patch records through a store's update step."""

    _writes: RecordWrites

    async def update(self, obj_id: Any, data: msgspec.Struct | Mapping[str, Any]) -> OutputT | None:
        """Return the record after applying the patch, or None if it is missing.

        An empty patch reads the record without performing a write.
        """
        write = self._writes.patch(obj_id, data)
        if write.is_empty:
            return await self.get_by_id(obj_id)
        updated = await self._apply(obj_id, self._writes.materialize(write))
        if updated is not None:
            self._writes.record_mutation("update", (updated,), (write,))
        return updated

    @abstractmethod
    async def get_by_id(self, obj_id: Any, profile: str = "default") -> OutputT | None:
        """Read a record by its primary key."""

    @abstractmethod
    async def _apply(self, obj_id: Any, write: RecordWrite) -> OutputT | None:
        """Apply the decided columns and return the stored row, or None if missing."""
