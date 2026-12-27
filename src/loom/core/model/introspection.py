from __future__ import annotations

import re
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from datetime import date, datetime, time
from enum import StrEnum
from types import MappingProxyType
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Final,
    TypeAliasType,
    cast,
    get_args,
    get_origin,
    get_type_hints,
)

import msgspec

from loom.core.errors import InvalidType, InvalidValue
from loom.core.model.class_store import stored_on_class
from loom.core.model.enums import Cardinality, StoreFill
from loom.core.model.field import Field
from loom.core.model.inference import (
    UNRESOLVED_ANNOTATION_ERRORS,
    AnnotatedClass,
    Annotation,
    FieldDeclaration,
    FieldSource,
    ResolvedField,
)
from loom.core.model.keys import (
    BusinessKey,
    DerivedField,
    DerivedKey,
    KeyMismatch,
    PrimaryKey,
    is_canonical_type,
)
from loom.core.model.partition import RangePartition
from loom.core.model.privilege import Privilege
from loom.core.model.projection import Projection
from loom.core.model.relation import Relation
from loom.core.model.scoped import ScopeColumn
from loom.core.model.types import ColumnKind, ColumnType
from loom.core.schema_names import sql_identifier
from loom.core.store_key import DEFAULT_STORE, StoreKey, store_key

if TYPE_CHECKING:
    from loom.core.model.base import BaseModel
    from loom.core.projection.loaders import ProjectionDescriptor


_RETIRED_ATTRIBUTE: Final = "__database__"


_CAMEL_BOUNDARY = re.compile(r"(?<!^)(?=[A-Z])")
_ENTITY_KEY_CACHE: dict[type[Any], str] = {}


class PartialKind(StrEnum):
    """The kind of a partial index, valued by the model attribute that declares it."""

    UNIQUE = "__partial_unique__"
    NON_UNIQUE = "__partial_indexes__"

    @property
    def is_unique(self) -> bool:
        """Whether the index refuses two matching rows with the same columns."""
        return self is PartialKind.UNIQUE

    @property
    def name_prefix(self) -> str:
        """The prefix of the index name: ``uq`` for a unique index, else ``ix``."""
        return "uq" if self.is_unique else "ix"


@dataclass(frozen=True, slots=True)
class PartialIndex:
    """An index over ``columns`` restricted to the rows matching ``where``."""

    rule: str
    columns: tuple[str, ...]
    where: str
    kind: PartialKind

    def name_in(self, table: str) -> str:
        """The index name on *table*: ``<prefix>_<table>_<rule>``."""
        return f"{self.kind.name_prefix}_{table}_{self.rule}"


@dataclass(frozen=True, slots=True)
class ColumnFieldInfo:
    """Resolved metadata for a single column field.

    ``resolved`` carries how the column type was settled; ``column_type`` is
    ``None`` while the field is undeclared. ``derives_in_annotation`` is whether
    its ``Annotated`` metadata declares ``derived=``; it records where the field
    was declared, so it takes no part in equality, hashing or ``repr``.
    """

    python_type: type
    resolved: ResolvedField
    field: Field
    source: FieldSource = dataclass_field(compare=False, repr=False)
    derives_in_annotation: bool = dataclass_field(default=False, compare=False, repr=False)

    @classmethod
    def from_source(
        cls, annotated: AnnotatedClass, source: FieldSource, declaration: FieldDeclaration
    ) -> ColumnFieldInfo:
        """The column info of *source*, a field of *annotated*, its ``Field`` completed."""
        resolved = annotated.resolve_field(source, declaration)
        annotation = Annotation(source.annotation)
        return cls(
            python_type=annotation.origin_type,
            resolved=resolved,
            field=declaration.field.with_struct_default(source.default).with_inferred_nullability(
                resolved.nullable
            ),
            derives_in_annotation=declaration.derives_in_annotation,
            source=source,
        )

    @property
    def column_type(self) -> ColumnType | None:
        """The column type, ``None`` when none could be settled."""
        return self.resolved.column_type

    @property
    def required(self) -> bool:
        """Whether the command must supply this field unless a fill supplies it."""
        source = self.source
        return not self.field.derived and (
            source.default is msgspec.NODEFAULT
            and source.default_factory is msgspec.NODEFAULT
            or source.default is msgspec.UNSET
            and (self.field.primary_key or not self.field.nullable)
        )

    def fill_value(self, fill: StoreFill, generated: Any) -> Any:
        """Represent a client-generated value in this field's declared Python type."""
        if fill is StoreFill.NOW:
            return self.now_value(generated)
        return str(generated) if self.python_type is str else generated

    def now_value(self, now: datetime) -> datetime | date | time:
        """Represent one clock instant using this temporal field's declaration."""
        column_type = self.column_type
        takes_offset = column_type.takes_utc_offset if column_type is not None else None
        if self.python_type is date:
            return now.date()
        if self.python_type is time:
            return now.timetz() if takes_offset else now.time()
        return now.replace(tzinfo=None) if takes_offset is False else now

    @property
    def is_json(self) -> bool:
        """Whether the column holds a JSON document or a list of items."""
        return self.kind in _JSON_KINDS

    @property
    def is_scalar(self) -> bool:
        """Whether the declared column stores a scalar value."""
        return self.kind not in _NON_SCALAR_KINDS

    @property
    def kind(self) -> ColumnKind | None:
        """The kind of the column type, ``None`` when none could be settled."""
        column_type = self.resolved.column_type
        return None if column_type is None else column_type.kind


_JSON_KINDS: frozenset[ColumnKind] = frozenset(kind for kind in ColumnKind if kind.is_json)
_NON_SCALAR_KINDS: frozenset[ColumnKind | None] = frozenset(
    {
        None,
        ColumnKind.ENCRYPTED_TEXT,
        ColumnKind.POSTGRES_TSVECTOR,
        ColumnKind.POSTGRES_ARRAY,
        *_JSON_KINDS,
    }
)


_SCOPE_NAME = re.compile(r"^[a-z_][a-z0-9_]*$")
_GROUPS = frozenset({"readers", "writers"})


@dataclass(frozen=True, slots=True)
class ModelKeys:
    """The columns that identify a duplicate row of a model, and which of them the store fills.

    ``conflict`` is the business key, else the primary key; an undeclared key gives
    the primary key, and a model without one gives ``()``. ``store_filled`` are the
    conflict-key columns a frame cannot supply: a business key always comes from the
    frame, so it gives ``{}``, while a primary key comes from the store when it is
    autoincrement or filled by a server default.
    """

    conflict: tuple[str, ...]
    store_filled: Mapping[str, StoreFill]

    @property
    def frame_supplied(self) -> tuple[str, ...]:
        """The conflict key when a frame can supply it, else ``()``."""
        return () if self.store_filled else self.conflict

    @staticmethod
    @stored_on_class("__loom_model_keys__")
    def of(model: type) -> ModelKeys:
        """The keys of *model*, derived once from its declared columns."""
        key = ModelKeys.business_key(model)
        declaration = ModelDeclaration(model)
        if key is not None:
            return ModelKeys(key.fields, {})
        conflict = declaration.primary_key.names
        fills = declaration.creation_fills(model)
        return ModelKeys(conflict, {name: fills[name] for name in conflict if name in fills})

    @staticmethod
    @stored_on_class("__loom_business_key__")
    def business_key(model: type) -> BusinessKey | None:
        """The business key declared with ``__business_key__``, checked against the columns once.

        Raises:
            InvalidType: If the declaration is not a ``BusinessKey``.
            InvalidValue: If it names an unknown or nullable field, or one whose
                type has no canonical form.
            ConfigError: If it names a field the store fills.
        """
        return ModelDeclaration(model).read_business_key()

    @staticmethod
    def require_hashed_business_key(model: type, *, backend: str) -> None:
        """Require a derived primary key when a backend enforces only primary-key uniqueness."""
        from loom.core.config.errors import ConfigError

        if ModelKeys.business_key(model) is not None and ModelKeys.derived_key(model) is None:
            raise ConfigError(
                f"{model.__qualname__} declares a business key, but {backend} only enforces "
                "its primary key; derive the key with ColumnField(primary_key=True, "
                "derived=KeyHash...)"
            )

    @staticmethod
    @stored_on_class("__loom_derived_key__")
    def derived_key(model: type) -> DerivedKey | None:
        """The primary key a model derives from its business key, or ``None`` when it derives none.

        ``derived=`` goes on the single primary-key field and, with the same
        business key, on any other ``str`` field. Checks the declared business key
        too, as :meth:`business_key` does, and builds the key's readers once
        per model.

        Raises:
            InvalidType: If a derived field is not a string or declares an update fill.
            InvalidValue: If ``derived=`` is declared in ``Annotated``,
                is not on the single primary-key field, the model declares no
                ``__business_key__``, or the key contains a derived field.
            ConfigError: If a business-key field is filled by the store.
        """
        declaration = ModelDeclaration(model)
        columns = declaration.column_fields
        annotated = next(
            (name for name, info in columns.items() if info.derives_in_annotation), None
        )
        if annotated is not None:
            raise InvalidValue(
                f"{model.__name__}.{annotated}: declare a derived field "
                "with ColumnField(derived=...)"
            )
        derived = {name: info for name, info in columns.items() if info.field.derived}
        if not derived:
            ModelKeys.business_key(model)
            return None
        key = ModelKeys.business_key(model)
        prefix = f"{model.__name__}: derived key"
        primary_key = declaration.primary_key
        primary = primary_key.names
        if len(derived) > 1 and (len(primary) != 1 or primary[0] not in derived):
            raise InvalidValue(
                f"{prefix} is declared on {', '.join(derived)}; only one field derives"
            )
        name = primary[0] if len(derived) > 1 else next(iter(derived))
        primary_key.require_declared()
        if primary != (name,):
            raise InvalidValue(f"{prefix} {name!r} must be the model's single primary-key field")
        ordered = (name, *(other for other in derived if other != name))
        not_text = next((field for field in ordered if derived[field].python_type is not str), None)
        if not_text is not None:
            raise InvalidType(f"{prefix} {not_text!r} must be annotated str")
        if key is None:
            raise InvalidValue(f"{prefix} {name!r} needs a __business_key__ to derive from")
        in_key = next((field for field in ordered if field in key.fields), None)
        if in_key is not None:
            raise InvalidValue(f"{prefix} {in_key!r} cannot be part of its own business key")
        return DerivedKey(
            model.__name__,
            name,
            key,
            cast(Any, derived[name].field.derived),
            companions=tuple(
                DerivedField(field, cast(Any, derived[field].field.derived))
                for field in ordered[1:]
            ),
        )

    @staticmethod
    def verify(model: type, rows: Iterable[Mapping[str, Any]]) -> tuple[KeyMismatch, ...]:
        """Report the *rows* whose id is not the one the model's business key derives.

        Used to check data that was written outside the repository, or before a
        business key was redefined.

        Raises:
            InvalidType: If the model derives no key.
        """
        derived = ModelKeys.derived_key(model)
        if derived is None:
            raise InvalidType(f"{model.__name__} derives no key")
        return derived.verify(rows)


_PARTITION_ATTR = "__partition_by__"
_RANGE = "RANGE"
_PARTITION_KINDS = frozenset({ColumnKind.DATETIME})


@dataclass(frozen=True, slots=True)
class ModelDeclaration:
    """The fields and metadata a model declares or inherits."""

    STORE_ATTRIBUTE: ClassVar[str] = "__store__"

    model: type

    @property
    def store(self) -> StoreKey:
        """Return the store this model belongs to: its ``__store__``, else :data:`DEFAULT_STORE`.

        A use case or job without a main model declares its primary store the same way.

        Raises:
            ConfigError: When the model declares the retired ``__database__``, or
                a ``__store__`` that is not a valid store key.
        """
        model = self.model
        if hasattr(model, _RETIRED_ATTRIBUTE):
            from loom.core.config.errors import ConfigError

            raise ConfigError(
                f"{model.__name__} declares {_RETIRED_ATTRIBUTE}, which was removed; "
                f"declare {self.STORE_ATTRIBUTE} instead"
            )
        declared = getattr(model, self.STORE_ATTRIBUTE, DEFAULT_STORE)
        return store_key(declared, owner=f"{model.__name__}.{self.STORE_ATTRIBUTE}")

    def group_among(self, packages_by_group: Mapping[str, Collection[str]]) -> str | None:
        """The one group whose packages hold the model's module; ``None`` for none or two.

        A package holds itself and its submodules.
        """
        module = self.model.__module__
        holders = [
            group
            for group, packages in packages_by_group.items()
            if any(module == package or module.startswith(f"{package}.") for package in packages)
        ]
        return holders[0] if len(holders) == 1 else None

    def _inherited_metadata(self, attr: str) -> dict[str, Any]:
        """Merge dict metadata from the full MRO (base -> subclass)."""
        merged: dict[str, Any] = {}
        for current in reversed(self.model.__mro__):
            raw = getattr(current, attr, None)
            if isinstance(raw, dict):
                merged.update(raw)
        return merged

    @property
    def entity_key(self) -> str:
        """Return the model's canonical entity key.

        Result is cached — the mapping from class to key is deterministic and
        computed at most once per model type.

        Example:
            ``ProductReview -> "product_review"``
        """
        model = self.model
        cached = _ENTITY_KEY_CACHE.get(model)
        if cached is not None:
            return cached
        key = _CAMEL_BOUNDARY.sub("_", model.__name__).lower()
        _ENTITY_KEY_CACHE[model] = key
        return key

    def read_business_key(self) -> BusinessKey | None:
        """Validate the current business-key declaration without caching the result.

        Class creation can call this before decorators set or replace the key.
        """
        model = self.model
        key = getattr(model, "__business_key__", None)
        if key is None:
            return None
        prefix = f"{model.__name__}: __business_key__"
        if not isinstance(key, BusinessKey):
            raise InvalidType(f"{prefix} must be a BusinessKey, got {key!r}")
        known = self.column_fields
        for name in key.fields:
            info = known.get(name)
            if info is None:
                raise InvalidValue(f"{prefix} names unknown column {name!r}")
            if info.field.is_store_filled:
                from loom.core.config.errors import ConfigError

                raise ConfigError(
                    f"{model.__name__}.{name} is in __business_key__, but the store fills it "
                    "(server_default, server_onupdate or autoincrement), so the key is unknown "
                    "until the row is stored; let the application set it: "
                    "ColumnField(default=<function returning the value>), or a field the "
                    "command gives, such as observed_at; a UNIQUE that includes it is "
                    "__unique__, not __business_key__"
                )
            if info.field.nullable:
                raise InvalidValue(f"{prefix} field {name!r} is nullable; a business key never is")
            if not is_canonical_type(info.python_type):
                raise InvalidValue(
                    f"{prefix} field {name!r} is {info.python_type.__name__}, "
                    "which has no canonical form"
                )
        self._require_plaintext("__business_key__", key.fields)
        return key

    @property
    def encrypted_columns(self) -> frozenset[str]:
        """The columns the store holds encrypted."""
        return self._encrypted_columns(self.model)

    @staticmethod
    @stored_on_class("__loom_encrypted_columns__")
    def _encrypted_columns(model: type) -> frozenset[str]:
        return frozenset(
            name
            for name, info in ModelDeclaration._column_fields(model).items()
            if info.kind is ColumnKind.ENCRYPTED_TEXT
        )

    @property
    def encrypted_projections(self) -> dict[str, tuple[type, str]]:
        """The projections that carry an encrypted column, each with its model and column.

        Only a :class:`~loom.core.projection.loaders.JoinFieldsLoader` copies
        columns. A lazy model reference is resolved by this call.
        """
        from loom.core.projection.loaders import JoinFieldsLoader, resolve_model_reference

        carried: dict[str, tuple[type, str]] = {}
        for name, projection in self.projections.items():
            loader = projection.loader
            if not isinstance(loader, JoinFieldsLoader):
                continue
            target = resolve_model_reference(loader.model)
            if target is None:
                continue
            encrypted = self._encrypted_columns(target).intersection(loader.value_columns)
            if encrypted:
                carried[name] = (target, min(encrypted))
        return carried

    @staticmethod
    def encrypted_reach(annotation: Any) -> tuple[type, str] | None:
        """The first encrypted column a value annotated *annotation* can hold.

        Every type argument, every ``type`` alias and every field of a record
        is followed, so the record *annotation* names counts too, and so does
        every projection of a model met. What is annotated as ``Any`` or a plain
        container is not seen, nor is a record whose annotations cannot be
        resolved.

        Returns:
            The model and the column name, or ``None`` when none is reached.
        """
        pending = [annotation]
        seen: set[object] = set()
        while pending:
            held = Annotation(pending.pop()).column_base.annotation
            pending.extend(get_args(held))
            held = get_origin(held) or held
            if not isinstance(held, type | TypeAliasType) or held in seen:
                continue
            seen.add(held)
            try:
                if isinstance(held, TypeAliasType):
                    pending.append(held.__value__)
                    continue
                fields = AnnotatedClass(held).fields
            except UNRESOLVED_ANNOTATION_ERRORS:
                continue
            pending.extend(source.annotation for source in fields)
            if not hasattr(held, "__loom_columns__"):
                continue
            declaration = ModelDeclaration(held)
            if encrypted := sorted(declaration.encrypted_columns):
                return held, encrypted[0]
            if projected := declaration.encrypted_projections:
                return projected[min(projected)]
        return None

    def require_no_encrypted_columns(self, *, backend: str) -> None:
        """Refuse the model on a backend that would hold encrypted columns in plain text.

        Its own encrypted columns are refused, and so is a field whose type
        reaches one, as :meth:`encrypted_reach` follows it. Relations and
        projections are not stored, so they are not followed.

        Raises:
            ConfigError: Naming the class, the columns and *backend*.
        """
        from loom.core.config.errors import ConfigError

        name = self.model.__qualname__
        if encrypted := sorted(self.encrypted_columns):
            raise ConfigError(
                f"{name} declares encrypted columns ({', '.join(encrypted)}), "
                f"which {backend} would store in plain text"
            )
        skipped = self.relations.keys() | self.projections.keys()
        for source in AnnotatedClass(self.model).fields:
            if source.name in skipped:
                continue
            if reached := self.encrypted_reach(source.annotation):
                held, column = reached
                raise ConfigError(
                    f"{name}.{source.name} holds the encrypted column "
                    f"{held.__qualname__}.{column}, which {backend} would store in plain text"
                )

    def _require_plaintext(self, declaration: str, columns: Iterable[str]) -> None:
        """Refuse a class-level *declaration* that names an encrypted column."""
        encrypted = self.encrypted_columns
        named = next((column for column in columns if column in encrypted), None)
        if named is not None:
            raise InvalidValue(
                f"{self.model.__name__}: {declaration} names encrypted column {named!r}; "
                "an encrypted column cannot be indexed, unique, or part of a key"
            )

    @property
    def column_fields(self) -> dict[str, ColumnFieldInfo]:
        """The model's column fields, excluding relations and projections."""
        return dict(self._column_fields(self.model))

    def column_field(self, name: str) -> ColumnFieldInfo | None:
        """The column *name*, read from the stored fields; ``None`` when it is not a column."""
        return self._column_fields(self.model).get(name)

    @staticmethod
    @stored_on_class("__loom_column_fields__")
    def _column_fields(model: type) -> Mapping[str, ColumnFieldInfo]:
        annotated = AnnotatedClass(model)
        return {
            source.name: ColumnFieldInfo.from_source(annotated, source, declaration)
            for source, declaration in ModelDeclaration.column_sources(model)
        }

    @staticmethod
    @stored_on_class("__loom_creation_fills__")
    def creation_fills(model: type) -> Mapping[str, StoreFill]:
        """Return the store fills declared for every column on creation."""
        return MappingProxyType(
            {
                name: fill
                for name, info in ModelDeclaration._column_fields(model).items()
                if (fill := info.field.fill_on_create) is not None
            }
        )

    @staticmethod
    @stored_on_class("__loom_update_fills__")
    def update_fills(model: type) -> Mapping[str, StoreFill]:
        """Return the store fills declared for every column on update."""
        return MappingProxyType(
            {
                name: fill
                for name, info in ModelDeclaration._column_fields(model).items()
                if (fill := info.field.fill_on_update) is not None
            }
        )

    @property
    def stamped(self) -> frozenset[str]:
        """The columns whose patch value comes from a declared timestamp fill."""
        return self._stamped(self.model)

    @staticmethod
    @stored_on_class("__loom_stamped__")
    def _stamped(model: type) -> frozenset[str]:
        return frozenset(
            {
                name
                for name, fill in ModelDeclaration.creation_fills(model).items()
                if fill is StoreFill.NOW
            }
            | ModelDeclaration.update_fills(model).keys()
        )

    @staticmethod
    @stored_on_class("__loom_column_sources__")
    def column_sources(model: type) -> tuple[tuple[FieldSource, FieldDeclaration], ...]:
        """Validate declared columns once, retrying forward references at introspection."""
        declaration = ModelDeclaration(model)
        declared = declaration._inherited_metadata("__loom_columns__")
        non_columns = declaration.relations.keys() | declaration.projections.keys()
        columns = tuple(
            (source, source.declaration(declared.get(source.name)))
            for source in AnnotatedClass(model).fields
            if source.name not in non_columns
        )
        primary_key_count = sum(column.field.primary_key for _, column in columns)
        for source, column in columns:
            annotation = Annotation(source.annotation)
            column.field.validate_declaration(
                f"{model.__name__}.{source.name}",
                python_type=annotation.origin_type,
                column_type=column.column_type,
                admits_none=annotation.admits_none,
                runtime_default=source.default,
                primary_key_count=primary_key_count,
            )
        return columns

    @property
    def relations(self) -> dict[str, Relation]:
        """The relations registered by ``LoomStructMeta``."""
        return self._inherited_metadata("__loom_relations__")

    def relation_name_for(self, loader: ProjectionDescriptor) -> str | None:
        """Return the explicit ``via`` or the first relation annotated for the loader's model.

        Return None when no declared relation annotation matches the target.
        """
        if loader.via is not None:
            return loader.via

        hints = AnnotatedClass(self.model).type_hints()
        if not hints:
            return None

        target_model = loader.model
        for name in self.relations:
            hint = hints.get(name)
            if hint is not None and Annotation(hint).model_type() is target_model:
                return name
        return None

    def read_only_message(self, name: str) -> str:
        """Explain how to write related data for a read-only model field."""
        prefix = f"{self.model.__name__}.{name} is read-only"
        relation = self.relations.get(name)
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

    @property
    def projections(self) -> dict[str, Projection]:
        """The projections registered by ``LoomStructMeta``."""
        return self._inherited_metadata("__loom_projections__")

    @property
    def declares_store(self) -> bool:
        """Whether the model declares or inherits an explicit store key."""
        return hasattr(self.model, self.STORE_ATTRIBUTE)

    @property
    def primary_key(self) -> PrimaryKey:
        """The model's primary key, with no fields for a keyless record."""
        sources = [
            source for source, column in self.column_sources(self.model) if column.field.primary_key
        ]
        return PrimaryKey(
            self.model.__name__,
            tuple(source.name for source in sources),
        )

    @property
    def id_attributes(self) -> tuple[str, ...]:
        """The declared primary-key fields in key order."""
        primary_key = self.primary_key
        primary_key.require_declared()
        return primary_key.names

    @property
    def id_attribute(self) -> str:
        """The name of the first primary-key field."""
        return self.id_attributes[0]

    def single_id_attribute(self, *, why_single: str) -> str:
        """Return the sole primary-key field for a store that keys by one value.

        Raises:
            InvalidValue: If the model declares no primary-key field.
            ConfigError: If the primary key is composite.
        """
        from loom.core.config.errors import ConfigError

        names = self.id_attributes
        match names:
            case (name,):
                return name
            case _:
                raise ConfigError(
                    f"{self.model.__qualname__} has the composite primary key "
                    f"({', '.join(names)}); {why_single}, so declare a single primary key"
                )

    @property
    def loom_model(self) -> type[BaseModel] | None:
        """The model if it subclasses Loom's BaseModel."""
        from loom.core.model.base import BaseModel

        return self.model if issubclass(self.model, BaseModel) else None

    @property
    def persistible_model(self) -> type[BaseModel] | None:
        """The Loom model if it declares its own string table name."""
        return self.loom_model if self._own_table_name is not None else None

    @property
    def _own_table_name(self) -> str | None:
        """The string table name declared in the class body, if any."""
        table = vars(self.model).get("__tablename__")
        return table if isinstance(table, str) else None

    @property
    def entity_name(self) -> str:
        """The cache and mutation namespace, including models without a table."""
        return self._entity_name(self.model)

    @staticmethod
    @stored_on_class("__loom_entity_name__")
    def _entity_name(model: type) -> str:
        name = ModelDeclaration(model)._own_table_name
        return model.__name__.lower() if name is None else name

    @property
    def table_name(self) -> str:
        """The model's own table name.

        Raises:
            InvalidType: If the model declares no string table name of its own.
        """
        table = self._own_table_name
        if table is None:
            raise InvalidType(f"{self.model.__name__} does not declare __tablename__")
        return table

    def column_annotations(self) -> dict[str, Any]:
        """Return the annotation of every column of *model*, ``Annotated`` metadata removed.

        Returns:
            Mapping of column name to its annotation, in declaration order.
        """
        hints = get_type_hints(self.model)
        return {name: hints[name] for name in self.column_fields}

    def scalar_column_annotations(self) -> dict[str, Any]:
        """Return the annotation of each scalar column of *model*, ``Annotated`` metadata removed.

        A JSON, array or text-search column is not scalar; lists, dicts and
        structs are inferred as JSON. An enum mixed with a scalar type, such as a
        ``StrEnum`` or ``IntEnum``, takes that type's column and is scalar. No
        column type can be inferred for a plain ``Enum`` or a ``Literal`` declared
        without one; it has no column type and it is not listed.

        Returns:
            Mapping of column name to its annotation, in declaration order.
        """
        fields = self.column_fields
        return {
            name: annotation
            for name, annotation in self.column_annotations().items()
            if fields[name].is_scalar
        }

    @property
    def is_row_scoped(self) -> bool:
        """Whether the model carries the ``RowScoped`` marker."""
        return bool(getattr(self.model, "__row_scoped__", False))

    @property
    def is_audited(self) -> bool:
        """Whether the model carries the ``Audited`` marker."""
        return bool(getattr(self.model, "__audited__", False))

    @property
    def lacks_privileges(self) -> bool:
        """Whether an unscoped model neither declares nor inherits ``__privileges__``."""
        return not self.is_row_scoped and getattr(self.model, "__privileges__", None) is None

    @property
    def privileges(self) -> Mapping[str, frozenset[Privilege]]:
        """The group privileges declared with ``__privileges__`` on an unscoped model."""
        raw = getattr(self.model, "__privileges__", None)
        if raw is None:
            return {}
        if self.is_row_scoped:
            raise InvalidValue(f"{self.model.__name__}: __privileges__ is only for unscoped models")
        result: dict[str, frozenset[Privilege]] = {}
        for group, privileges in raw.items():
            if group not in _GROUPS:
                raise InvalidValue(f"{self.model.__name__}: unknown privilege group {group!r}")
            result[group] = frozenset(self._as_privilege(item) for item in privileges)
        return result

    def _as_privilege(self, item: object) -> Privilege:
        if isinstance(item, Privilege):
            return item
        if isinstance(item, str) and item in Privilege.__members__:
            return Privilege[item]
        raise InvalidValue(f"{self.model.__name__}: {item!r} is not a row privilege")


@dataclass(frozen=True, slots=True)
class ModelConstraints:
    """The unique, index, check and partition declarations on one model."""

    model: type

    def unique(self) -> tuple[tuple[str, ...], ...]:
        """Return declared UNIQUE constraints, including the business key."""
        declared = self._declared_column_tuples("__unique__")
        key = ModelKeys.business_key(self.model)
        if key is None or any(set(columns) == set(key.fields) for columns in declared):
            return declared
        return (*declared, key.fields)

    def indexes(self) -> tuple[tuple[str, ...], ...]:
        """Non-unique indexes declared with ``__indexes__``."""
        return self._declared_column_tuples("__indexes__")

    def checks(self) -> Mapping[str, str]:
        """Named CHECK constraints declared with ``__checks__`` as ``{rule: sql_expression}``.

        The rule is the constraint name, or its ``%(constraint_name)s`` under a
        naming convention; the expression is SQL that loom passes through verbatim.
        """
        raw = self._declared_mapping("__checks__")
        result: dict[str, str] = {}
        for rule, expression in raw.items():
            name = self._rule_identifier("__checks__", rule)
            if not isinstance(expression, str):
                raise InvalidType(
                    f"{self.model.__name__}: __checks__ rule {rule!r} expression must be a str"
                )
            if not expression.strip():
                raise InvalidValue(
                    f"{self.model.__name__}: __checks__ rule {rule!r} "
                    "needs a non-empty SQL expression"
                )
            result[name] = expression
        return result

    def partial_unique(self) -> tuple[PartialIndex, ...]:
        """Partial unique indexes declared with ``__partial_unique__``.

        Each entry reads ``{rule: (columns, where)}``: ``columns`` is a tuple of
        column names, ``where`` the SQL predicate passed through verbatim.
        """
        return self._declared_partial(PartialKind.UNIQUE)

    def partial_indexes(self) -> tuple[PartialIndex, ...]:
        """Partial non-unique indexes declared with ``__partial_indexes__``.

        Each entry reads ``{rule: (columns, where)}``, as in ``__partial_unique__``.
        """
        return self._declared_partial(PartialKind.NON_UNIQUE)

    def _declared_partial(self, kind: PartialKind) -> tuple[PartialIndex, ...]:
        raw = self._declared_mapping(kind)
        known = ModelDeclaration(self.model).column_fields
        return tuple(self._parsed_partial(kind, rule, entry, known) for rule, entry in raw.items())

    def _parsed_partial(
        self, kind: PartialKind, rule: object, entry: object, known: Mapping[str, ColumnFieldInfo]
    ) -> PartialIndex:
        name = self._rule_identifier(kind, rule)
        prefix = f"{self.model.__name__}: {kind} rule {rule!r}"
        if not isinstance(entry, tuple):
            raise InvalidType(f"{prefix} must be a tuple")
        if len(entry) != 2:
            raise InvalidValue(f"{prefix} must be a (columns, where) pair")
        columns, where = entry
        if not isinstance(columns, tuple):
            raise InvalidType(f"{prefix} columns must be a tuple")
        if not columns:
            raise InvalidValue(f"{prefix} needs a non-empty tuple of columns")
        if not isinstance(where, str):
            raise InvalidType(f"{prefix} predicate must be a str")
        if not where.strip():
            raise InvalidValue(f"{prefix} needs a non-empty SQL predicate")
        for column in columns:
            if column not in known:
                raise InvalidValue(f"{prefix} names unknown column {column!r}")
        ModelDeclaration(self.model)._require_plaintext(kind, columns)
        return PartialIndex(rule=name, columns=columns, where=where, kind=kind)

    def partition_columns(self) -> tuple[str, ...]:
        """The lake partition columns declared with ``__partition_by__ = ("<column>", ...)``.

        ``()`` when undeclared or when it declares a ``("RANGE", <column>)`` partition.
        Only the shape is checked, without resolving annotations.

        Raises:
            InvalidType: Naming the model, when the declaration is not a tuple of strings.
            InvalidValue: Naming the model, when it is empty or repeats a column.
        """
        raw: object = getattr(self.model, _PARTITION_ATTR, None)
        if raw is None:
            return ()
        prefix = f"{self.model.__name__}: {_PARTITION_ATTR}"
        if not isinstance(raw, tuple):
            raise InvalidType(f"{prefix} must be a tuple of column names, got {raw!r}")
        if raw[:1] == (_RANGE,):
            return ()
        if not raw:
            raise InvalidValue(f"{prefix} needs at least one column")
        if not all(isinstance(column, str) for column in raw):
            raise InvalidType(f"{prefix} entries must be strings, got {raw!r}")
        if len(set(raw)) != len(raw):
            raise InvalidValue(f"{prefix} repeats a column, got {raw!r}")
        return raw

    def partition(self) -> RangePartition | None:
        """The range partitioning declared with ``__partition_by__ = ("RANGE", "<column>")``.

        The column must be a ``DateTime`` column of the primary key, and every
        unique key must contain it, as Postgres requires of a partitioned table.
        Only row-scoped models may be partitioned, so the guard protects every
        partition; LIST and HASH partitioning are not supported.

        Raises:
            InvalidType: Naming the model, when the declaration holds the wrong type.
            InvalidValue: Naming the model and what else is wrong with the declaration.
        """
        raw = getattr(self.model, _PARTITION_ATTR, None)
        if raw is None:
            return None
        prefix = f"{self.model.__name__}: {_PARTITION_ATTR}"
        if not ModelDeclaration(self.model).is_row_scoped:
            if self.partition_columns():
                raise InvalidValue(
                    f"{prefix} {raw!r} partitions a lake table; Postgres takes "
                    "('RANGE', <column>) on a row-scoped model"
                )
            raise InvalidValue(f"{prefix} is only for row-scoped models")
        if not isinstance(raw, tuple):
            raise InvalidType(f"{prefix} must be a tuple ('RANGE', <column>), got {raw!r}")
        if len(raw) != 2:
            raise InvalidValue(f"{prefix} must be ('RANGE', <column>), got {raw!r}")
        if not all(isinstance(x, str) for x in raw):
            raise InvalidType(f"{prefix} entries must be strings, got {raw!r}")
        strategy, column = raw
        if strategy != _RANGE:
            raise InvalidValue(
                f"{prefix} strategy {strategy!r} is not supported; only RANGE partitioning is"
            )
        fields = ModelDeclaration(self.model).column_fields
        self._check_partition_column(prefix, column, fields)
        self._check_unique_keys_hold_partition_column(prefix, column, fields)
        return RangePartition(column=column)

    def _check_partition_column(
        self, prefix: str, column: str, fields: Mapping[str, ColumnFieldInfo]
    ) -> None:
        info = fields.get(column)
        if info is None:
            raise InvalidValue(f"{prefix} names unknown column {column!r}")
        self._rule_identifier(_PARTITION_ATTR, column)
        if info.kind not in _PARTITION_KINDS:
            raise InvalidValue(f"{prefix} column {column!r} must be a DateTime column")
        if not info.field.primary_key:
            raise InvalidValue(f"{prefix} column {column!r} must be part of the primary key")

    def _check_unique_keys_hold_partition_column(
        self, prefix: str, column: str, fields: Mapping[str, ColumnFieldInfo]
    ) -> None:
        partials = [partial.columns for partial in self.partial_unique()]
        for key in [*self._unique_keys(fields), *partials]:
            if column not in key:
                raise InvalidValue(
                    f"{prefix} unique key ({', '.join(key)}) lacks the partition column {column!r}"
                )

    def _unique_keys(self, fields: Mapping[str, ColumnFieldInfo]) -> list[tuple[str, ...]]:
        """The full unique keys besides the primary key: ``__unique__`` and ``unique=True``."""
        keys = list(self.unique())
        keys += [(name,) for name, info in fields.items() if info.field.unique]
        return keys

    def _declared_mapping(self, attr: str) -> Mapping[object, object]:
        raw: object = getattr(self.model, attr, None) or {}
        if not isinstance(raw, Mapping):
            raise InvalidType(
                f"{self.model.__name__}: {attr} must be a mapping of rule to declaration"
            )
        return cast(Mapping[object, object], raw)

    def _rule_identifier(self, attr: str, rule: object) -> str:
        if not isinstance(rule, str):
            raise InvalidType(f"{self.model.__name__}: {attr} rule {rule!r} must be a string")
        try:
            return sql_identifier(rule)
        except ValueError as exc:
            raise InvalidValue(f"{self.model.__name__}: {attr} rule {rule!r}: {exc}") from exc

    def _declared_column_tuples(self, attr: str) -> tuple[tuple[str, ...], ...]:
        declared = tuple(tuple(entry) for entry in getattr(self.model, attr, ()))
        known = ModelDeclaration(self.model).column_fields
        for entry in declared:
            for column in entry:
                if column not in known:
                    raise InvalidValue(
                        f"{self.model.__name__}: {attr} names unknown column {column!r}"
                    )
            ModelDeclaration(self.model)._require_plaintext(attr, entry)
        return declared


@dataclass(frozen=True, slots=True)
class RowScope:
    """The scope columns and scope invariants declared by one model."""

    model: type

    def columns(self) -> tuple[ScopeColumn, ...]:
        """Resolve the scoped columns of the model, enforcing rules C1 to C5 and C8.

        Raises ``ValueError`` naming the rule, the model and the column.
        """
        fields = ModelDeclaration(self.model).column_fields
        marked = ModelDeclaration(self.model).is_row_scoped
        is_named = any(info.field.boundary for info in fields.values())
        scopes = tuple(
            ScopeColumn(
                scope=info.field.scope,
                column=name,
                on=info.field.on,
                elevable=info.field.elevable,
                boundary=info.field.boundary if is_named else None,
            )
            for name, info in fields.items()
            if info.field.scope is not None
        )
        self._check_c4(fields, marked)
        if not marked:
            return ()
        self._check_c3(scopes)
        self._check_named_boundary(scopes)
        self._check_c2(scopes)
        boundary = self._check_c1(scopes)
        self._check_c8(fields, boundary)
        self._check_c5(fields, boundary)
        return scopes

    def _check_c4(self, fields: dict[str, ColumnFieldInfo], marked: bool) -> None:
        for name, info in fields.items():
            field = info.field
            if field.scope is not None and not marked:
                raise InvalidValue(
                    f"C4: {self.model.__name__}.{name} declares a scope on an unmarked model"
                )
            if field.scope is None and (field.on != "both" or field.elevable):
                raise InvalidValue(
                    f"C4: {self.model.__name__}.{name} declares reach or elevable without a scope"
                )
            if field.scope is None and field.boundary:
                raise InvalidValue(
                    f"C4: {self.model.__name__}.{name} declares boundary without a scope"
                )

    def _check_c3(self, scopes: tuple[ScopeColumn, ...]) -> None:
        seen: set[str] = set()
        for scope in scopes:
            if not _SCOPE_NAME.fullmatch(scope.scope):
                raise InvalidValue(
                    f"C3: {self.model.__name__}.{scope.column} scope {scope.scope!r} "
                    "is not an identifier"
                )
            if scope.scope in seen:
                raise InvalidValue(
                    f"C3: {self.model.__name__}.{scope.column} repeats scope {scope.scope!r}"
                )
            seen.add(scope.scope)

    def _check_named_boundary(self, scopes: tuple[ScopeColumn, ...]) -> None:
        for scope in scopes:
            if scope.boundary and (scope.on != "both" or scope.elevable):
                raise InvalidValue(
                    f"C1: {self.model.__name__}.{scope.column} is the boundary, so it applies "
                    "to reads and writes and is not elevable"
                )

    def _check_c2(self, scopes: tuple[ScopeColumn, ...]) -> None:
        for scope in scopes:
            if scope.elevable and scope.on != "write":
                raise InvalidValue(
                    f"C2: {self.model.__name__}.{scope.column} is elevable but not write-only"
                )

    def _check_c1(self, scopes: tuple[ScopeColumn, ...]) -> ScopeColumn:
        boundaries = [scope for scope in scopes if scope.is_boundary]
        if len(boundaries) != 1:
            raise InvalidValue(
                f"C1: {self.model.__name__} must declare exactly one boundary scope, "
                f"found {len(boundaries)}"
            )
        return boundaries[0]

    def _check_c8(self, fields: dict[str, ColumnFieldInfo], boundary: ScopeColumn) -> None:
        if fields[boundary.column].field.nullable:
            raise InvalidValue(
                f"C8: {self.model.__name__}.{boundary.column} boundary column cannot be nullable"
            )

    def _check_c5(self, fields: dict[str, ColumnFieldInfo], boundary: ScopeColumn) -> None:
        constraints = ModelConstraints(self.model)
        primary_key = tuple(name for name, info in fields.items() if info.field.primary_key)
        for key in [primary_key, *constraints._unique_keys(fields)]:
            if boundary.column not in key:
                columns = ", ".join(key)
                raise InvalidValue(
                    f"C5: {self.model.__name__} key {columns} "
                    f"lacks the boundary column {boundary.column}"
                )
        for partial in constraints.partial_unique():
            if boundary.column not in partial.columns:
                columns = ", ".join(partial.columns)
                raise InvalidValue(
                    f"C5: {self.model.__name__} partial unique {partial.rule} ({columns}) "
                    f"lacks the boundary column {boundary.column}"
                )
