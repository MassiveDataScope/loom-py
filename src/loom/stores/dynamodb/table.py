"""The shape of a model's DynamoDB table.

A model declares it as ``__table__ = DynamoDBTable(...)``, with the argument
names of AWS CDK. The arguments name model fields; the key attributes of a
declared table are called ``pk`` and ``sk``, whatever those fields are called.
A model that declares none is keyed by its single primary-key field, stored
under its own name.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, time, timedelta
from decimal import Decimal
from enum import Enum
from typing import Any, Literal
from uuid import UUID

import msgspec

from loom.core.config import ConfigError
from loom.core.errors import InvalidValue
from loom.core.model.inference import Annotation
from loom.core.model.introspection import ColumnFieldInfo, ModelDeclaration
from loom.core.model.keys import PrimaryKey

_DECLARATION = "__table__"
_KEY_ATTRIBUTES = ("pk", "sk")
_TEXT_TYPES = (str, bytes, bytearray, date, time, timedelta, Decimal, UUID)

KeyType = Literal["S", "N"]


@dataclass(frozen=True, slots=True)
class KeyAttribute:
    """One key attribute of a table: its stored name and DynamoDB type."""

    name: str
    type: KeyType

    @staticmethod
    def type_of(column: ColumnFieldInfo) -> KeyType | None:
        """Return the DynamoDB type the values of *column* are stored as in a key.

        ``None`` for a column that cannot be a key: ``int`` is ``N``; what
        :func:`msgspec.to_builtins` writes as text is ``S``; ``bool`` and the
        rest are refused. A ``NewType`` counts as the type it renames.
        """
        declared: Any = Annotation(column.source.annotation).column_base.annotation
        while hasattr(declared, "__supertype__"):
            declared = declared.__supertype__
        if not isinstance(declared, type) or issubclass(declared, bool):
            return None
        if issubclass(declared, int):
            return "N"
        if issubclass(declared, _TEXT_TYPES):
            return "S"
        if issubclass(declared, Enum) and all(isinstance(member.value, str) for member in declared):
            return "S"
        return None

    def admits(self, value: object) -> bool:
        """Whether *value*, as written on the wire, has this attribute's type."""
        if self.type == "S":
            return isinstance(value, str)
        return isinstance(value, int) and not isinstance(value, bool)


@dataclass(frozen=True, slots=True)
class TableShape:
    """What the models of one physical table must agree on."""

    keys: tuple[KeyAttribute, ...]
    time_to_live_attribute: str | None

    def __str__(self) -> str:
        keys = ", ".join(f"{key.name} {key.type}" for key in self.keys)
        return f"{keys}, time_to_live_attribute={self.time_to_live_attribute!r}"


@dataclass(frozen=True, slots=True, kw_only=True)
class DynamoDBTable:
    """The key and expiry fields of the DynamoDB table that holds a model.

    Attributes:
        partition_key: Field stored as the partition key, in the attribute ``pk``.
        sort_key: Field stored as the sort key, in the attribute ``sk``; ``None``
            for a table without one.
        time_to_live_attribute: Field holding the epoch second DynamoDB's TTL
            reads. The application fills it and enables TTL on the table.
    """

    partition_key: str
    sort_key: str | None = None
    time_to_live_attribute: str | None = None

    @staticmethod
    def declared_by(model: type) -> DynamoDBTable | None:
        """Return the table *model* declares or inherits, ``None`` when it declares none.

        Raises:
            ConfigError: If ``__table__`` is not a ``DynamoDBTable``.
        """
        declared = getattr(model, _DECLARATION, None)
        if declared is None or isinstance(declared, DynamoDBTable):
            return declared
        raise ConfigError(
            f"{model.__name__}.{_DECLARATION} must be a DynamoDBTable, "
            f"not a {type(declared).__name__}"
        )

    @classmethod
    def require_one_shape(cls, models: Sequence[type]) -> TableShape | None:
        """Require *models*, which share one physical table, to declare one shape that fits each.

        Returns:
            That shape; ``None`` when there is no model or none declares a table.

        Raises:
            ConfigError: If a declaration does not fit its model, or the models
                differ in declaring a table, in the name or type of a key
                attribute, or in ``time_to_live_attribute``.
        """
        shapes = [(model.__name__, cls._shape_of(model)) for model in models]
        if len({shape for _, shape in shapes}) > 1:
            found = "; ".join(f"{name}: {shape or f'no {_DECLARATION}'}" for name, shape in shapes)
            raise ConfigError(
                f"DynamoDB models of one store share one table, so they need one shape: {found}"
            )
        return shapes[0][1] if shapes else None

    @classmethod
    def _shape_of(cls, model: type) -> TableShape | None:
        table = cls.declared_by(model)
        if table is None:
            return None
        return TableShape(table.keys_for(model), table.time_to_live_attribute)

    @property
    def key_fields(self) -> tuple[str, ...]:
        """The model fields that fill the key, partition key first."""
        if self.sort_key is None:
            return (self.partition_key,)
        return (self.partition_key, self.sort_key)

    def keys_for(self, model: type) -> tuple[KeyAttribute, ...]:
        """Return the key attributes of *model*, after requiring the declaration to fit it.

        Raises:
            ConfigError: If a field name is not a string, the primary key is not
                the declared fields in order, a key field has no DynamoDB key
                type, ``time_to_live_attribute`` is not a non-key ``int``
                column, or a non-key column takes the name of a key attribute.
        """
        options = {
            "partition_key": self.partition_key,
            "sort_key": self.sort_key,
            "time_to_live_attribute": self.time_to_live_attribute,
        }
        for option, name in options.items():
            if not isinstance(name, str) and (name is not None or option == "partition_key"):
                raise ConfigError(f"{model.__name__}: {_DECLARATION} {option} must name a field")
        declaration = ModelDeclaration(model)
        primary_key = declaration.primary_key.names
        if primary_key != self.key_fields:
            raise ConfigError(
                f"{model.__name__}: {_DECLARATION} declares the key "
                f"({', '.join(self.key_fields)}), but the primary key is "
                f"({', '.join(primary_key)}); they must match, in that order"
            )
        expiry = self.time_to_live_attribute
        if expiry is not None:
            column = declaration.column_field(expiry)
            if column is None or expiry in primary_key or column.python_type is not int:
                raise ConfigError(
                    f"{model.__name__}.{expiry}: time_to_live_attribute must name "
                    "an int column that is not part of the key"
                )
        columns = declaration.column_fields
        attributes = _KEY_ATTRIBUTES[: len(self.key_fields)]
        for name in columns:
            if name in attributes and name not in primary_key:
                raise ConfigError(
                    f"{model.__name__}.{name} would overwrite the key attribute {name!r}; "
                    "rename the field"
                )
        keys = []
        for attribute, name in zip(attributes, self.key_fields, strict=True):
            key_type = KeyAttribute.type_of(columns[name])
            if key_type is None:
                raise ConfigError(
                    f"{model.__name__}.{name}: a key field must be an int or a type stored as text"
                )
            keys.append(KeyAttribute(attribute, key_type))
        return tuple(keys)


@dataclass(frozen=True, slots=True)
class KeyLayout:
    """The primary key of one model and the attributes its values are stored under.

    Attributes:
        key: The model's primary key, by field.
        declared_keys: The name and type of each key attribute of a model with
            ``__table__``; empty for one without, whose values are not checked.
    """

    key: PrimaryKey
    declared_keys: tuple[KeyAttribute, ...] = ()

    @classmethod
    def of(cls, model: type) -> KeyLayout:
        """Return the layout of *model*, from its ``__table__`` or its single primary key.

        Raises:
            ConfigError: If ``__table__`` does not fit the model, or the model
                declares none and its primary key is composite.
        """
        declaration = ModelDeclaration(model)
        table = DynamoDBTable.declared_by(model)
        if table is None:
            name = declaration.single_id_attribute(
                why_single=(
                    "the repository keys each item by one partition key "
                    f"({_DECLARATION} = DynamoDBTable(partition_key=..., sort_key=...) "
                    "declares a composite key)"
                )
            )
            return cls(PrimaryKey(model.__name__, (name,)))
        keys = table.keys_for(model)
        return cls(declaration.primary_key, keys)

    @property
    def attributes(self) -> tuple[str, ...]:
        """The stored names of the key, in key order."""
        return tuple(key.name for key in self.declared_keys) or self.key.names

    @property
    def partition_attribute(self) -> str:
        """The stored name of the partition key, present on every item."""
        return self.attributes[0]

    def key_of(self, obj_id: Any) -> dict[str, Any]:
        """Return the wire values of the key *obj_id* names, by stored attribute.

        Each value is converted with :func:`msgspec.to_builtins`, as ``create``
        stores it, so a key such as a ``UUID`` matches its stored form.

        Raises:
            InvalidValue: If the key is composite and *obj_id* is not a tuple of
                one value per key field, or a value of a declared key has
                another type.
        """
        values = map(self._on_wire, self.key.values_of(obj_id))
        wire = dict(zip(self.key.names, values, strict=True))
        self.require_types(wire)
        return self.to_stored(wire)

    def require_types(self, values: Mapping[str, Any]) -> None:
        """Require the key values in *values*, named by field, to have the declared types.

        Raises:
            InvalidValue: If one does not, naming the model and the field.
        """
        for name, key in zip(self.key.names, self.declared_keys, strict=False):
            if not key.admits(values.get(name)):
                raise InvalidValue(
                    f"{self.key.model_name}.{name}: expected a key value of DynamoDB type "
                    f"{key.type}"
                )

    def _on_wire(self, value: Any) -> Any:
        try:
            return msgspec.to_builtins(value)
        except TypeError:
            if not self.declared_keys:
                raise
            return value

    def identity_in(self, values: Mapping[str, Any]) -> tuple[Any, ...]:
        """Return the key values held by *values*, which are named by field."""
        return tuple(values.get(name) for name in self.key.names)

    def to_stored(self, values: Mapping[str, Any]) -> dict[str, Any]:
        """Rename *values* from field names to stored attribute names."""
        renamed = dict(zip(self.key.names, self.attributes, strict=True))
        return {renamed.get(name, name): value for name, value in values.items()}

    def to_fields(self, item: Mapping[str, Any]) -> dict[str, Any]:
        """Rename a stored *item* back to field names; the key attributes win over namesakes."""
        values = {name: value for name, value in item.items() if name not in self.key.names}
        values.update(
            (name, item[attribute])
            for name, attribute in zip(self.key.names, self.attributes, strict=True)
            if attribute in item
        )
        return values
