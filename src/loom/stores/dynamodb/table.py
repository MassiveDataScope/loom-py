"""The shape of a model's DynamoDB table.

A model declares it as ``__table__ = DynamoDBTable(...)``. The key attributes of
a declared table are stored as ``pk`` and ``sk``, whatever the model calls the
fields that fill them; a model that declares none is keyed by its single
primary-key field, stored under its own name.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from loom.core.config import ConfigError
from loom.core.model.introspection import ModelDeclaration
from loom.core.model.keys import PrimaryKey

_DECLARATION = "__table__"
_KEY_ATTRIBUTES = ("pk", "sk")


@dataclass(frozen=True, slots=True, kw_only=True)
class DynamoDBTable:
    """The key and expiry fields of the DynamoDB table that holds a model.

    Attributes:
        pk: Field stored as the partition key, ``pk``.
        sk: Field stored as the sort key, ``sk``; ``None`` for a table without one.
        expires_at: Field holding the epoch second DynamoDB's TTL reads. The
            application fills it and enables TTL on the table.
    """

    pk: str
    sk: str | None = None
    expires_at: str | None = None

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
    def require_one_shape(cls, models: Sequence[type]) -> None:
        """Require *models*, which share one physical table, to declare one shape that fits each.

        Raises:
            ConfigError: If a declaration does not fit its model, or the models
                differ in declaring a table, a sort key or ``expires_at``.
        """
        declared = [(model, cls.declared_by(model)) for model in models]
        for model, table in declared:
            if table is not None:
                table.require_fits(model)
        shapes = [
            (model.__name__, f"no {_DECLARATION}" if table is None else table._shape)
            for model, table in declared
        ]
        if len({shape for _, shape in shapes}) > 1:
            found = "; ".join(f"{name}: {shape}" for name, shape in shapes)
            raise ConfigError(
                f"DynamoDB models of one store share one table, so they need one shape: {found}"
            )

    @property
    def key_fields(self) -> tuple[str, ...]:
        """The model fields that fill the key, partition key first."""
        return (self.pk,) if self.sk is None else (self.pk, self.sk)

    @property
    def key_attributes(self) -> tuple[str, ...]:
        """The stored names of the key, in the order of :attr:`key_fields`."""
        return _KEY_ATTRIBUTES[: len(self.key_fields)]

    @property
    def _shape(self) -> str:
        sort_key = "no sort key" if self.sk is None else "a sort key"
        return f"{sort_key}, expires_at={self.expires_at!r}"

    def require_fits(self, model: type) -> None:
        """Require the declaration to match the columns and primary key of *model*.

        Raises:
            ConfigError: If the primary key is not the declared fields in order,
                ``expires_at`` is not a non-key ``int`` column, or a non-key
                column takes the name of a key attribute.
        """
        declaration = ModelDeclaration(model)
        primary_key = declaration.primary_key.names
        if primary_key != self.key_fields:
            raise ConfigError(
                f"{model.__name__}: {_DECLARATION} declares the key "
                f"({', '.join(self.key_fields)}), but the primary key is "
                f"({', '.join(primary_key)}); they must match, in that order"
            )
        if self.expires_at is not None:
            column = declaration.column_field(self.expires_at)
            if column is None or self.expires_at in primary_key or column.python_type is not int:
                raise ConfigError(
                    f"{model.__name__}.{self.expires_at}: expires_at must name "
                    "an int column that is not part of the key"
                )
        for name in declaration.column_fields:
            if name in self.key_attributes and name not in primary_key:
                raise ConfigError(
                    f"{model.__name__}.{name} would overwrite the key attribute {name!r}; "
                    "rename the field"
                )


@dataclass(frozen=True, slots=True)
class KeyLayout:
    """The primary key of one model and the attribute names its values are stored under."""

    key: PrimaryKey
    attributes: tuple[str, ...]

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
                    f"({_DECLARATION} = DynamoDBTable(pk=..., sk=...) declares a composite key)"
                )
            )
            return cls(PrimaryKey(model.__name__, (name,)), (name,))
        table.require_fits(model)
        return cls(declaration.primary_key, table.key_attributes)

    @property
    def partition_attribute(self) -> str:
        """The stored name of the partition key, present on every item."""
        return self.attributes[0]

    def key_of(self, obj_id: Any) -> dict[str, Any]:
        """Return the values *obj_id* names, by stored attribute.

        Raises:
            InvalidValue: If the key is composite and *obj_id* is not a tuple of
                one value per key field.
        """
        return dict(zip(self.attributes, self.key.values_of(obj_id), strict=True))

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
