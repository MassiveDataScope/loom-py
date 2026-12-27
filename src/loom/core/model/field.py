from __future__ import annotations

from dataclasses import dataclass, replace
from dataclasses import field as dataclass_field
from datetime import date, datetime, time
from typing import Any, Literal, cast
from uuid import UUID

import msgspec

from loom.core.errors import InvalidType
from loom.core.model.enums import OnDelete, ServerDefault, ServerOnUpdate, StoreFill
from loom.core.model.keys import KeyHash
from loom.core.model.types import ColumnKind, ColumnType

Reach = Literal["read", "write", "both"]

_NOW_COLUMN_KINDS = {date: ColumnKind.DATE, time: ColumnKind.TIME, datetime: ColumnKind.DATETIME}


@dataclass(frozen=True, slots=True)
class Field:
    """Column constraint metadata stored inside ``Annotated[...]``.

    ``nullable`` left as ``None`` follows the annotation: the column is nullable
    when the field admits ``None`` and is not part of the primary key. A
    contradictory explicit declaration raises ``InvalidType`` on ordinary
    columns. Primary keys cannot be nullable.
    """

    primary_key: bool = False
    unique: bool = False
    index: bool = False
    nullable: bool | None = None
    autoincrement: bool = False
    server_default: ServerDefault | None = None
    server_onupdate: ServerOnUpdate | str | None = None
    foreign_key: str | None = None
    on_delete: OnDelete | None = None
    default: Any = msgspec.UNSET
    length: int | None = None
    scope: str | None = None
    on: Reach = "both"
    elevable: bool = False
    boundary: bool = False
    derived: KeyHash | None = None

    @property
    def fill_on_create(self) -> StoreFill | None:
        """Return the value the store is responsible for on creation."""
        if self.autoincrement:
            return StoreFill.GENERATED_ID
        return StoreFill(self.server_default) if self.server_default is not None else None

    @property
    def fill_on_update(self) -> StoreFill | None:
        """Return the value the store is responsible for on a non-empty update."""
        return StoreFill.NOW if ServerOnUpdate.is_now(self.server_onupdate) else None

    @property
    def is_store_filled(self) -> bool:
        """Whether the store fills this column on create or update."""
        return self.fill_on_create is not None or self.fill_on_update is not None

    def validate_declaration(
        self,
        name: str,
        *,
        python_type: type,
        column_type: ColumnType | None,
        admits_none: bool,
        runtime_default: Any,
        primary_key_count: int,
    ) -> None:
        """Refuse inconsistent column metadata before inferring its nullability."""
        self._check_encrypted(name, python_type=python_type, column_type=column_type)
        self._check_fill_sources(name)
        self._check_now_fills(name, python_type=python_type, column_type=column_type)
        if self.fill_on_create is not None and runtime_default is not msgspec.UNSET:
            raise InvalidType(f"{name}: a creation fill requires an UNSET default")
        if self.primary_key and self.nullable:
            raise InvalidType(f"{name}: primary key cannot be nullable")
        self._check_creation_type(
            name, python_type=python_type, primary_key_count=primary_key_count
        )
        if (
            not self.primary_key
            and not self.is_store_filled
            and self.nullable is not None
            and self.nullable != admits_none
        ):
            raise InvalidType(f"{name}: nullable contradicts the annotation")

    def _check_encrypted(
        self, name: str, *, python_type: type, column_type: ColumnType | None
    ) -> None:
        """Refuse an encrypted column that is not text or declares what needs its plain value."""
        if column_type is None or column_type.kind is not ColumnKind.ENCRYPTED_TEXT:
            return
        if python_type is not str:
            raise InvalidType(f"{name}: an encrypted column requires str or str | None")
        options = (
            ("primary_key", self.primary_key),
            ("unique", self.unique),
            ("index", self.index),
            ("foreign_key", self.foreign_key is not None),
            ("scope", self.scope is not None),
            ("derived", self.derived is not None),
            ("server_default", self.server_default is not None),
        )
        refused = next((option for option, is_declared in options if is_declared), None)
        if refused is not None:
            raise InvalidType(f"{name}: an encrypted column cannot declare {refused}")

    def _check_fill_sources(self, name: str) -> None:
        """Refuse an unsupported update fill and more than one producer of the created value."""
        if self.server_onupdate is not None and self.fill_on_update is None:
            raise InvalidType(f"{name}: server_onupdate only supports NOW")
        producers = sum(
            (self.derived is not None, self.autoincrement, self.server_default is not None)
        )
        if producers > 1:
            raise InvalidType(
                f"{name}: derived, autoincrement and server_default are mutually exclusive"
            )

    def _check_now_fills(
        self, name: str, *, python_type: type, column_type: ColumnType | None
    ) -> None:
        """Refuse a NOW fill on a key or derived field, or on a column that holds no time."""
        update = self.fill_on_update
        if update is not None and (self.primary_key or self.derived is not None):
            raise InvalidType(
                f"{name}: primary-key and derived fields cannot declare server_onupdate"
            )
        creation = self.fill_on_create
        if creation is StoreFill.NOW and self.primary_key:
            raise InvalidType(f"{name}: primary key cannot declare a NOW creation fill")
        if StoreFill.NOW not in (creation, update):
            return
        kind = _NOW_COLUMN_KINDS.get(python_type)
        if kind is None or (column_type is not None and column_type.kind != kind):
            raise InvalidType(
                f"{name}: NOW requires date, time or datetime matching the column type"
            )

    def _check_creation_type(self, name: str, *, python_type: type, primary_key_count: int) -> None:
        """Refuse a generated creation value whose column cannot hold it."""
        creation = self.fill_on_create
        if creation is StoreFill.GENERATED_ID:
            if not self.primary_key:
                raise InvalidType(f"{name}: autoincrement requires a primary key")
            if python_type is not int:
                raise InvalidType(f"{name}: autoincrement requires int")
        if creation is StoreFill.OBJECT_ID and (
            not self.primary_key or primary_key_count != 1 or python_type is not str
        ):
            raise InvalidType(f"{name}: OBJECT_ID requires a str primary key")
        if creation is StoreFill.UUID4 and python_type not in (str, UUID):
            raise InvalidType(f"{name}: UUID4 requires str or UUID")

    def with_inferred_nullability(self, annotation_nullable: bool) -> Field:
        """Resolve an undeclared ``nullable`` from the annotation; primary keys stay NOT NULL."""
        if self.nullable is not None:
            return self
        nullable = not self.primary_key and annotation_nullable
        return replace(self, nullable=nullable)

    def with_struct_default(self, struct_default: Any) -> Field:
        """Use the struct default when it supplies one and the field has none."""
        if self.default is not msgspec.UNSET:
            return self
        if struct_default is msgspec.NODEFAULT:
            return self
        return replace(self, default=struct_default)


@dataclass(frozen=True, slots=True)
class ColumnFieldSpec:
    """Column declaration object for ``BaseModel`` class attributes."""

    column_type: ColumnType | None = None
    field: Field = dataclass_field(default_factory=Field)


def ColumnField(
    column_type: ColumnType | None = None,
    *,
    primary_key: bool = False,
    unique: bool = False,
    index: bool = False,
    nullable: bool | None = None,
    autoincrement: bool = False,
    server_default: ServerDefault | None = None,
    server_onupdate: ServerOnUpdate | str | None = None,
    foreign_key: str | None = None,
    on_delete: OnDelete | None = None,
    default: Any = msgspec.UNSET,
    length: int | None = None,
    db_type: ColumnType | None = None,
    derived: KeyHash | None = None,
) -> Any:
    """Declare column metadata without using explicit ``Annotated`` syntax.

    ``derived`` marks a field the model and the repository fill from the
    model's ``__business_key__`` with that formula: the single primary-key
    field and, beside a derived primary key, any other ``str`` field.

    A callable ``default`` is called for each instance that needs the default value.
    """
    selected_type = db_type or column_type
    return cast(
        Any,
        ColumnFieldSpec(
            column_type=selected_type,
            field=Field(
                primary_key=primary_key,
                unique=unique,
                index=index,
                nullable=nullable,
                autoincrement=autoincrement,
                server_default=server_default,
                server_onupdate=server_onupdate,
                foreign_key=foreign_key,
                on_delete=on_delete,
                default=default,
                length=length,
                derived=derived,
            ),
        ),
    )


def CreatedAtField() -> Any:
    """Declare the column the store stamps with the time of the row's insertion."""
    return ColumnField(server_default=ServerDefault.NOW)


def UpdatedAtField() -> Any:
    """Declare the column the store stamps with the time of the row's insertion and every update."""
    return ColumnField(server_default=ServerDefault.NOW, server_onupdate=ServerOnUpdate.NOW)


def EncryptedField(*, nullable: bool | None = None, default: Any = msgspec.UNSET) -> Any:
    """Declare a ``str`` or ``str | None`` column the store holds encrypted.

    The column cannot be a key, unique, indexed, scoped or partitioned, and it
    cannot be filtered or sorted on. A callable ``default`` is called for each
    instance that needs the default value.
    """
    return ColumnField(ColumnType(ColumnKind.ENCRYPTED_TEXT), nullable=nullable, default=default)


def ScopedField(
    column_type: ColumnType | None = None,
    *,
    scope: str,
    on: Reach = "both",
    elevable: bool = False,
    boundary: bool = False,
    primary_key: bool = False,
    nullable: bool | None = None,
    foreign_key: str | None = None,
    on_delete: OnDelete | None = None,
    length: int | None = None,
    db_type: ColumnType | None = None,
) -> Any:
    """Declare the column that scopes the rows of a ``RowScoped`` model.

    ``scope`` names the session value the column is compared with; ``on`` limits
    the comparison to reads or writes, and ``elevable`` lets an authorized
    execution lift a write-only scope within the table's boundary. ``boundary``
    names the table's boundary scope, which no flag opens; without it the one
    scope that applies to reads and writes and is not elevable is the boundary.
    """
    selected_type = db_type or column_type
    return cast(
        Any,
        ColumnFieldSpec(
            column_type=selected_type,
            field=Field(
                primary_key=primary_key,
                nullable=nullable,
                foreign_key=foreign_key,
                on_delete=on_delete,
                length=length,
                scope=scope,
                on=on,
                elevable=elevable,
                boundary=boundary,
            ),
        ),
    )
