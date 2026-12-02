from __future__ import annotations

from dataclasses import dataclass
from dataclasses import field as dataclass_field
from typing import Any, Literal, cast

import msgspec

from loom.core.model.enums import KeyFill, OnDelete, ServerDefault, ServerOnUpdate
from loom.core.model.keys import KeyHash
from loom.core.model.types import ColumnType

Reach = Literal["read", "write", "both"]


@dataclass(frozen=True, slots=True)
class Field:
    """Column constraint metadata stored inside ``Annotated[...]``.

    ``nullable`` left as ``None`` follows the annotation: the column is nullable
    when the field admits ``None`` and is not part of the primary key. A
    declared ``True`` or ``False`` overrides that.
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
    derived: KeyHash | None = None

    @property
    def key_fill(self) -> KeyFill | None:
        """How the store fills this column when it is a key, ``None`` when the frame supplies it."""
        if self.autoincrement:
            return KeyFill.AUTOINCREMENT
        if self.derived is not None:
            return KeyFill.DERIVED
        if self.server_default is not None:
            return KeyFill.SERVER_DEFAULT
        return None


@dataclass(frozen=True, slots=True)
class ColumnFieldSpec:
    """Column declaration object for ``BaseModel`` class attributes."""

    column_type: ColumnType | None = None
    field: Field = dataclass_field(default_factory=Field)

    def struct_default(self) -> Any:
        """Resolve runtime default assigned to a model field in class namespace."""
        if self.field.default is not msgspec.UNSET:
            return self.field.default
        if self.field.primary_key and self.field.autoincrement:
            return None
        return msgspec.UNSET

    @classmethod
    def column(
        cls,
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

        ``derived`` marks the single primary-key field the repository fills from the
        model's ``__business_key__`` with that formula.
        """
        selected_type = db_type or column_type
        return cast(
            Any,
            cls(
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

    @classmethod
    def created_at(cls) -> Any:
        """Declare the column the store stamps with the time of the row's insertion."""
        return cls.column(server_default=ServerDefault.NOW)

    @classmethod
    def updated_at(cls) -> Any:
        """Declare the column the store stamps on insertion and every update."""
        return cls.column(server_default=ServerDefault.NOW, server_onupdate=ServerOnUpdate.NOW)

    @classmethod
    def scoped(
        cls,
        column_type: ColumnType | None = None,
        *,
        scope: str,
        on: Reach = "both",
        elevable: bool = False,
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
        execution lift a write-only scope within the table's boundary.
        """
        selected_type = db_type or column_type
        return cast(
            Any,
            cls(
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
                ),
            ),
        )
