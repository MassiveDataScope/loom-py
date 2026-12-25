"""The one place a declaration naming a table, by reference or by model, is normalised."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, ClassVar, TypeAlias

from loom.core.model import BaseModel
from loom.core.model.introspection import ModelConstraints, ModelDeclaration
from loom.core.routing import LogicalRef
from loom.etl.declarative._located import LocatedSpec
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.event import ETLKey
from loom.etl.schema import ModelTable

if TYPE_CHECKING:
    from loom.etl.declarative.expr._params import ParamExpr

TableDeclaration: TypeAlias = str | LogicalRef | TableRef | type[BaseModel]
"""What a builder accepts to name a table: a reference, or a model that names its own."""


@dataclass(frozen=True, slots=True)
class DeclaredTable:
    """A table as a step declares it: its reference and, for a model, the model.

    The model is translated to lake types by the compiler, which refuses what the
    lake cannot store; a declaration only names it.

    Args:
        ref: Logical reference the table is routed by.
        model: The model the declaration named, ``None`` for a reference.
    """

    ref: TableRef
    model: type[BaseModel] | None = None

    @classmethod
    def from_declaration(cls, declaration: TableDeclaration) -> DeclaredTable:
        """Normalise *declaration*; a model resolves to its ``__tablename__``.

        Raises:
            InvalidType: A model declares no ``__tablename__``.
        """
        if isinstance(declaration, TableRef):
            return cls(declaration)
        if isinstance(declaration, (str, LogicalRef)):
            return cls(TableRef(declaration))
        return cls(TableRef(ModelDeclaration(declaration).table_name), declaration)

    @property
    def partition_columns(self) -> tuple[str, ...]:
        """The partition columns the model declares, ``()`` without a model.

        Raises:
            InvalidType: The model's ``__partition_by__`` is not a tuple of strings.
            InvalidValue: The model's ``__partition_by__`` is empty or repeats a column.
        """
        return () if self.model is None else ModelConstraints(self.model).partition_columns()


@dataclass(frozen=True)
class ModelBoundSpec(LocatedSpec):
    """What every table spec shares: the table it names, and the model it was declared with.

    Args:
        table_ref: Logical table reference.
        model: The model the target named, ``None`` for a plain reference. The compiler
            translates it to lake types and refuses what the lake cannot store.
    """

    location_key: ClassVar[ETLKey | None] = ETLKey.TABLE

    table_ref: TableRef = field(kw_only=True)
    model: type[BaseModel] | None = field(default=None, kw_only=True)

    @property
    def location(self) -> str:
        """The logical reference of the table."""
        return self.table_ref.ref

    @property
    def model_table(self) -> ModelTable | None:
        """The lake table of the model: translated once per class, at compile time."""
        return None if self.model is None else ModelTable.from_model(self.model)

    @property
    def declared_columns(self) -> Mapping[str, tuple[str, ...]]:
        """The model columns this spec names, by the argument that names them."""
        return {}

    @property
    def declared_params(self) -> tuple[ParamExpr, ...]:
        """The run parameter references this spec names."""
        return ()
