from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, assert_never

from loom.core.command.base import Command
from loom.core.command.introspection import CommandFields
from loom.core.errors import InvalidValue
from loom.core.expr.eval import resolve_path
from loom.core.model.base import BaseModel

FieldRoot = type[Command] | type[BaseModel] | str


class PredicateOp(StrEnum):
    OR = "or"
    AND = "and"

    def combine(self, results: Iterable[bool]) -> bool:
        """Reduce ``results`` with this operator: any for OR, all for AND."""
        match self:
            case PredicateOp.OR:
                return any(results)
            case PredicateOp.AND:
                return all(results)
            case _:
                assert_never(self)


@dataclass(frozen=True, slots=True)
class FieldRef:
    """Declarative reference to a field path on a command (or loaded alias)."""

    root: FieldRoot
    path: tuple[str, ...]

    def __getattr__(self, item: str) -> FieldRef:
        if item.startswith("_"):
            raise AttributeError(item)
        return FieldRef(root=self.root, path=(*self.path, item))

    def __or__(self, other: FieldRef | FieldExpr) -> FieldExpr:
        return FieldExpr(PredicateOp.OR, self, other)

    def __and__(self, other: FieldRef | FieldExpr) -> FieldExpr:
        return FieldExpr(PredicateOp.AND, self, other)

    @property
    def leaf(self) -> str:
        leaf = next(reversed(self.path), None)
        if leaf is None:
            raise InvalidValue("FieldRef.path cannot be empty.")
        return leaf

    def resolve(self, command: Command) -> Any:
        """Return the value this reference holds in ``command``."""
        return resolve_path(command, self.path)

    def is_present(self, command: Command, fields_set: frozenset[str]) -> bool:
        """Return ``True`` when the referenced field has a value.

        For a patch field, presence is whether the caller set it
        (``fields_set``); otherwise, whether its value is not ``None``.
        """
        if (
            isinstance(self.root, type)
            and issubclass(self.root, Command)
            and self.leaf in CommandFields.of(self.root).patch
        ):
            return self.leaf in fields_set
        return self.resolve(command) is not None


@dataclass(frozen=True, slots=True)
class FieldExpr:
    """Boolean expression over field references used by DSL predicates."""

    op: PredicateOp
    left: FieldRef | FieldExpr
    right: FieldRef | FieldExpr

    def __or__(self, other: FieldRef | FieldExpr) -> FieldExpr:
        return FieldExpr(PredicateOp.OR, self, other)

    def __and__(self, other: FieldRef | FieldExpr) -> FieldExpr:
        return FieldExpr(PredicateOp.AND, self, other)

    def is_present(self, command: Command, fields_set: frozenset[str]) -> bool:
        """Evaluate the ``|`` / ``&`` combination of its references for presence."""
        return self.op.combine(
            side.is_present(command, fields_set) for side in (self.left, self.right)
        )


class _FieldRefFactory:
    __slots__ = ("_root",)

    def __init__(self, root: FieldRoot) -> None:
        self._root = root

    def __getattr__(self, item: str) -> FieldRef:
        if item.startswith("_"):
            raise AttributeError(item)
        return FieldRef(root=self._root, path=(item,))


def field_ref(
    root: FieldRoot,
) -> Any:
    """Build a typed field-reference factory.

    Example:
        ``F(UpdateUserCommand).birthdate``
    """
    return _FieldRefFactory(root)


F = field_ref
