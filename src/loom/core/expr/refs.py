"""Path reference builders for expression DSLs."""

from __future__ import annotations

from typing import Any

from loom.core.errors import InvalidValue
from loom.core.expr.nodes import BetweenExpr, CompareOps, PathSegment
from loom.core.model import LoomFrozenStruct


class PathRef(CompareOps, LoomFrozenStruct, frozen=True):
    """Reference to a path under a named expression root.

    Args:
        root: Root identifier interpreted by module-specific evaluators.
        path: Path segments under the root.
    """

    root: str
    path: tuple[PathSegment, ...] = ()

    def __getattr__(self, name: str) -> PathRef:
        if name.startswith("_"):
            raise AttributeError(name)
        return PathRef(root=self.root, path=(*self.path, name))

    def __getitem__(self, key: str | int) -> PathRef:
        return PathRef(root=self.root, path=(*self.path, key))

    def between(self, low: Any, high: Any) -> BetweenExpr:
        """Return inclusive range expression."""
        return BetweenExpr(ref=self, low=low, high=high)

    def __hash__(self) -> int:
        return hash((self.root, self.path))


class RootRef:
    """Factory for root-scoped :class:`PathRef` objects."""

    __slots__ = ("_root",)

    def __init__(self, root: str) -> None:
        if not root.strip():
            raise InvalidValue("RootRef.root must be a non-empty string.")
        self._root = root

    @property
    def root(self) -> str:
        """Root identifier."""
        return self._root

    def __getattr__(self, name: str) -> PathRef:
        if name.startswith("_"):
            raise AttributeError(name)
        return PathRef(root=self._root, path=(name,))

    def __getitem__(self, key: str | int) -> PathRef:
        return PathRef(root=self._root, path=(key,))


__all__ = ["PathRef", "RootRef"]
