"""Params proxy and expressions for the ETL declarative DSL."""

from __future__ import annotations

from typing import Any

from loom.etl.declarative.expr._predicate import _ColOps


class ParamExpr(_ColOps):
    """Lazy path expression capturing params field access."""

    __slots__ = ("_path",)

    def __init__(self, path: tuple[str, ...]) -> None:
        self._path = path

    @property
    def path(self) -> tuple[str, ...]:
        """Captured attribute path from params root."""
        return self._path

    def resolve(self, params: object) -> Any:
        """The value this path names on the run's params.

        Args:
            params: The concrete params instance of the run.

        Returns:
            The attribute reached by following the captured path from ``params``.

        Raises:
            AttributeError: When a segment of the path is not an attribute.
        """
        value: Any = params
        for segment in self._path:
            value = getattr(value, segment)
        return value

    def __getattr__(self, name: str) -> ParamExpr:
        if name.startswith("_"):
            raise AttributeError(name)
        return ParamExpr(self._path + (name,))

    def __hash__(self) -> int:
        return hash(self._path)

    def __repr__(self) -> str:
        return f"params.{'.'.join(self._path)}"


class _ParamProxy:
    """Module-level singleton that creates :class:`ParamExpr` on access."""

    __slots__ = ()

    def __getattr__(self, name: str) -> ParamExpr:
        if name.startswith("_"):
            raise AttributeError(name)
        return ParamExpr((name,))

    def __repr__(self) -> str:
        return "params"


params: _ParamProxy = _ParamProxy()
"""Declarative params proxy used in source/target DSL definitions."""


__all__ = ["ParamExpr", "params"]
