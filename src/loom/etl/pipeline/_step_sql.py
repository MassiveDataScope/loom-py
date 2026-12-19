"""StepSQL — SQL-first ETL step.

Declares the transformation as SQL text instead of implementing a Python
``execute()`` body. SQL is rendered by the step, then executed by the runtime
reader backend (Spark/Polars) via ``SQLExecutor.execute_sql``.

Internal — not part of the public API surface, exposed via ``loom.etl``.
"""

from __future__ import annotations

import typing
from typing import Any, ClassVar, Generic, TypeVar, cast

from loom.core.errors import InvalidType
from loom.etl.pipeline._sql import resolve_sql
from loom.etl.pipeline._step import ETLStep

ParamsT = TypeVar("ParamsT")
FrameT = TypeVar("FrameT")


class StepSQL(ETLStep[ParamsT], Generic[ParamsT, FrameT]):
    """SQL-first ETL step — transformation declared as SQL, not Python.

    Declare ``sql`` as a class variable (static SQL) or a ``@staticmethod``
    that receives params and returns a SQL string (dynamic SQL).

    Sources still support ``.where()`` for pre-filtering before the frame
    is registered as a view.  Target write modes work identically to
    :class:`~loom.etl.ETLStep`.

    .. warning::
        Avoid interpolating raw string params directly.  Use
        ``FromTable.where()`` for source-level filtering instead.
    """

    sql: ClassVar[str]

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        params_type, frame_type = cls._declared_types()
        if params_type is not None:
            cls._params_type = params_type
        if frame_type is not None:
            cls._annotate_execute(frame_type)

    def execute(self, params: Any, **frames: Any) -> Any:
        _ = params
        _ = frames
        raise NotImplementedError(
            f"{type(self).__qualname__} is a SQL step. "
            "It is executed by ETLExecutor via SQLExecutor.execute_sql()."
        )

    def render_sql(self, params: Any) -> str:
        """Render SQL for current params instance.

        Raises:
            InvalidType: When ``sql`` is callable and does not return text.
        """
        raw: Any = type(self).sql
        query = raw(params) if callable(raw) else resolve_sql(raw, params)
        if not isinstance(query, str):
            raise InvalidType(
                f"{type(self).__qualname__}.sql must return str, got {type(query)!r}."
            )
        return query

    @classmethod
    def _declared_types(cls) -> tuple[type | None, type | None]:
        """The params and frame types of ``StepSQL[ParamsT, FrameT]``, when declared."""
        for base in getattr(cls, "__orig_bases__", ()):
            if getattr(base, "__origin__", None) is StepSQL:
                args = typing.get_args(base)
                params_t = cast(type, args[0]) if len(args) > 0 else None
                frame_t = cast(type, args[1]) if len(args) > 1 else None
                return params_t, frame_t
        return None, None

    @classmethod
    def _annotate_execute(cls, return_type: type) -> None:
        """Give the class its own ``execute()`` annotated with *return_type*."""

        def execute(self: Any, params: Any, **frames: Any) -> Any:
            return StepSQL.execute(self, params, **frames)

        execute.__annotations__["return"] = return_type
        cls.execute = execute  # type: ignore[method-assign]
