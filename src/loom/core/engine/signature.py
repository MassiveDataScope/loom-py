"""The ``execute`` signature of a use case or job, resolved once."""

from __future__ import annotations

import functools
import inspect
import operator
import typing
from dataclasses import dataclass
from typing import Any

from loom.core.engine.compilable import Compilable
from loom.core.engine.errors import CompilationError
from loom.core.model.inference import Annotation
from loom.core.use_case.markers import _CallerMarker
from loom.core.use_case.outcome import Created

_VARIADIC = (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)


@dataclass(frozen=True, slots=True)
class ExecuteParameter:
    """One named parameter of ``execute``.

    Args:
        name: The parameter name.
        annotation: Its resolved annotation; ``inspect.Parameter.empty`` when it declares none.
        default: Its default, a marker such as ``Input()`` included;
            ``inspect.Parameter.empty`` when it has none.
    """

    name: str
    annotation: Any
    default: object

    @property
    def binding_annotation(self) -> Any:
        """The type the executor binds it as: its annotation, or ``Any`` when it declares none."""
        return Any if self.annotation is inspect.Parameter.empty else self.annotation

    @property
    def is_required(self) -> bool:
        """Whether a caller must supply it: no default and no marker."""
        return self.default is inspect.Parameter.empty


@dataclass(frozen=True)
class ExecuteSignature:
    """The ``execute`` signature of a use case or job, resolved once.

    The only place loom resolves the annotations of ``execute``. Every
    composition that compiles or exposes the class reads it, so an annotation
    that cannot be resolved refuses start-up everywhere, with one message.
    """

    use_case: type[Compilable]

    @functools.cached_property
    def parameters(self) -> tuple[ExecuteParameter, ...]:
        """The named parameters in order, ``self`` and variadic ones left out.

        Raises:
            CompilationError: An annotation names something that cannot be resolved.
        """
        hints = self._hints
        signature = inspect.signature(self.use_case.execute)
        return tuple(
            ExecuteParameter(name, hints.get(name, param.annotation), param.default)
            for name, param in signature.parameters.items()
            if name != "self" and param.kind not in _VARIADIC
        )

    @functools.cached_property
    def result_types(self) -> tuple[Any, Any]:
        """The result type answered with the route's status, and the one answered with ``201``.

        The first is the result without ``Created``; the second is the type
        ``Created`` wraps, or ``None`` when the result names no ``Created``.

        Raises:
            CompilationError: An annotation cannot be resolved, or ``Created``
                appears more than once, is not parameterised, or wraps a type
                that is not another member of the result union.
        """
        result_type = self._hints.get("return", Any)
        members = Annotation(result_type).alternatives
        created = [m for m in members if m is Created or typing.get_origin(m) is Created]
        if not created:
            return result_type, None
        others = tuple(m for m in members if m not in created)
        wrapped = typing.get_args(created[0])
        if len(created) > 1 or not wrapped or wrapped[0] not in others:
            raise CompilationError(
                f"{self.use_case.__qualname__}.execute returns {result_type!r}: a use case "
                "that may create declares `T | Created[T]`, with one Created wrapping "
                "one of the other members of the result."
            )
        return functools.reduce(operator.or_, others), wrapped[0]

    @property
    def declares_caller(self) -> bool:
        """Whether a parameter of ``execute`` is marked ``Caller()``."""
        return any(isinstance(parameter.default, _CallerMarker) for parameter in self.parameters)

    def declares(self, name: str) -> bool:
        """Whether ``execute`` names a parameter *name*, annotated or not."""
        return any(parameter.name == name for parameter in self.parameters)

    def annotates(self, name: str) -> bool:
        """Whether ``execute`` names a parameter *name* and annotates it."""
        return any(
            parameter.name == name and parameter.annotation is not inspect.Parameter.empty
            for parameter in self.parameters
        )

    def path_param_annotation(self, name: str) -> Any:
        """The class path parameter *name* validates as: its ``execute`` annotation, or ``str``.

        ``str`` stands in when ``execute`` does not name the parameter, or names
        it with an annotation that is not a class, ``Any`` included.
        """
        declared = {parameter.name: parameter.annotation for parameter in self.parameters}
        base = Annotation(declared.get(name, str)).column_base.annotation
        is_class = isinstance(base, type) and base not in (Any, inspect.Parameter.empty)
        return base if is_class else str

    @functools.cached_property
    def _hints(self) -> dict[str, Any]:
        """The resolved annotations of ``execute``.

        Raises:
            CompilationError: An annotation names something that cannot be resolved.
        """
        try:
            return typing.get_type_hints(self.use_case.execute)
        except Exception as error:
            raise CompilationError(
                f"{self.use_case.__qualname__}.execute annotations cannot be resolved "
                f"({error}); import the names they use at runtime, not only under TYPE_CHECKING"
            ) from error


__all__ = ["ExecuteParameter", "ExecuteSignature"]
