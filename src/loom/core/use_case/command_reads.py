"""What a rule or a compute reads before its function runs."""

from __future__ import annotations

from collections.abc import Collection, Iterator, Mapping
from dataclasses import dataclass
from typing import Any

import msgspec

from loom.core.command.base import Command
from loom.core.errors import InvalidUse, UnknownKey
from loom.core.model.inference import Annotation
from loom.core.use_case.field_ref import FieldExpr, FieldRef


@dataclass(frozen=True, slots=True, kw_only=True)
class CommandReads:
    """The values a rule or a compute takes from the command and the ``execute`` parameters.

    The compiler asks :meth:`problem` once, at start-up, whether they exist; each
    execution then reads them with :meth:`values`.

    Args:
        command_sources: Command fields whose values are passed to the function.
        param_names: ``execute`` parameters whose values are passed after them.
        include_command: Pass the command as the first argument.
        include_fields_set: Pass the set of fields the caller provided.
        predicate: The function runs only when this field or expression is present.
    """

    command_sources: tuple[FieldRef, ...] = ()
    param_names: tuple[str, ...] = ()
    include_command: bool = False
    include_fields_set: bool = False
    predicate: FieldRef | FieldExpr | None = None

    def applies_to(self, command: Command, fields_set: frozenset[str]) -> bool:
        """Whether the predicate, if any, is present in *command*."""
        return self.predicate is None or self.predicate.is_present(command, fields_set)

    def values(
        self,
        command: Command,
        fields_set: frozenset[str],
        context: Mapping[str, object] | None,
    ) -> list[Any]:
        """The arguments of the function, in order.

        Raises:
            InvalidUse: When it reads parameters and no *context* is given.
            UnknownKey: When *context* lacks a parameter it reads.
        """
        values: list[Any] = []
        if self.include_command:
            values.append(command)
        if self.include_fields_set:
            values.append(fields_set)
        values.extend(source.resolve(command) for source in self.command_sources)
        if not self.param_names:
            return values
        if context is None:
            raise InvalidUse("from_params(...) requires runtime context.")
        if missing := [name for name in self.param_names if name not in context]:
            raise UnknownKey(f"Missing runtime context keys: {', '.join(missing)}")
        values.extend(context[name] for name in self.param_names)
        return values

    def problem(self, command_type: type[Any], param_names: Collection[str]) -> str | None:
        """Why a declared value cannot be read, or ``None`` when all of them can."""
        for reference in (*self.command_sources, *self._references_of(self.predicate)):
            if (problem := self._reference_problem(reference, command_type)) is not None:
                return problem
        for name in self.param_names:
            if name not in param_names:
                return f"from_params({name!r}): execute has no parameter {name!r}"
        return None

    @staticmethod
    def _references_of(predicate: FieldRef | FieldExpr | None) -> Iterator[FieldRef]:
        if isinstance(predicate, FieldExpr):
            yield from CommandReads._references_of(predicate.left)
            yield from CommandReads._references_of(predicate.right)
        elif predicate is not None:
            yield predicate

    @staticmethod
    def _reference_problem(reference: FieldRef, command_type: type[Any]) -> str | None:
        """Why *reference* names nothing in *command_type*; only struct types are followed."""
        owner: Any = command_type
        for name in reference.path:
            if not (isinstance(owner, type) and issubclass(owner, msgspec.Struct)):
                return None
            if not hasattr(owner, name):
                written = ".".join((f"F({command_type.__name__})", *reference.path))
                return f"{written}: {owner.__name__} has no field {name!r}"
            types = {field.name: field.type for field in msgspec.structs.fields(owner)}
            owner = Annotation(types.get(name)).without_optional
        return None


__all__ = ["CommandReads"]
