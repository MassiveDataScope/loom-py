"""What a rule or a compute reads before its function runs."""

from __future__ import annotations

from collections.abc import Collection, Iterator, Mapping
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import Any, Final, get_origin
from uuid import UUID

import msgspec

from loom.core.command.base import Command
from loom.core.errors import InvalidUse, UnknownKey
from loom.core.model.inference import Annotation
from loom.core.use_case.field_ref import FieldExpr, FieldRef

_PLAIN_TYPES: Final = frozenset(
    {str, int, float, bool, bytes, date, datetime, time, timedelta, Decimal, UUID}
)
"""Types whose instances hold no name beyond the ones of the class; a subclass, such as an
enum, may hold more."""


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
        required: Field whose presence the function itself checks; not passed to it.
    """

    command_sources: tuple[FieldRef, ...] = ()
    param_names: tuple[str, ...] = ()
    include_command: bool = False
    include_fields_set: bool = False
    predicate: FieldRef | FieldExpr | None = None
    required: FieldRef | None = None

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
        for reference in (
            *self.command_sources,
            *self._references_of(self.predicate),
            *self._references_of(self.required),
        ):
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
        """Why *reference* names nothing in *command_type*.

        A path is followed through structs and ends at a plain value; anything else,
        such as a ``dict`` or a union of structs, may hold any name.
        """
        owner: Any = command_type
        for name in reference.path:
            known = get_origin(owner) or owner
            is_struct = isinstance(known, type) and issubclass(known, msgspec.Struct)
            if not is_struct and known not in _PLAIN_TYPES:
                return None
            if name not in dir(known):
                written = ".".join((f"F({command_type.__name__})", *reference.path))
                return f"{written}: {known.__name__} has no field {name!r}"
            if not is_struct:
                return None
            types = {field.name: field.type for field in msgspec.structs.fields(owner)}
            owner = Annotation(types.get(name)).column_base.annotation
        return None


__all__ = ["CommandReads"]
