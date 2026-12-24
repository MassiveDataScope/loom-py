from __future__ import annotations

from collections.abc import Callable, Collection
from dataclasses import dataclass, replace
from typing import Any, TypeVar, override

import msgspec

from loom.core.command.base import Command
from loom.core.errors import InvalidValue
from loom.core.use_case.command_reads import CommandReads
from loom.core.use_case.field_ref import FieldExpr, FieldRef

CommandT = TypeVar("CommandT", bound=Command)


ComputeFn = Callable[[CommandT, frozenset[str]], CommandT]


@dataclass(frozen=True, slots=True)
class _ComputeSpec(CommandReads):
    target: FieldRef
    via: Callable[..., Any] | None = None

    @override
    def problem(self, command_type: type[Any], param_names: Collection[str]) -> str | None:
        """Why the target cannot be set, or a declared value cannot be read, or ``None``."""
        fields = getattr(command_type, "__struct_fields__", None)
        target = ".".join(self.target.path)
        if fields is not None and target not in fields:
            return f"Compute.set: {command_type.__name__} has no field {target!r}"
        return CommandReads.problem(self, command_type, param_names)

    def from_params(self, *names: str) -> _ComputeSpec:
        if not names:
            raise InvalidValue("Compute.from_params(...) requires at least one param name.")
        return replace(self, param_names=(*self.param_names, *names))

    def when_present(self, predicate: FieldRef | FieldExpr) -> _ComputeSpec:
        return replace(self, predicate=predicate)

    def __call__(
        self,
        command: Command,
        fields_set: frozenset[str],
        context: dict[str, object] | None = None,
    ) -> Command:
        if not self.applies_to(command, fields_set):
            return command
        args = self.values(command, fields_set, context)
        if self.via is None:
            if len(args) != 1:
                raise InvalidValue(
                    "Compute without via requires exactly one source. "
                    "Use from_command(F(...)) or provide via=..."
                )
            next_value = args[0]
        else:
            next_value = self.via(*args)

        return msgspec.structs.replace(command, **{self.target.leaf: next_value})


class _ComputeSetBuilder:
    __slots__ = ("_target",)

    def __init__(self, target: FieldRef) -> None:
        self._target = target

    def from_command(
        self,
        *sources: FieldRef,
        via: Callable[..., Any] | None = None,
    ) -> _ComputeSpec:
        if not sources:
            if via is None:
                raise InvalidValue(
                    "Compute.from_command() without fields requires via=... "
                    "to derive the target value."
                )
            return _ComputeSpec(
                target=self._target,
                include_command=True,
                via=via,
            )

        if len(sources) > 1 and via is None:
            raise InvalidValue("A via callable is required when multiple command fields are used.")

        return _ComputeSpec(
            target=self._target,
            command_sources=tuple(sources),
            via=via,
        )


class Compute:
    """Compute DSL namespace.

    Example:
        ``Compute.set(F(UpdateUser).slug).from_command(F(UpdateUser).name, via=slugify)``
    """

    @staticmethod
    def set(target: FieldRef) -> _ComputeSetBuilder:
        return _ComputeSetBuilder(target)
