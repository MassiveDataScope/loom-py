from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any, Protocol, Self, TypeVar

from loom.core.command.base import Command
from loom.core.errors import InvalidType, InvalidValue, RuleViolationError
from loom.core.use_case.command_reads import CommandReads
from loom.core.use_case.field_ref import FieldExpr, FieldRef

__all__ = [
    "Rule",
    "RuleFn",
]

CommandT = TypeVar("CommandT", bound=Command)


class RuleFn(Protocol):
    def __call__(
        self,
        command: Command,
        fields_set: frozenset[str],
        context: dict[str, object] | None = None,
    ) -> None: ...


class RuleBuilderFn(RuleFn, Protocol):
    def from_command(self, *sources: FieldRef) -> Self: ...
    def from_params(self, *names: str) -> Self: ...
    def when_present(self, predicate: FieldRef | FieldExpr) -> Self: ...


@dataclass(frozen=True, slots=True)
class Rule(CommandReads):
    """A command validation rule: an evaluator and where its arguments come from.

    Build rules with :meth:`check`, :meth:`forbid` and :meth:`require_present`.

    What it reads is declared in :class:`~loom.core.use_case.command_reads.CommandReads`.

    Args:
        evaluator: Returns the violation message (``str``), a ``RuleViolationError``,
            or ``None`` when the arguments are valid.
        field: Field a ``str`` violation is reported on.
    """

    evaluator: Callable[..., Any]
    field: str | None = None

    @classmethod
    def check(
        cls,
        *targets: FieldRef,
        via: Callable[..., str | RuleViolationError | None],
    ) -> Rule:
        """Validate fields with ``via``, which receives the targets' values.

        ``via`` returns the violation message (``str``), a ``RuleViolationError``, or
        ``None`` when the values are valid. Any other result, a ``bool``
        included, raises ``TypeError``.

        Raises:
            InvalidValue: When no target is given.
        """
        if not targets:
            raise InvalidValue("Rule.check(...) requires at least one target.")
        return cls(evaluator=via, field=targets[0].leaf, command_sources=tuple(targets))

    @classmethod
    def forbid(cls, condition: Callable[..., bool], *, message: str) -> Rule:
        """Report ``message`` when ``condition(command, fields_set)`` is ``True``."""

        def _violation(*args: Any) -> str | None:
            return message if condition(*args) is True else None

        return cls(evaluator=_violation, include_command=True, include_fields_set=True)

    @classmethod
    def require_present(
        cls,
        target: FieldRef,
        *,
        field: str | None = None,
        message: str | None = None,
    ) -> Rule:
        """Report a violation when ``target`` has no value in the command."""
        absent = message or f"{target.leaf} is required"

        def _violation(command: Command, fields_set: frozenset[str], *_: Any) -> str | None:
            return None if target.is_present(command, fields_set) else absent

        return cls(
            evaluator=_violation,
            field=field or target.leaf,
            command_sources=(target,),
            include_command=True,
            include_fields_set=True,
        )

    def from_command(self, *sources: FieldRef) -> Rule:
        """Pass these command fields' values, or the whole command when none is given."""
        if not sources:
            return replace(self, command_sources=(), include_command=True, include_fields_set=True)
        return replace(
            self,
            command_sources=tuple(sources),
            include_command=False,
            include_fields_set=False,
        )

    def from_params(self, *names: str) -> Rule:
        """Also pass these runtime context values.

        Raises:
            InvalidValue: When no name is given.
        """
        if not names:
            raise InvalidValue("Rule.from_params(...) requires at least one parameter name.")
        return replace(self, param_names=(*self.param_names, *names))

    def when_present(self, predicate: FieldRef | FieldExpr) -> Rule:
        """Run only when ``predicate`` is present in the command."""
        return replace(self, predicate=predicate)

    def __call__(
        self,
        command: Command,
        fields_set: frozenset[str],
        context: dict[str, object] | None = None,
    ) -> None:
        """Evaluate the rule against one command.

        Raises:
            RuleViolationError: When the evaluator reports a violation.
            InvalidType: When the evaluator returns anything else than a message,
                a ``RuleViolationError`` or ``None``.
            InvalidUse: When the rule reads runtime context and none is given.
            UnknownKey: When a runtime context key the rule reads is missing.
        """
        if not self.applies_to(command, fields_set):
            return
        result = self.evaluator(*self.values(command, fields_set, context))
        if result is not None:
            self._raise_outcome(result, command)

    def _raise_outcome(self, result: object, command: Command) -> None:
        if isinstance(result, RuleViolationError):
            raise result
        if isinstance(result, str):
            raise RuleViolationError(self._resolved_field(command), result)
        raise InvalidType(
            f"Rule.check on field '{self._resolved_field(command)}': the evaluator "
            f"returned {type(result).__name__}; return the violation message (str), "
            "a RuleViolationError, or None when the value is valid."
        )

    def _resolved_field(self, command: Command) -> str:
        candidates = (
            self.field,
            self.command_sources[0].leaf if self.command_sources else None,
            self.param_names[0] if self.param_names else None,
            self.predicate.leaf if isinstance(self.predicate, FieldRef) else None,
        )
        return next((c for c in candidates if c is not None), type(command).__name__)
