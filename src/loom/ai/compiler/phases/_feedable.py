"""Feedability proof shared by the output-hook and conversation phases.

A use case is feedable from a run when its compiled execution plan declares
no primitive parameters, one ``Input()`` whose type builds from a payload,
and every required, user-supplied Input name lies inside the set of names
the host offers.  ``internal`` and ``calculated`` command fields are
infrastructure-owned and never demanded; ``Caller()`` is injected by the
executor and never demanded either.

Use cases are compiled by the bootstrap before the agent compiler runs, so
the proof reads ``__execution_plan__`` and never calls the use-case compiler
itself — an uncompiled use case is a refusal, not a job.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

import msgspec

from loom.ai.declarative import UsecaseCapability
from loom.core.command.introspection import CommandFields
from loom.core.engine.compilable import Compilable


def is_granted(capabilities: Sequence[object], key: str) -> bool:
    """Whether a ``kind: usecase`` grant of the spec lists ``key``.

    Checked on the spec rather than on the compiled capability so the conflict
    is reported even when that grant fails on another key.
    """
    return any(
        key in capability.keys
        for capability in capabilities
        if isinstance(capability, UsecaseCapability)
    )


@dataclass(frozen=True, slots=True)
class InputFeedability:
    """Check whether the names offered by a run satisfy a use case's Input."""

    offered: frozenset[str]

    def check(self, use_case: type[Compilable]) -> tuple[frozenset[str], str | None]:
        """Return the Input's declared names, or an empty set and the refusal reason."""
        execution = use_case.__execution_plan__
        if execution is None:
            return frozenset(), "the use case is not compiled (no __execution_plan__)"
        if execution.param_bindings:
            names = ", ".join(binding.name for binding in execution.param_bindings)
            return (
                frozenset(),
                f"execute declares primitive parameters the run cannot bind: {names}",
            )
        if execution.input_binding is None:
            return frozenset(), "execute declares no Input()"
        command_type = execution.input_binding.command_type
        if not callable(getattr(command_type, "from_payload", None)):
            return frozenset(), "the Input type does not implement from_payload(payload)"

        declared = msgspec.structs.fields(command_type)
        fields = CommandFields.of(command_type)
        excluded = fields.by_name.keys() - fields.input.keys()
        extra = [
            field.name
            for field in declared
            if field.required and field.name not in excluded and field.name not in self.offered
        ]
        if extra:
            return frozenset(), (
                f"Input requires {', '.join(sorted(extra))} but the run offers only "
                f"{', '.join(sorted(self.offered))}"
            )
        return frozenset(field.name for field in declared), None
