"""Validation of the process and step names a run selects."""

from __future__ import annotations

from typing import Any

from loom.core.errors import InvalidType, InvalidValue


def validate_stage_names(
    raw: Any,
    known: frozenset[str],
    *,
    field: str = "processes",
) -> tuple[str, ...] | None:
    """Validate a user-supplied list of process/step names against *known*.

    Args:
        raw: The untrusted value (a run parameter or a factory argument).
        known: Accepted names, taken from the compiled plan.
        field: Parameter name used in error messages.

    Returns:
        The names as a tuple, empty when *raw* is; ``None`` when *raw* is ``None``.

    Raises:
        TypeError: When *raw* is not ``list[str] | None``.
        ValueError: When any name is not in *known*.
    """
    if raw is None:
        return None
    if not isinstance(raw, (list, tuple)) or not all(isinstance(v, str) for v in raw):
        raise InvalidType(f"{field}: expected list[str] | None")
    requested = tuple(raw)
    unknown = [name for name in requested if name not in known]
    if unknown:
        raise InvalidValue(f"{field}: unknown names; known names are {sorted(known)}")
    return requested


__all__ = ["validate_stage_names"]
