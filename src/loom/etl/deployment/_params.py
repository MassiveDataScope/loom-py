"""The parameters of a run: from what a launcher sends to the pipeline's params type."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, date, datetime, time
from typing import Any, Final, get_type_hints

import msgspec

from loom.core.model.inference import Annotation
from loom.etl.deployment._placeholders import resolve_placeholder

COMPACT_TIMESTAMP: Final = "%Y%m%dT%H%M%S"
"""Format of an instant inside a name."""


def resolve_run_params(
    raw: Mapping[str, Any],
    params_type: type[msgspec.Struct],
    *,
    anchor: datetime | None,
) -> msgspec.Struct:
    """Resolve the placeholders in *raw* against *anchor* and decode the result.

    Args:
        raw: Parameters of the run, control keys already removed.
        params_type: Struct the parameters decode into.
        anchor: Instant the placeholders count from, or ``None`` for now.

    Returns:
        The decoded parameters.
    """
    resolved = {key: resolve_placeholder(value, anchor=anchor) for key, value in raw.items()}
    return msgspec.convert(normalize_datetime_fields(resolved, params_type), type=params_type)


def coerce_to_utc(value: Any) -> Any:
    """Promote a ``datetime``, a ``date`` or an ISO string to a tz-aware ``datetime``.

    A naive value is read as UTC and a ``date`` as its midnight there; an
    offset-bearing value keeps its offset, and therefore its instant.
    Returns *value* unchanged when it is already a tz-aware ``datetime``,
    when it is a string that does not parse as an ISO datetime, and when it
    is any other value.
    """
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value
    if isinstance(value, date):
        return datetime.combine(value, time.min, tzinfo=UTC)
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            return value
        return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed
    return value


def normalize_datetime_fields(
    resolved: dict[str, Any],
    params_type: type[msgspec.Struct],
) -> dict[str, Any]:
    """Coerce the fields *params_type* declares as ``datetime`` into tz-aware values.

    Args:
        resolved: Parameter mapping with placeholders already resolved.
        params_type: ``msgspec.Struct`` describing the expected field types.

    Returns:
        A new dict whose datetime-typed entries went through
        :func:`coerce_to_utc`; every other value passes through unchanged.
    """
    hints = get_type_hints(params_type)
    datetime_fields = {
        field.name
        for field in msgspec.structs.fields(params_type)
        if Annotation(hints.get(field.name)).admits(datetime)
    }
    if not datetime_fields:
        return resolved
    return {
        key: coerce_to_utc(value) if key in datetime_fields else value
        for key, value in resolved.items()
    }


def render_value(value: Any) -> str:
    """Return *value* as text: a date or datetime compactly, an aware one in UTC."""
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.astimezone(UTC).strftime(COMPACT_TIMESTAMP)
    if isinstance(value, datetime | date):
        return value.strftime(COMPACT_TIMESTAMP)
    return str(value)


def unit_of_work(value: Any) -> str:
    """Return *value* as the text that tells one unit of work from the others.

    A date or datetime is rendered compactly and in lower case, as a run key needs
    it, by its UTC instant and with any fraction of a second, so two different
    instants never share a text.
    """
    rendered = render_value(value)
    if not isinstance(value, date):
        return rendered
    fraction = f"{value:_%f}" if isinstance(value, datetime) and value.microsecond else ""
    return rendered.lower() + fraction


__all__ = [
    "COMPACT_TIMESTAMP",
    "coerce_to_utc",
    "normalize_datetime_fields",
    "render_value",
    "resolve_run_params",
    "unit_of_work",
]
