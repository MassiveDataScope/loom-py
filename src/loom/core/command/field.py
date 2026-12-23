from __future__ import annotations

from dataclasses import dataclass
from typing import Annotated, Any, TypeAlias, TypeVar, get_args, get_origin

import msgspec

T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class CommandField:
    """Metadata descriptor for command fields.

    Args:
        calculated: Field is computed by the engine, not user-supplied.
        internal: Field is set by infrastructure, not user-supplied.
        patch: Field supports patch semantics (missing vs explicit null/value).
        default: Optional field default.
    """

    calculated: bool = False
    internal: bool = False
    patch: bool = False
    default: Any = msgspec.UNSET

    @staticmethod
    def from_annotation(annotation: Any) -> CommandField | None:
        """Return the first marker carried by an annotated command field."""
        if get_origin(annotation) is Annotated:
            return next(
                (marker for marker in get_args(annotation)[1:] if isinstance(marker, CommandField)),
                None,
            )
        return None


Patch: TypeAlias = Annotated[
    T | None | msgspec.UnsetType,
    CommandField(patch=True),
]
Internal: TypeAlias = Annotated[
    T | None,
    CommandField(internal=True),
]
Computed: TypeAlias = Annotated[
    T | None,
    CommandField(calculated=True),
]
