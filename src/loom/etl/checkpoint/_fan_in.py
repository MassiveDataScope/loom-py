"""What the parts of one fan-in intermediate have in common on every engine."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from loom.core.errors import InvalidType


@dataclass(frozen=True, slots=True)
class FanInColumns:
    """The columns each writer of one fan-in intermediate gives.

    Args:
        name: Logical intermediate name.
        parts: The type of each column, one mapping for each writer.
        ignore_case: Whether the engine reads ``ID`` and ``id`` as one column.
    """

    name: str
    parts: Iterable[Mapping[str, object]]
    ignore_case: bool = False

    def require_agreement(self) -> None:
        """Refuse a column the writers give different types, instead of converting it.

        Raises:
            InvalidType: When two parts give one column different types, or different
                spellings while *ignore_case* is set.
        """
        seen: dict[str, tuple[str, object]] = {}
        for part in self.parts:
            for column, given in part.items():
                key = column.casefold() if self.ignore_case else column
                name, known = seen.setdefault(key, (column, given))
                if (column, given) != (name, known):
                    raise InvalidType(
                        f"The writers of IntoTemp({self.name!r}) do not agree on one column: "
                        f"{name!r} is {known} and {column!r} is {given}. "
                        "Give it one name and one type in every step."
                    )
