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
    """

    name: str
    parts: Iterable[Mapping[str, object]]

    def require_one_type_each(self) -> None:
        """Refuse a column the writers give different types, instead of converting it.

        Raises:
            InvalidType: When two parts give one column different types.
        """
        types: dict[str, object] = {}
        for part in self.parts:
            for column, given in part.items():
                known = types.setdefault(column, given)
                if given != known:
                    raise InvalidType(
                        f"The writers of IntoTemp({self.name!r}) give column {column!r} "
                        f"different types: {known} and {given}. Cast it in one of the steps."
                    )
