"""Where a declaration reads or writes, for the records and spans that name it."""

from __future__ import annotations

from typing import ClassVar

from loom.etl.event import EtlKey


class LocatedSpec:
    """A source or target that can say where its data is.

    Attributes:
        location_key: The log field its location goes under, ``None`` when no
            record names it.
    """

    location_key: ClassVar[EtlKey | None] = None

    @property
    def location(self) -> str | None:
        """The table or path as declared, ``None`` when the spec has neither."""
        return None

    @property
    def location_fields(self) -> dict[str, str]:
        """The log fields that name the location; empty when there is none."""
        if self.location_key is None or self.location is None:
            return {}
        return {self.location_key: self.location}


__all__ = ["LocatedSpec"]
