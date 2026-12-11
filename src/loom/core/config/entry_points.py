"""The ``app.entry_points`` item: one entry-point group and whether it may be empty."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Final

from loom.core.config.keys import INTERPOLATION
from loom.core.errors import InvalidType, InvalidValue

_GROUP_KEY: Final = "group"
_OPTIONAL_KEY: Final = "optional"
_KEYS: Final = frozenset({_GROUP_KEY, _OPTIONAL_KEY})


class EntryPointGroup:
    """An entry-point group the application scans, required unless declared optional.

    Declared as a plain string (a required group) or as a mapping
    ``{group: <name>, optional: true}``. The scanner and its
    ``loom.discovery.W001`` finding read this object, so the shape is decoded once.

    Args:
        name: The entry-point group.
        is_optional: Whether the group may legitimately have no installed entry point.
    """

    __slots__ = ("is_optional", "name")

    def __init__(self, name: str, *, is_optional: bool = False) -> None:
        self.name = name
        self.is_optional = is_optional

    @classmethod
    def from_declared(cls, declared: object) -> EntryPointGroup:
        """Decode one item of ``app.entry_points``.

        Args:
            declared: A group name, or a mapping with ``group`` and optionally ``optional``.

        Raises:
            InvalidType: When the item has another shape, no group name, or an ``optional``
                that is not a boolean.
            InvalidValue: When the item has a key other than ``group`` and ``optional``.
        """
        if isinstance(declared, str):
            return cls(declared)
        if not isinstance(declared, Mapping):
            raise InvalidType("expected a group name or {group: <name>, optional: <bool>}")
        unknown = sorted(str(key) for key in declared if key not in _KEYS)
        if unknown:
            raise InvalidValue(
                f"an entry point group has an unknown key: use {_GROUP_KEY!r} and {_OPTIONAL_KEY!r}"
            )
        name = declared.get(_GROUP_KEY)
        if not isinstance(name, str):
            raise InvalidType(f"an entry point group needs a {_GROUP_KEY!r} name")
        is_optional = declared.get(_OPTIONAL_KEY, False)
        if not isinstance(is_optional, bool):
            raise InvalidType(f"{_OPTIONAL_KEY!r} must be true or false")
        return cls(name, is_optional=is_optional)

    @classmethod
    def from_literal_items(cls, declared: object) -> list[EntryPointGroup]:
        """Decode the groups of ``app.entry_points`` whose name is written out, in declared order.

        Args:
            declared: The value of ``app.entry_points`` as written, placeholders unresolved.

        Returns:
            The groups that decode and whose name holds no placeholder; none when
            *declared* is not a list.
        """
        if not isinstance(declared, list):
            return []
        groups: list[EntryPointGroup] = []
        for item in declared:
            try:
                group = cls.from_declared(item)
            except ValueError:
                continue
            if INTERPOLATION not in group.name:
                groups.append(group)
        return groups

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, EntryPointGroup):
            return NotImplemented
        return (self.name, self.is_optional) == (other.name, other.is_optional)

    def __hash__(self) -> int:
        return hash((self.name, self.is_optional))

    def __repr__(self) -> str:
        return f"EntryPointGroup({self.name!r}, is_optional={self.is_optional})"
