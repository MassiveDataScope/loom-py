"""The name of an intermediate result, as its writers and readers share it."""

from __future__ import annotations

from loom.core.errors import InvalidValue


class TempName(str):
    """The name of an intermediate: lower case, without blanks around it.

    It also names the folder or file of the intermediate, so ``Sales`` and ``sales``
    are one intermediate on every disk.

    Args:
        name: The name as a step declares it.

    Raises:
        InvalidValue: When *name* is blank, ``.`` or ``..``, or has a ``/``.
    """

    __slots__ = ()

    def __new__(cls, name: str) -> TempName:
        normalized = name.strip().casefold()
        if normalized in {"", ".", ".."} or "/" in normalized:
            raise InvalidValue(
                f"{name!r} cannot name a temp: give it a name such as 'orders', without a '/'."
            )
        return super().__new__(cls, normalized)
