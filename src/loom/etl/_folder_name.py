"""Names that are safe to use as a folder or a file on any store."""

from __future__ import annotations

import re
from typing import Self

from loom.core.errors import InvalidValue

_PLAIN = re.compile(r"[a-z0-9_-][a-z0-9._-]*")


class FolderName(str):
    """A name that opens one folder and no other.

    Only plain characters are accepted: a store may read others as a path, a chain
    of URLs or a pattern, and reach the folders of others. Upper case is refused
    because some disks keep ``Sales`` and ``sales`` in one folder.

    Args:
        name: The name to check.

    Raises:
        InvalidValue: When *name* has any other character or starts with ``.``.
    """

    __slots__ = ()

    def __new__(cls, name: str) -> Self:
        if not _PLAIN.fullmatch(name):
            raise InvalidValue(
                f"{name!r} cannot name a checkpoint folder: use lower-case ASCII letters, "
                "digits, '-', '_' and '.', and do not start with '.'."
            )
        return super().__new__(cls, name)


class TempName(FolderName):
    """The name of an intermediate, as its writers and readers share it.

    Upper case and the blanks around it are ignored: ``" Sales "`` is ``"sales"``.
    """

    __slots__ = ()

    def __new__(cls, name: str) -> Self:
        return super().__new__(cls, name.strip().lower())
