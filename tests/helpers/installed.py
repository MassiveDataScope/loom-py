"""The entry points of the environment as it was at session start, and one of an object at hand."""

from __future__ import annotations

import functools
from importlib.metadata import EntryPoint

from loom.core.authz.product import AUTHZ_ENTRY_POINT_GROUP
from loom.core.plugins.entrypoints import InstalledEntryPoints


@functools.cache
def environment_entry_points() -> InstalledEntryPoints:
    """What the ``installed`` fixture holds, for the helpers no fixture reaches.

    The fixture is autouse and session-scoped, so this is read at session start.
    """
    return InstalledEntryPoints.read()


class LoadedEntryPoint(EntryPoint):
    """An entry point of an object the test holds and no module attribute names.

    Args:
        name: Name it is registered under.
        group: Entry-point group.
        target: What ``load()`` returns, as is.
    """

    def __init__(self, name: str, group: str, target: object) -> None:
        owner = type(target)
        super().__init__(name, f"{owner.__module__}:{owner.__qualname__}", group)
        vars(self).update(target=target)

    @classmethod
    def with_authz(cls, installed: InstalledEntryPoints, target: object) -> InstalledEntryPoints:
        """Supply the authorization entry in an installed-entry snapshot."""
        return installed.with_entries(cls("product", AUTHZ_ENTRY_POINT_GROUP, target))

    def load(self) -> object:
        """Return the object given, importing nothing."""
        return vars(self)["target"]
