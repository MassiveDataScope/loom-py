"""The entry points of the environment as it was at session start, read once per process."""

from __future__ import annotations

import functools

from loom.core.plugins.entrypoints import InstalledEntryPoints


@functools.cache
def environment_entry_points() -> InstalledEntryPoints:
    """What the ``installed`` fixture holds, for the helpers no fixture reaches.

    The fixture is autouse and session-scoped, so this is read at session start.
    """
    return InstalledEntryPoints.read()
