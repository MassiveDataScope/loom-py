"""Check of the discovery: ``loom.discovery.W001``, an entry-point group nothing provides.

A group of ``app.entry_points`` no installed distribution provides is a valid
state, so it is not an error. The check keeps a typo in a group name visible; a
group declared ``optional`` is not judged. It reads the groups as written and
resolves nothing; a group given by a placeholder, or that does not decode, is not
judged (the configuration load reports the latter).

It needs the installed entry points, which a deploy check does not receive, so it
is a :class:`~loom.core.checks.CompositionCheck` and no check set of an entry point.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

from loom.core.checks import CompositionCheck, Finding
from loom.core.config.entry_points import EntryPointGroup
from loom.core.config.keys import ConfigSection
from loom.core.discovery.scanner import PackageScanner

if TYPE_CHECKING:
    from loom.core.config.context import ConfigContext
    from loom.core.plugins.entrypoints import InstalledEntryPoints

EMPTY_ENTRY_POINT_GROUP_CHECK: Final = "loom.discovery.W001"
"""Id of the check warning about an ``app.entry_points`` group with no installed entry point."""

_ENTRY_POINTS_KEY: Final = f"{ConfigSection.APP}.entry_points"


@dataclass(frozen=True)
class EmptyEntryPointGroups:
    """The required groups of ``app.entry_points`` that no installed entry point provides.

    Attributes:
        config: The configuration whose groups are judged, read as written.
        installed: The entry points the groups are looked up in.
    """

    config: ConfigContext
    installed: InstalledEntryPoints

    def find(self) -> Finding | None:
        """Return the finding naming every such group, or ``None`` when there is none."""
        literal_groups = EntryPointGroup.from_literal_items(self.config.raw(_ENTRY_POINTS_KEY, []))
        scanner = PackageScanner(entry_points=literal_groups, installed=self.installed)
        empty = scanner.empty_groups()
        if not empty:
            return None
        named = ", ".join(repr(group) for group in empty)
        return Finding(
            message=f"{_ENTRY_POINTS_KEY} group {named} has no installed entry point.",
            hint="install the distribution that provides it, fix the group name, or silence "
            "the check when the group is optional.",
        )

    def as_check(self) -> CompositionCheck:
        """Return ``loom.discovery.W001``, the check of the ``app.entry_points`` path; not run."""
        return CompositionCheck(
            check_id=EMPTY_ENTRY_POINT_GROUP_CHECK, path=_ENTRY_POINTS_KEY, find=self.find
        )


__all__ = ["EMPTY_ENTRY_POINT_GROUP_CHECK", "EmptyEntryPointGroups"]
