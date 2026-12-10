"""The composition checks of loom's core, which every entry point runs.

A :class:`~loom.core.checks.CompositionCheck` needs more than the configuration.
This list holds only the ones whose producer lives in ``loom.core`` and needs
nothing but the configuration and the installed entry points; a transport adds
its own beside it.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from loom.core.checks import CompositionCheck
from loom.core.discovery.checks import EmptyEntryPointGroups

if TYPE_CHECKING:
    from loom.core.config.context import ConfigContext
    from loom.core.plugins.entrypoints import InstalledEntryPoints


@dataclass(frozen=True, slots=True, kw_only=True)
class CoreCompositionChecks:
    """The core producers bound to the configuration and installed entry points.

    Attributes:
        config: The configuration whose paths the checks judge.
        installed: The entry points available to the checks.
    """

    config: ConfigContext
    installed: InstalledEntryPoints

    def checks(self) -> tuple[CompositionCheck, ...]:
        """List checks produced in core using only config and installed; none has run."""
        return (EmptyEntryPointGroups(self.config, self.installed).as_check(),)


__all__ = ["CoreCompositionChecks"]
