"""Agents in ETL steps: the Polars implementation of the agent runner port.

An island of the ``etl-polars`` extra: :mod:`loom.etl` never imports it, and
:meth:`loom.etl.runner.ETLRunner.from_yaml` loads it by module path only when the
config declares an ``ai:`` section.
"""

from __future__ import annotations

from dataclasses import dataclass
from importlib.metadata import EntryPoint
from pathlib import Path
from typing import Final

from loom.ai.abc import AgentEnginePlugin
from loom.ai.config import AiConfig
from loom.ai.etl._runner import PolarsAgentRunner
from loom.ai.registry import ENGINE_ENTRY_POINT_GROUP
from loom.core.config import ConfigContext, ConfigSection
from loom.core.plugins.entrypoints import InstalledEntryPoints

__all__ = ["PolarsAgentRunner", "agent_runner"]


_SPECS_ROOT: Final = f"{ConfigSection.AI}.root"


@dataclass(frozen=True, slots=True)
class _InstalledEngine:
    """Builds the engine plugin ``ai.engine`` names from the entry points of the root.

    Holds the entries registered under that name in the engine group and the
    names of the other engines, rather than the root's
    :class:`~loom.core.plugins.entrypoints.InstalledEntryPoints`: the runner
    holding it pickles whatever else is installed, and never reads the engine
    group of the process it runs in. The other names are there only to
    be listed when the engine is missing. A pickled entry point keeps its
    distribution as a path of the host that built the runner, so the
    distributions of a duplicate can be named only where that path exists:
    the root that validates the pipeline.
    """

    config: AiConfig
    entries: tuple[EntryPoint, ...]
    other_engines: tuple[str, ...]

    @classmethod
    def of(cls, config: AiConfig, installed: InstalledEntryPoints) -> _InstalledEngine:
        """Keep what *installed* registers for the engine *config* names, and the other names."""
        engines = installed.in_group(ENGINE_ENTRY_POINT_GROUP)
        return cls(
            config,
            entries=tuple(entry for entry in engines if entry.name == config.engine),
            other_engines=tuple(
                name for name in installed.names(ENGINE_ENTRY_POINT_GROUP) if name != config.engine
            ),
        )

    def __call__(self) -> AgentEnginePlugin:
        """Resolve the engine among the kept entries.

        The other engines are named only: their entries carry no target and
        are never loaded.
        """
        named_only = (EntryPoint(name, "", ENGINE_ENTRY_POINT_GROUP) for name in self.other_engines)
        return self.config.resolve_engine_plugin(
            installed=InstalledEntryPoints([*self.entries, *named_only])
        )


def agent_runner(
    context: ConfigContext, *, root: Path, installed: InstalledEntryPoints
) -> PolarsAgentRunner:
    """Build the agent runner of a pipeline config's ``ai:`` section.

    The ``ai.specs`` globs resolve against ``ai.root``, a path relative to
    *root*, or against *root* itself when ``ai.root`` is absent; no glob may
    leave that directory.

    Args:
        context: Config the runner was built from; must declare ``ai:``.
        root: Directory holding the config file.
        installed: The entry points of the root that assembles the pipeline;
            the runner resolves ``ai.engine`` among their engines, for each host.

    Returns:
        The runner the ETL compiler and executor are given.
    """
    specs_root = context.section_optional(_SPECS_ROOT, str)
    config = context.section(ConfigSection.AI, AiConfig)
    return PolarsAgentRunner(
        config,
        root=root if specs_root is None else (root / specs_root).resolve(),
        engine_plugin=_InstalledEngine.of(config, installed),
    )
