"""Worker components discovered from application packages."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from loom.core.config import ConfigError
from loom.core.discovery.base import AppComponents
from loom.core.engine.compilable import Compilable
from loom.core.job.job import Job
from loom.core.log_names import LogEvent

_logger = logging.getLogger(__name__)


class DiscoveryEvent(LogEvent):
    """What worker discovery logs."""

    NO_JOBS_DISCOVERED = "loom.discovery.no_jobs_discovered"


class DuplicateJobName(ConfigError):
    """Two jobs have the same qualified name."""


@dataclass(frozen=True)
class WorkerComponents:
    """What a job entry point composes, and the jobs it consumes.

    Attributes:
        components: The application's components with every job executable
            and the explicit use cases added.
        consumed: The jobs this entry point consumes from its trigger.
    """

    components: AppComponents
    consumed: tuple[type[Job[Any]], ...]

    @classmethod
    def resolve_worker_components(
        cls,
        components: AppComponents,
        explicit_jobs: Sequence[type[Job[Any]]],
        explicit_use_cases: Sequence[type[Compilable]],
    ) -> WorkerComponents:
        """Make every job executable and mark which ones this entry point consumes.

        Args:
            components: The application's components, the same in every composition.
            explicit_jobs: Jobs the entry point consumes; every discovered job
                when empty. Each stays executable either way.
            explicit_use_cases: Use cases the entry point adds.

        Returns:
            The components the worker composes and the jobs it consumes.

        Raises:
            DuplicateJobName: When two jobs share a qualified name.
        """
        consumed = tuple(explicit_jobs) if explicit_jobs else components.jobs
        jobs = tuple(dict.fromkeys((*components.jobs, *consumed)))
        names: set[str] = set()
        for job in jobs:
            if job.__qualname__ in names:
                raise DuplicateJobName(f"Duplicate job qualname {job.__qualname__!r}")
            names.add(job.__qualname__)
        if not consumed:
            _logger.warning(DiscoveryEvent.NO_JOBS_DISCOVERED)
        use_cases = tuple(dict.fromkeys((*explicit_use_cases, *components.use_cases)))
        return cls(
            components=components.with_changes(use_cases=use_cases, jobs=jobs), consumed=consumed
        )
