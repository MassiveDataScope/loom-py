"""The installation an agent writes code against: loom-kernel, its extras and this Python."""

from __future__ import annotations

import platform
import sqlite3
import sys
from collections.abc import Sequence
from contextlib import closing
from dataclasses import dataclass
from importlib.metadata import Distribution, PackageNotFoundError, distributions
from typing import Final

from packaging.requirements import Requirement
from packaging.version import Version

KERNEL: Final = "loom-kernel"
DEVTOOLS: Final = "loom-devtools"

_THIS_PYTHON: Final = ".".join(platform.python_version_tuple()[:2])
_OLDER_THAN_ANY_PYTHON: Final = "0"


@dataclass(frozen=True, slots=True)
class LoomInstallation:
    """Versions and extras of the installed loom-kernel, read from its metadata.

    Args:
        loom_version: Installed version of loom-kernel.
        devtools_version: Installed version of loom-devtools.
        python_version: Version of the running Python.
        installed_extras: Extras of loom-kernel whose requirements are all installed.
        missing_extras: Extras of loom-kernel with a requirement that is not, or
            that supports only older Pythons.
        has_fts5: Whether this Python's sqlite3 can search with FTS5.
    """

    loom_version: str
    devtools_version: str
    python_version: str
    installed_extras: tuple[str, ...]
    missing_extras: tuple[str, ...]
    has_fts5: bool

    @classmethod
    def read(cls, path: Sequence[str] | None = None) -> LoomInstallation:
        """Read the installation from the distributions on *path*, or on ``sys.path``.

        An extra counts as installed when every requirement it adds for this
        Python is installed within its range, with the extras it asks for:
        ``pydantic-ai-slim[openai]`` needs what ``openai`` adds too. One with a
        requirement that loom-kernel adds only for older Pythons is missing:
        ``pyspark`` on Python 3.13 installs nothing.

        Raises:
            PackageNotFoundError: loom-kernel or loom-devtools is not installed.
        """
        site = _Site(tuple(sys.path if path is None else path))
        kernel = site.required(KERNEL)
        extras = kernel.metadata.get_all("Provides-Extra") or []
        missing = tuple(
            extra
            for extra in extras
            if _is_python_too_new(kernel, extra) or not site.has_extra(kernel, extra)
        )
        return cls(
            loom_version=kernel.version,
            devtools_version=site.required(DEVTOOLS).version,
            python_version=platform.python_version(),
            installed_extras=tuple(extra for extra in extras if extra not in missing),
            missing_extras=missing,
            has_fts5=_has_fts5(),
        )

    def has_version_mismatch(self, index_version: str) -> bool:
        """Whether *index_version*, the one an index was built for, is not the installed one."""
        return Version(index_version) != Version(self.loom_version)


@dataclass(frozen=True, slots=True)
class _Site:
    """The directories distributions are looked up in."""

    path: tuple[str, ...]

    def required(self, name: str) -> Distribution:
        found = self._find(name)
        if found is None:
            raise PackageNotFoundError(name)
        return found

    def has_extra(self, distribution: Distribution, extra: str) -> bool:
        requirements = (Requirement(line) for line in distribution.requires or ())
        return all(
            self._is_satisfied(requirement)
            for requirement in requirements
            if _is_added_by(requirement, extra)
        )

    def _is_satisfied(self, requirement: Requirement) -> bool:
        found = self._find(requirement.name)
        if found is None:
            return False
        if not requirement.specifier.contains(found.version, prereleases=True):
            return False
        return all(self.has_extra(found, extra) for extra in requirement.extras)

    def _find(self, name: str) -> Distribution | None:
        return next(iter(distributions(name=name, path=list(self.path))), None)


def _is_python_too_new(distribution: Distribution, extra: str) -> bool:
    """Whether *extra* adds a requirement for older Pythons that it does not for this one."""
    requirements = (Requirement(line) for line in distribution.requires or ())
    return any(
        _is_added_by(requirement, extra, _OLDER_THAN_ANY_PYTHON)
        and not _is_added_by(requirement, extra)
        for requirement in requirements
    )


def _is_added_by(requirement: Requirement, extra: str, python_version: str = _THIS_PYTHON) -> bool:
    """Whether *extra* adds *requirement* for that Python: base requirements are not added."""
    marker = requirement.marker
    if marker is None:
        return False
    return marker.evaluate(
        {"extra": extra, "python_version": python_version}
    ) and not marker.evaluate({"extra": "", "python_version": python_version})


def _has_fts5() -> bool:
    with closing(sqlite3.connect(":memory:")) as connection:
        try:
            connection.execute("CREATE VIRTUAL TABLE probe USING fts5(text)")
        except sqlite3.OperationalError:
            return False
    return True
