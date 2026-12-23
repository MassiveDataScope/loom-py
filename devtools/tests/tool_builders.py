"""The objects DevtoolsTools is built from, for the tests of the tools and the server."""

from __future__ import annotations

from pathlib import Path

from loom_devtools.deploy_check import DeployCheckRun
from loom_devtools.index.reader import DevtoolsIndex
from loom_devtools.installation import LoomInstallation
from loom_devtools.tools import DevtoolsTools
from tests.index_files import SmallIndex

INDEXED_VERSION = "12.0.0"


def installation(loom_version: str = INDEXED_VERSION) -> LoomInstallation:
    return LoomInstallation(
        loom_version=loom_version,
        devtools_version=loom_version,
        python_version="3.14.3",
        installed_extras=("cli",),
        missing_extras=("rest",),
        has_fts5=True,
    )


def small_index() -> SmallIndex:
    index = SmallIndex(loom_version=INDEXED_VERSION)
    target = index.add_symbol(
        "loom.etl._target.Target",
        ["loom.etl.Target"],
        kind="class",
        signature="class Target",
        docstring="Where a step writes.\n\nA table or a file.",
    )
    history = index.add_symbol(
        "loom.etl._target.IntoHistory",
        ["loom.etl.IntoHistory"],
        kind="class",
        signature="class IntoHistory(Target)",
        docstring="Write a target table as history.",
        requires_extra="etl-polars",
    )
    index.add_symbol(
        "loom.etl._target.IntoHistory.keep",
        ["loom.etl.IntoHistory.keep"],
        kind="method",
        signature="def keep(self, days: int) -> IntoHistory",
        docstring="Keep this many days.",
    )
    index.add_relation(history, target, "extends")
    index.add_section(
        "guides/rest.md#authentication", "REST", "Authentication", "JWT keys and audiences."
    )
    index.add_section("migration/12.0.md#upgrade-to-120", "Upgrade", "Upgrade to 12.0", "", level=1)
    index.add_section("migration/12.0.md#stores", "Upgrade", "Stores", "Rename the stores.")
    index.add_check(
        "loom.rest.E001",
        summary="REST needs authentication.",
        area_summary="REST checks.",
        docs_slug="guides/rest.md#authentication",
    )
    index.add_change("11.1.0", "Before the range.")
    index.add_change("12.0.0", "Renamed names.", area="names")
    index.add_change("12.0.0", "Logs change level.")
    return index


def devtools_tools(
    index: DevtoolsIndex, workdir: Path, loom_version: str = INDEXED_VERSION
) -> DevtoolsTools:
    return DevtoolsTools(index, installation(loom_version), DeployCheckRun(workdir))
