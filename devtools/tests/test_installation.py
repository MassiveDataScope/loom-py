"""LoomInstallation: what an agent needs to know about the loom-kernel it writes code for."""

from __future__ import annotations

import platform
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

import pytest

from loom_devtools.installation import LoomInstallation


class _SitePackages:
    """A directory of installed distributions, described by their core metadata only."""

    def __init__(self, root: Path) -> None:
        self.root = root

    def install(self, name: str, version: str, *metadata: str) -> None:
        dist_info = self.root / f"{name.replace('-', '_')}-{version}.dist-info"
        dist_info.mkdir(parents=True)
        lines = ["Metadata-Version: 2.4", f"Name: {name}", f"Version: {version}", *metadata]
        (dist_info / "METADATA").write_text("\n".join(lines) + "\n", encoding="utf-8")

    def read(self) -> LoomInstallation:
        return LoomInstallation.read(path=[str(self.root)])


@pytest.fixture
def site(tmp_path: Path) -> _SitePackages:
    """loom-kernel 12.0.0 with three extras, and loom-devtools 12.0.0; nothing else."""
    site = _SitePackages(tmp_path)
    site.install(
        "loom-kernel",
        "12.0.0",
        "Provides-Extra: cli",
        "Provides-Extra: mongo",
        "Provides-Extra: pyspark",
        "Requires-Dist: msgspec<1.0,>=0.18",
        "Requires-Dist: backport>=1; python_version < '3.0'",
        "Requires-Dist: pyyaml>=6; extra == 'cli'",
        "Requires-Dist: typer<1,>=0.12; extra == 'cli'",
        "Requires-Dist: pymongo<5.0,>=4.18.3; extra == 'mongo'",
        "Requires-Dist: pyspark<4.0,>=3.5; python_version < '3.0' and extra == 'pyspark'",
    )
    site.install("loom-devtools", "12.0.0", "Requires-Dist: loom-kernel[cli]==12.0.0")
    site.install("PyYAML", "6.0.2")
    site.install("typer", "0.12.5")
    return site


class TestLoomInstallation:
    def test_reports_the_installed_versions_and_this_python(self, site: _SitePackages) -> None:
        installation = site.read()

        assert (
            installation.loom_version,
            installation.devtools_version,
            installation.python_version,
        ) == ("12.0.0", "12.0.0", platform.python_version())

    def test_an_extra_is_installed_when_every_requirement_it_adds_is(
        self, site: _SitePackages
    ) -> None:
        site.install("pymongo", "4.18.3")

        installation = site.read()

        assert (installation.installed_extras, installation.missing_extras) == (
            ("cli", "mongo"),
            ("pyspark",),
        )

    def test_an_extra_is_missing_when_a_requirement_is_not_installed(
        self, site: _SitePackages
    ) -> None:
        installation = site.read()

        assert "mongo" in installation.missing_extras

    def test_an_extra_is_missing_when_an_installed_requirement_is_out_of_range(
        self, site: _SitePackages
    ) -> None:
        site.install("pymongo", "3.12.0")

        installation = site.read()

        assert "mongo" in installation.missing_extras

    @pytest.mark.parametrize(
        ("marker", "missing"),
        [
            ("python_version < '3.0'", ("etl-spark",)),
            ("sys_platform == 'none'", ()),
        ],
        ids=["python-too-new", "other-platform"],
    )
    def test_an_extra_is_missing_when_this_python_is_too_new_for_a_requirement(
        self, tmp_path: Path, marker: str, missing: tuple[str, ...]
    ) -> None:
        site = _SitePackages(tmp_path)
        site.install(
            "loom-kernel",
            "12.0.0",
            "Provides-Extra: etl-spark",
            f"Requires-Dist: pyspark>=3.5; {marker} and extra == 'etl-spark'",
            "Requires-Dist: findspark>=2.0; extra == 'etl-spark'",
        )
        site.install("loom-devtools", "12.0.0")
        site.install("findspark", "2.0.1")

        assert site.read().missing_extras == missing

    def test_a_requirement_of_a_requirement_may_leave_this_python_out(self, tmp_path: Path) -> None:
        site = _SitePackages(tmp_path)
        site.install(
            "loom-kernel",
            "12.0.0",
            "Provides-Extra: celery",
            "Requires-Dist: celery[redis]>=5.3; extra == 'celery'",
        )
        site.install("loom-devtools", "12.0.0")
        site.install(
            "celery",
            "5.4.0",
            "Provides-Extra: redis",
            "Requires-Dist: backport>=1; python_version < '3.0' and extra == 'redis'",
        )

        assert site.read().installed_extras == ("celery",)

    @pytest.mark.parametrize(("sdk_installed", "missing"), [(False, ("ai",)), (True, ())])
    def test_an_extra_needs_the_extras_of_its_requirements(
        self, tmp_path: Path, sdk_installed: bool, missing: tuple[str, ...]
    ) -> None:
        site = _SitePackages(tmp_path)
        site.install(
            "loom-kernel",
            "12.0.0",
            "Provides-Extra: ai",
            "Requires-Dist: pydantic-ai-slim[openai]>=2; extra == 'ai'",
        )
        site.install("loom-devtools", "12.0.0")
        site.install(
            "pydantic-ai-slim",
            "2.68.0",
            "Provides-Extra: openai",
            "Requires-Dist: openai>=1; extra == 'openai'",
        )
        if sdk_installed:
            site.install("openai", "1.2.0")

        assert site.read().missing_extras == missing

    def test_without_loom_kernel_there_is_nothing_to_read(self, tmp_path: Path) -> None:
        with pytest.raises(PackageNotFoundError, match="loom-kernel"):
            LoomInstallation.read(path=[str(tmp_path)])

    def test_this_python_has_fts5(self, site: _SitePackages) -> None:
        installation = site.read()

        assert installation.has_fts5 is True


class TestVersionMismatch:
    @pytest.mark.parametrize(
        ("index_version", "mismatch"),
        [("12.0.0", False), ("12.0", False), ("11.1.0", True), ("12.0.1.dev3", True)],
        ids=["same", "same-normalised", "older", "dev-build"],
    )
    def test_compares_versions_as_pep_440_does(
        self, site: _SitePackages, index_version: str, mismatch: bool
    ) -> None:
        installation = site.read()

        assert installation.has_version_mismatch(index_version) is mismatch


class TestThisEnvironment:
    def test_reads_the_loom_kernel_this_process_imports_with_its_cli_extra(self) -> None:
        installation = LoomInstallation.read()

        assert installation.loom_version == version("loom-kernel")
        assert "cli" in installation.installed_extras
