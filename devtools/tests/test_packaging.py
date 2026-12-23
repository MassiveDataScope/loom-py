"""The loom-devtools distributions, built with uv from a repository of known tags.

The repository is a copy of devtools/ committed after a ``v12.0.0`` tag and
under a floating ``v1`` tag, so the version must be ``12.0.1.dev1``: the
release formula of loom-kernel, without a local part and blind to ``v1``.
"""

from __future__ import annotations

import shutil
import subprocess
import tarfile
import zipfile
from dataclasses import dataclass
from email.message import Message
from email.parser import Parser
from pathlib import Path

import pytest

from tests.index_files import write_meta_only_index

pytestmark = pytest.mark.build

DEVTOOLS = Path(__file__).resolve().parents[1]
REPOSITORY = DEVTOOLS.parent
VERSION = "12.0.1.dev1"
PIN = f"loom-kernel[cli]=={VERSION}"
INDEX = "loom_devtools/data/loom-index.db"
LEFTOVERS = ("loom_devtools/data/codegraph.db", "loom_devtools/data/old-index.db")
LICENSE = (REPOSITORY / "LICENSE").read_bytes()
SDIST_ROOT = f"loom_devtools-{VERSION}"
SHIPPED = ("src", "hatch_build.py", "pyproject.toml", "README.md")
SKILL_FILES = ("loom_devtools/skill/SKILL.md", "loom_devtools/skill/agents_block.md")


def _git(repo: Path, *args: str) -> None:
    subprocess.run(
        [
            "git",
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.com",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "tag.gpgsign=false",
            *args,
        ],
        cwd=repo,
        check=True,
        capture_output=True,
    )


def _uv_build(source: Path, out: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["uv", "build", str(source), "--out-dir", str(out), *args],
        capture_output=True,
        text=True,
        check=False,
        timeout=300,
    )


class _Repository:
    """A git repository holding a copy of devtools/, tagged as described above."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.devtools = root / "devtools"

    @classmethod
    def create(cls, root: Path) -> _Repository:
        repository = cls(root)
        for name in SHIPPED:
            source = DEVTOOLS / name
            if source.is_dir():
                shutil.copytree(
                    source,
                    repository.devtools / name,
                    ignore=shutil.ignore_patterns("__pycache__", "*.db"),
                )
            else:
                repository.devtools.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source, repository.devtools / name)
        stray = repository.devtools / "codegraph/package.json"
        stray.parent.mkdir(parents=True)
        stray.write_text("{}", encoding="utf-8")
        for name in (".gitignore", "LICENSE"):
            shutil.copy2(REPOSITORY / name, root / name)
        _git(root, "init", "-q")
        _git(root, "add", ".")
        _git(root, "commit", "-q", "-m", "release")
        _git(root, "tag", "v12.0.0")
        _git(root, "commit", "-q", "--allow-empty", "-m", "after the release")
        _git(root, "tag", "v1")
        return repository

    def write_index(self, loom_version: str) -> Path:
        return write_meta_only_index(self.devtools / "src" / INDEX, loom_version)

    def leave_other_databases(self) -> None:
        """Leave in data/ the kind of database a local index build leaves behind."""
        for leftover in LEFTOVERS:
            write_meta_only_index(self.devtools / "src" / leftover, "0.0.0")


@dataclass(frozen=True)
class _Wheel:
    """What a built wheel holds that the tests compare."""

    metadata: Message
    index: bytes
    license: bytes
    names: frozenset[str]

    @classmethod
    def read(cls, out: Path) -> _Wheel:
        dist_info = f"loom_devtools-{VERSION}.dist-info"
        with zipfile.ZipFile(next(out.glob("*.whl"))) as wheel:
            return cls(
                _metadata(wheel.read(f"{dist_info}/METADATA")),
                wheel.read(INDEX),
                wheel.read(f"{dist_info}/licenses/LICENSE"),
                frozenset(wheel.namelist()),
            )


@dataclass(frozen=True)
class _Sdist:
    """What a built sdist holds that the tests compare."""

    path: Path
    metadata: Message
    index: bytes
    license: bytes
    names: frozenset[str]

    @classmethod
    def read(cls, out: Path) -> _Sdist:
        path = next(out.glob("*.tar.gz"))
        with tarfile.open(path) as sdist:
            return cls(
                path,
                _metadata(_member(sdist, "PKG-INFO")),
                _member(sdist, f"src/{INDEX}"),
                _member(sdist, "LICENSE"),
                frozenset(
                    Path(name).relative_to(SDIST_ROOT).as_posix()
                    for name in sdist.getnames()
                    if name != SDIST_ROOT
                ),
            )

    @property
    def top_level(self) -> frozenset[str]:
        return frozenset(name.split("/")[0] for name in self.names)


@dataclass(frozen=True)
class _Built:
    """The distributions uv built into one directory."""

    names: list[str]
    wheel: _Wheel
    sdist: _Sdist

    @classmethod
    def read(cls, out: Path) -> _Built:
        names = sorted(path.name for path in out.iterdir() if path.suffix in {".whl", ".gz"})
        return cls(names, _Wheel.read(out), _Sdist.read(out))


def _member(sdist: tarfile.TarFile, name: str) -> bytes:
    member = sdist.extractfile(f"{SDIST_ROOT}/{name}")
    assert member is not None
    return member.read()


def _metadata(raw: bytes) -> Message:
    return Parser().parsestr(raw.decode("utf-8"))


@pytest.fixture
def repository(tmp_path: Path) -> _Repository:
    """A fresh tagged repository, without an index."""
    return _Repository.create(tmp_path / "repo")


@pytest.fixture(scope="module")
def built(tmp_path_factory: pytest.TempPathFactory) -> _Built:
    """The distributions of a repository whose index matches its version."""
    repository = _Repository.create(tmp_path_factory.mktemp("repo"))
    repository.write_index(VERSION)
    repository.leave_other_databases()
    out = tmp_path_factory.mktemp("dist")
    result = _uv_build(repository.devtools, out)
    assert result.returncode == 0, result.stderr
    return _Built.read(out)


class TestBuild:
    def test_names_both_distributions_with_the_release_formula_version(self, built: _Built) -> None:
        assert built.names == [
            f"loom_devtools-{VERSION}-py3-none-any.whl",
            f"loom_devtools-{VERSION}.tar.gz",
        ]

    def test_pins_loom_kernel_in_the_wheel_and_in_the_sdist(self, built: _Built) -> None:
        requirements = [
            built.wheel.metadata.get_all("Requires-Dist") or [],
            built.sdist.metadata.get_all("Requires-Dist") or [],
        ]

        assert [PIN in found for found in requirements] == [True, True]

    def test_ships_the_index_in_the_wheel_and_in_the_sdist(self, built: _Built) -> None:
        assert built.wheel.index == built.sdist.index != b""

    def test_the_sdist_holds_only_what_builds_the_package(self, built: _Built) -> None:
        """Hatchling adds the repository's .gitignore and the license; the index ships."""
        assert built.sdist.top_level == {*SHIPPED, "PKG-INFO", ".gitignore", "LICENSE"}

    def test_ships_the_skill_in_the_wheel_and_in_the_sdist(self, built: _Built) -> None:
        shipped = [
            [name in built.wheel.names for name in SKILL_FILES],
            [f"src/{name}" in built.sdist.names for name in SKILL_FILES],
        ]

        assert shipped == [[True, True], [True, True]]

    def test_ships_no_database_but_the_index(self, built: _Built) -> None:
        databases = [
            sorted(name for name in names if name.endswith(".db"))
            for names in (built.wheel.names, built.sdist.names)
        ]

        assert databases == [[INDEX], [f"src/{INDEX}"]]

    def test_ships_the_repository_license_in_the_wheel_and_in_the_sdist(
        self, built: _Built
    ) -> None:
        assert (
            built.wheel.license,
            built.sdist.license,
            built.wheel.metadata.get_all("License-File"),
        ) == (LICENSE, LICENSE, ["LICENSE"])

    def test_a_wheel_built_from_the_extracted_sdist_outside_any_repository_is_the_same(
        self, built: _Built, tmp_path: Path
    ) -> None:
        with tarfile.open(built.sdist.path) as sdist:
            sdist.extractall(tmp_path / "unpacked", filter="data")
        out = tmp_path / "dist"

        result = _uv_build(tmp_path / "unpacked" / SDIST_ROOT, out, "--wheel")

        assert result.returncode == 0, result.stderr
        rebuilt = _Wheel.read(out)
        assert (
            rebuilt.metadata["Version"],
            rebuilt.metadata.get_all("Requires-Dist"),
            rebuilt.index,
        ) == (VERSION, built.wheel.metadata.get_all("Requires-Dist"), built.wheel.index)


class TestRefusedBuild:
    def test_fails_without_the_index(self, repository: _Repository, tmp_path: Path) -> None:
        result = _uv_build(repository.devtools, tmp_path / "dist")

        assert result.returncode != 0
        assert "no index at" in result.stderr

    def test_fails_with_the_index_of_another_version(
        self, repository: _Repository, tmp_path: Path
    ) -> None:
        repository.write_index("12.0.0")

        result = _uv_build(repository.devtools, tmp_path / "dist")

        assert result.returncode != 0
        assert f"built for loom-kernel 12.0.0, not for {VERSION}" in result.stderr
