"""The build hooks: loom-kernel pinned to the same version, and the index of that version."""

from __future__ import annotations

import importlib.util
import sqlite3
import tomllib
from contextlib import closing
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
from hatchling.metadata.core import ProjectMetadata

from loom_devtools.index.schema import META_DDL
from tests.index_files import write_meta_only_index

DEVTOOLS = Path(__file__).resolve().parents[1]
REPOSITORY = DEVTOOLS.parent


def _load_hatch_build() -> ModuleType:
    spec = importlib.util.spec_from_file_location("hatch_build", DEVTOOLS / "hatch_build.py")
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


hatch_build = _load_hatch_build()


@pytest.fixture
def project(tmp_path: Path) -> Path:
    """A copy of the parts of devtools/ the build hook reads, without an index."""
    schema = tmp_path / hatch_build.SCHEMA
    schema.parent.mkdir(parents=True)
    schema.write_bytes((DEVTOOLS / hatch_build.SCHEMA).read_bytes())
    return tmp_path


def _index_hook(root: Path, version: str) -> Any:
    metadata = ProjectMetadata(
        str(root), None, {"project": {"name": "loom-devtools", "version": version}}
    )
    return hatch_build.IndexArtifactHook(str(root), {}, None, metadata, str(root / "dist"), "wheel")


def _raw_version_options(root: Path) -> dict[str, Any]:
    pyproject = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    options: dict[str, Any] = pyproject["tool"]["hatch"]["version"]["raw-options"]
    return options


class TestLoomPinHook:
    def test_pins_loom_kernel_with_cli_to_the_version_being_built(self) -> None:
        metadata: dict[str, Any] = {"name": "loom-devtools", "version": "12.0.1.dev3"}

        hatch_build.LoomPinHook(str(DEVTOOLS), {}).update(metadata)

        assert metadata["dependencies"] == [
            "loom-kernel[cli]==12.0.1.dev3",
            "mcp>=2.3,<3",
            "pydantic>=2",
            "packaging",
            "anyio>=4.9,<5",
            "msgspec>=0.18,<1.0",
        ]


class TestIndexArtifactHook:
    def test_accepts_an_index_built_for_the_version_being_built(self, project: Path) -> None:
        write_meta_only_index(project / hatch_build.INDEX, "12.0.0")
        build_data: dict[str, Any] = {}

        _index_hook(project, "12.0.0").initialize("standard", build_data)

        assert build_data == {}

    @pytest.mark.parametrize("directory", ["with#hash", "with%25percent", "with%hash#both"])
    def test_reads_an_index_under_a_path_with_uri_characters(
        self, project: Path, directory: str
    ) -> None:
        root = project / directory
        (root / hatch_build.SCHEMA).parent.mkdir(parents=True)
        (root / hatch_build.SCHEMA).write_bytes((project / hatch_build.SCHEMA).read_bytes())
        write_meta_only_index(root / hatch_build.INDEX, "12.0.0")
        build_data: dict[str, Any] = {}

        _index_hook(root, "12.0.0").initialize("standard", build_data)

        assert build_data == {}

    def test_refuses_to_build_without_the_index(self, project: Path) -> None:
        with pytest.raises(hatch_build.IndexArtifactError, match="no index at"):
            _index_hook(project, "12.0.0").initialize("standard", {})

    def test_refuses_an_index_built_for_another_version(self, project: Path) -> None:
        write_meta_only_index(project / hatch_build.INDEX, "11.1.0")

        with pytest.raises(
            hatch_build.IndexArtifactError,
            match="built for loom-kernel 11.1.0, not for 12.0.0",
        ):
            _index_hook(project, "12.0.0").initialize("standard", {})

    def test_an_editable_install_needs_no_index(self, project: Path) -> None:
        build_data: dict[str, Any] = {}

        _index_hook(project, "12.0.0").initialize("editable", build_data)

        assert build_data == {}

    def test_refuses_a_file_that_is_not_an_sqlite_database(self, project: Path) -> None:
        index = project / hatch_build.INDEX
        index.parent.mkdir(parents=True)
        index.write_text("not a database", encoding="utf-8")

        with pytest.raises(hatch_build.IndexArtifactError, match="is not a loom-devtools index"):
            _index_hook(project, "12.0.0").initialize("standard", {})

    def test_refuses_a_database_without_the_meta_table(self, project: Path) -> None:
        index = project / hatch_build.INDEX
        index.parent.mkdir(parents=True)
        with closing(sqlite3.connect(index)) as connection, connection:
            connection.execute("CREATE TABLE other (x)")

        with pytest.raises(hatch_build.IndexArtifactError, match="is not a loom-devtools index"):
            _index_hook(project, "12.0.0").initialize("standard", {})

    def test_refuses_an_index_that_does_not_say_its_version(self, project: Path) -> None:
        index = project / hatch_build.INDEX
        index.parent.mkdir(parents=True)
        with closing(sqlite3.connect(index)) as connection, connection:
            connection.execute(META_DDL)

        with pytest.raises(hatch_build.IndexArtifactError, match="has no meta.loom_version"):
            _index_hook(project, "12.0.0").initialize("standard", {})


class TestVersionFormula:
    def test_is_the_one_loom_kernel_is_released_with(self) -> None:
        formulas = [
            {
                key: _raw_version_options(root)[key]
                for key in ("local_scheme", "git_describe_command")
            }
            for root in (REPOSITORY, DEVTOOLS)
        ]

        assert formulas[0] == formulas[1]
