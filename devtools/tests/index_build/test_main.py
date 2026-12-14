"""``python -m loom_devtools.index_build``: a whole index from a checkout and a CodeGraph SQLite."""

from __future__ import annotations

import shutil
import sqlite3
import subprocess
import textwrap
from contextlib import closing
from pathlib import Path

import pytest

from loom_devtools.index.schema import META_TABLE, MetaKey
from loom_devtools.index_build.__main__ import main

CODEGRAPH_FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "codegraph"

_CHECKS_MODULE = '''
import re
from typing import Final

CHECK_ID: Final = re.compile(r"[a-z][a-z0-9_]*(?:\\.[a-z][a-z0-9_]*)*\\.[EW]\\d{3}")

ENGINE_CHECK: Final = "loom.core.E001"
"""Id of the check refusing an engine without a store."""
'''

_RELEASED = """\
## [11.0.0](https://example.com) (2026-01-01)

### ⚠ BREAKING CHANGES

* **core:** `start` returns a string.
"""

_UNRELEASED = """\
# Unreleased

## 💥 Breaking

- **core:** `Engine` needs a store. **Migration:** pass one.

"""

_GUIDE = """\
# Engines

## Deploy checks

`loom.core.E001` refuses an engine without a store.
"""


def _git(repo: Path, *args: str) -> None:
    subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True)


def _commit(repo: Path, message: str) -> None:
    _git(repo, "add", "-A")
    _git(repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", message)


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(textwrap.dedent(text), encoding="utf-8")


@pytest.fixture(scope="module")
def checkout(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The miniature package with one check and one guide, tagged ``v11.0.0``.

    A later commit adds an unreleased change to the changelog.
    """
    repo = tmp_path_factory.mktemp("checkout")
    shutil.copytree(CODEGRAPH_FIXTURE / "minipkg" / "src", repo / "src")
    _write(repo / "src" / "loom" / "core" / "checks.py", _CHECKS_MODULE)
    _write(repo / "docs" / "guides" / "engines.md", _GUIDE)
    _write(repo / "CHANGELOG.md", _RELEASED)
    _git(repo, "init", "-q")
    _commit(repo, "11.0.0")
    _git(repo, "tag", "v11.0.0")
    _write(repo / "CHANGELOG.md", _UNRELEASED + _RELEASED)
    _commit(repo, "unreleased change")
    return repo


@pytest.fixture(scope="module")
def index(checkout: Path, tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The index built by the command line for version ``12.0.0rc1``."""
    out = tmp_path_factory.mktemp("out") / "loom-index.db"
    exit_code = main(
        [
            "--repo",
            str(checkout),
            "--codegraph",
            str(CODEGRAPH_FIXTURE / "codegraph.db"),
            "--version",
            "v12.0.0-rc.1",
            "--out",
            str(out),
        ]
    )
    assert exit_code == 0
    return out


def _scalar(index: Path, query: str) -> object:
    with closing(sqlite3.connect(f"file:{index}?mode=ro", uri=True)) as connection:
        return connection.execute(query).fetchone()[0]


class TestIndexBuildCommand:
    @pytest.mark.parametrize(
        ("table", "rows"),
        [
            ("symbols", 12),
            ("symbol_names", 12),
            ("relations", 10),
            ("checks", 1),
            ("doc_sections", 2),
            ("changes", 2),
        ],
    )
    def test_fills_every_table_from_the_checkout(self, index: Path, table: str, rows: int) -> None:
        assert _scalar(index, f"SELECT count(*) FROM {table}") == rows

    def test_records_the_normalised_version(self, index: Path) -> None:
        version = _scalar(
            index, f"SELECT value FROM {META_TABLE} WHERE key = '{MetaKey.LOOM_VERSION}'"
        )

        assert version == "12.0.0rc1"

    def test_the_check_points_to_the_guide_citing_it(self, index: Path) -> None:
        slug = _scalar(index, "SELECT docs_slug FROM checks")

        assert slug == "guides/engines.md#deploy-checks"

    def test_an_unreleased_change_belongs_to_the_version_built(self, index: Path) -> None:
        version = _scalar(index, "SELECT version FROM changes WHERE summary LIKE '`Engine`%'")

        assert version == "12.0.0rc1"
