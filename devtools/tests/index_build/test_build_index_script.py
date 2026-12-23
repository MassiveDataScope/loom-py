"""``scripts/build-index.sh``: the checks it makes before running CodeGraph or Python."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

DEVTOOLS = Path(__file__).resolve().parents[2]
SCRIPT = DEVTOOLS / "scripts" / "build-index.sh"


def _run(*args: str | Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(SCRIPT), *map(str, args)], capture_output=True, text=True, check=False
    )


@pytest.fixture
def not_a_checkout(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A directory outside every git work tree."""
    return tmp_path_factory.mktemp("plain")


@pytest.fixture
def checkout(tmp_path: Path) -> Path:
    """A git work tree with ``src/loom``."""
    (tmp_path / "src" / "loom").mkdir(parents=True)
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    return tmp_path


class TestBuildIndexScript:
    def test_without_a_command_prints_the_usage(self) -> None:
        done = _run()

        assert (done.returncode, done.stderr.startswith("usage:")) == (2, True)

    def test_index_refuses_a_directory_outside_git(self, not_a_checkout: Path) -> None:
        done = _run("index", "--repo", not_a_checkout)

        assert (done.returncode, "is not inside a git checkout" in done.stderr) == (1, True)

    def test_index_refuses_a_checkout_without_src_loom(self, checkout: Path) -> None:
        done = _run("index", "--repo", checkout / "src")

        assert (done.returncode, "has no src/loom" in done.stderr) == (1, True)

    def test_codegraph_refuses_a_directory_outside_git(
        self, not_a_checkout: Path, tmp_path: Path
    ) -> None:
        out = tmp_path / "codegraph.db"

        done = _run("codegraph", out, not_a_checkout)

        assert (done.returncode, out.exists()) == (1, False)

    @pytest.mark.parametrize(
        "wheels",
        [(), ("loom_kernel-1.0.0-py3-none-any.whl", "loom_kernel-1.0.1-py3-none-any.whl")],
        ids=["none", "two"],
    )
    def test_index_needs_exactly_one_kernel_wheel(
        self, checkout: Path, tmp_path_factory: pytest.TempPathFactory, wheels: tuple[str, ...]
    ) -> None:
        dist = tmp_path_factory.mktemp("dist")
        for wheel in wheels:
            (dist / wheel).touch()

        done = _run("index", "--repo", checkout, "--kernel-dist", dist)

        assert (done.returncode, f"found {len(wheels)}" in done.stderr) == (1, True)
