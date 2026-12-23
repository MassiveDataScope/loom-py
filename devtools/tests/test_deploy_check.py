"""DeployCheckRun: ``loom check --deploy --format json`` in a new subprocess per call."""

from __future__ import annotations

import os
import textwrap
import time
from pathlib import Path

import anyio
import pytest
from loom.cli.report import CheckReportDocument

from loom_devtools.deploy_check import (
    DEFAULT_CONFIG,
    DeployCheckFailure,
    DeployCheckRun,
)

pytestmark = pytest.mark.anyio

_CHECK_MODULE = "acme_checks"


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


def _write_project(workdir: Path, check_body: str, *, config: str = "app.yaml") -> Path:
    """A loom project in *workdir* whose ``acme.E001`` check runs *check_body*."""
    source = workdir / "src"
    source.mkdir(parents=True, exist_ok=True)
    module = (
        "import os\nimport time\n\nfrom loom.core.checks import Finding, deploy_check\n\n\n"
        '@deploy_check("acme.E001")\ndef _acme(config):\n'
        f"{textwrap.indent(check_body, '    ')}\n"
    )
    (source / f"{_CHECK_MODULE}.py").write_text(module, encoding="utf-8")
    (workdir / config).write_text(
        f"app:\n  name: demo\nchecks:\n  modules: [{_CHECK_MODULE}]\n", encoding="utf-8"
    )
    return workdir


def _finding(message: str) -> str:
    return f'return Finding(message="{message}", hint="fix it")'


def _report(outcome: CheckReportDocument | DeployCheckFailure) -> CheckReportDocument:
    assert isinstance(outcome, CheckReportDocument), outcome
    return outcome


def _failure(outcome: CheckReportDocument | DeployCheckFailure) -> DeployCheckFailure:
    assert isinstance(outcome, DeployCheckFailure), outcome
    return outcome


class TestReport:
    async def test_a_finding_comes_back_as_the_document(self, tmp_path: Path) -> None:
        run = DeployCheckRun(_write_project(tmp_path, _finding("gateway is sandbox")))

        report = _report(await run.check(["app.yaml"]))

        assert [(result.id, result.message) for result in report.results] == [
            ("acme.E001", "gateway is sandbox")
        ]
        assert (report.errors, report.config_error) == (1, None)

    async def test_an_edit_of_a_check_module_shows_in_the_next_call(self, tmp_path: Path) -> None:
        run = DeployCheckRun(_write_project(tmp_path, _finding("first")))
        first = _report(await run.check(["app.yaml"]))

        _write_project(tmp_path, _finding("second, after the edit"))
        second = _report(await run.check(["app.yaml"]))

        assert [result.message for result in (*first.results, *second.results)] == [
            "first",
            "second, after the edit",
        ]

    async def test_skip_and_env_reach_the_command(self, tmp_path: Path) -> None:
        run = DeployCheckRun(_write_project(tmp_path, "return None"))

        report = _report(await run.check(["app.yaml"], env="staging", skip=["app.rest"]))

        assert report.environment == "staging"
        assert ("app.rest", "left out by the process") in {
            (skipped.path, skipped.reason) for skipped in report.skipped
        }


class TestDefaultConfig:
    async def test_without_paths_the_config_directory_of_the_workdir_is_checked(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        workdir = _write_project(tmp_path / "project", _finding("from the workdir"))
        config = workdir / DEFAULT_CONFIG
        config.mkdir()
        (config / "base.yaml").write_text(
            f"app:\n  name: demo\n  code_path: ../src\nchecks:\n  modules: [{_CHECK_MODULE}]\n",
            encoding="utf-8",
        )
        monkeypatch.setenv("LOOM_CONFIG_DIR", str(_outside_config(tmp_path)))

        report = _report(await DeployCheckRun(workdir).check([]))

        assert [result.message for result in report.results] == ["from the workdir"]

    async def test_without_paths_or_a_config_directory_it_says_so(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        workdir = _write_project(tmp_path / "project", "return None")
        monkeypatch.setenv("LOOM_CONFIG_DIR", str(_outside_config(tmp_path)))

        failure = _failure(await DeployCheckRun(workdir).check([]))

        assert failure.kind == "usage_error"
        assert f"{DEFAULT_CONFIG} does not exist" in failure.message

    async def test_a_path_that_does_not_exist_is_refused(self, tmp_path: Path) -> None:
        workdir = _write_project(tmp_path, "return None")

        failure = _failure(await DeployCheckRun(workdir).check(["missing.yaml"]))

        assert failure.kind == "usage_error"
        assert "missing.yaml does not exist" in failure.message


def _outside_config(tmp_path: Path) -> Path:
    """A config directory outside the project, with a check that would fail."""
    outside = _write_project(tmp_path / "outside", _finding("from outside"))
    (outside / "app.yaml").rename(outside / "base.yaml")
    return outside


class TestConfinedPaths:
    @pytest.mark.parametrize("path", ["../outside.yaml", "config/../../outside.yaml"])
    async def test_a_relative_path_leaving_the_workdir_is_refused(
        self, tmp_path: Path, path: str
    ) -> None:
        workdir = _write_project(tmp_path / "project", "return None")

        failure = _failure(await DeployCheckRun(workdir).check([path]))

        assert failure.kind == "usage_error"
        assert path in failure.message

    async def test_an_absolute_path_outside_the_workdir_is_refused(self, tmp_path: Path) -> None:
        workdir = _write_project(tmp_path / "project", "return None")
        outside = tmp_path / "outside.yaml"
        outside.write_text("app:\n  name: demo\n", encoding="utf-8")

        failure = _failure(await DeployCheckRun(workdir).check([str(outside)]))

        assert failure.kind == "usage_error"

    async def test_a_symlink_out_of_the_workdir_is_refused(self, tmp_path: Path) -> None:
        workdir = _write_project(tmp_path / "project", "return None")
        outside = tmp_path / "outside.yaml"
        outside.write_text("app:\n  name: demo\n", encoding="utf-8")
        (workdir / "link.yaml").symlink_to(outside)

        failure = _failure(await DeployCheckRun(workdir).check(["link.yaml"]))

        assert failure.kind == "usage_error"

    @pytest.mark.parametrize(
        ("path", "env", "skip"),
        [("a\0b", None, []), ("app.yaml", "a\0b", []), ("app.yaml", None, ["a\0b"])],
        ids=["path", "env", "skip"],
    )
    async def test_a_null_character_is_refused(
        self, tmp_path: Path, path: str, env: str | None, skip: list[str]
    ) -> None:
        workdir = _write_project(tmp_path, "return None")

        failure = _failure(await DeployCheckRun(workdir).check([path], env=env, skip=skip))

        assert failure.kind == "usage_error"

    async def test_an_absolute_path_inside_the_workdir_is_checked(self, tmp_path: Path) -> None:
        workdir = _write_project(tmp_path, _finding("inside"))

        report = _report(await DeployCheckRun(workdir).check([str(workdir / "app.yaml")]))

        assert [result.message for result in report.results] == ["inside"]

    async def test_a_skip_like_an_option_is_a_value_not_an_option(self, tmp_path: Path) -> None:
        run = DeployCheckRun(_write_project(tmp_path, "return None"))

        failure = _failure(await run.check(["app.yaml"], skip=["--help"]))

        assert failure.kind == "usage_error"

    async def test_a_path_like_an_option_is_a_file_not_an_option(self, tmp_path: Path) -> None:
        workdir = _write_project(tmp_path, "return None", config="--help")

        report = _report(await DeployCheckRun(workdir).check(["--help"]))

        assert report.errors == 0


class TestFailures:
    async def test_a_usage_error_does_not_forward_stderr(self, tmp_path: Path) -> None:
        run = DeployCheckRun(_write_project(tmp_path, "return None"))

        failure = _failure(await run.check(["app.yaml"], env="bogus"))

        assert failure.kind == "usage_error"
        assert "bogus" not in failure.message

    async def test_a_crash_without_json_is_an_unexpected_failure(self, tmp_path: Path) -> None:
        run = DeployCheckRun(_write_project(tmp_path, 'raise RuntimeError("private detail")'))

        failure = _failure(await run.check(["app.yaml"]))

        assert failure.kind == "unexpected_failure"
        assert "private detail" not in failure.message

    async def test_a_status_other_than_0_1_or_2_is_an_unexpected_failure(
        self, tmp_path: Path
    ) -> None:
        run = DeployCheckRun(_write_project(tmp_path, "os._exit(3)"))

        failure = _failure(await run.check(["app.yaml"]))

        assert failure.kind == "unexpected_failure"
        assert "status 3" in failure.message

    async def test_a_run_past_its_time_limit_is_killed_with_its_children(
        self, tmp_path: Path
    ) -> None:
        pid_file = tmp_path / "pids"
        run = DeployCheckRun(_write_project(tmp_path, _spawn_and_sleep(pid_file)), timeout=5)

        failure = _failure(await run.check(["app.yaml"]))

        assert failure.kind == "timeout"
        _assert_are_gone(pid_file)

    async def test_a_cancelled_call_kills_its_subprocess_with_its_children(
        self, tmp_path: Path
    ) -> None:
        pid_file = tmp_path / "pids"
        run = DeployCheckRun(_write_project(tmp_path, _spawn_and_sleep(pid_file)))

        async with anyio.create_task_group() as group:
            group.start_soon(run.check, ["app.yaml"])
            with anyio.fail_after(30):
                while not pid_file.exists() or not pid_file.read_text():
                    await anyio.sleep(0.05)
            group.cancel_scope.cancel()

        _assert_are_gone(pid_file)

    @pytest.mark.parametrize(
        "body",
        [
            'return Finding(message="x" * 2_000_000, hint="h")',
            'import sys\nsys.stderr.write("x" * 2_000_000)\nreturn None',
        ],
        ids=["stdout", "stderr"],
    )
    async def test_output_past_its_limit_is_an_unexpected_failure(
        self, tmp_path: Path, body: str
    ) -> None:
        run = DeployCheckRun(_write_project(tmp_path, body))

        failure = _failure(await run.check(["app.yaml"]))

        assert failure.kind == "unexpected_failure"
        assert "xxx" not in failure.message


class TestIsolation:
    async def test_a_module_of_the_project_does_not_shadow_a_package(self, tmp_path: Path) -> None:
        workdir = _write_project(tmp_path, _finding("checked"))
        (workdir / "typer.py").write_text('raise SystemExit("the project typer.py loaded")\n')

        report = _report(await DeployCheckRun(workdir).check(["app.yaml"]))

        assert [result.message for result in report.results] == ["checked"]

    async def test_concurrent_calls_beyond_the_limit_wait_their_turn(self, tmp_path: Path) -> None:
        running, seen = tmp_path / "running", tmp_path / "seen"
        running.mkdir()
        seen.mkdir()
        body = (
            f"marker = os.path.join({str(running)!r}, str(os.getpid()))\n"
            "open(marker, 'w').close()\n"
            f"count = len(os.listdir({str(running)!r}))\n"
            f"open(os.path.join({str(seen)!r}, str(os.getpid())), 'w').write(str(count))\n"
            "time.sleep(1)\n"
            "os.remove(marker)\n"
            "return None"
        )
        run = DeployCheckRun(_write_project(tmp_path, body), concurrency=2)

        async with anyio.create_task_group() as group:
            for _ in range(3):
                group.start_soon(run.check, ["app.yaml"])

        counts = sorted(int(each.read_text()) for each in seen.iterdir())
        assert (len(counts), max(counts)) == (3, 2)


def _spawn_and_sleep(pid_file: Path) -> str:
    """A check body that starts a child of its own, writes both pids and sleeps."""
    return (
        "import subprocess, sys\n"
        'child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])\n'
        f'open({str(pid_file)!r}, "w").write(f"{{os.getpid()}} {{child.pid}}")\n'
        "time.sleep(60)"
    )


def _assert_are_gone(pid_file: Path) -> None:
    """Every pid in *pid_file* ends within a few seconds; an orphan is reaped by init."""
    pids = [int(pid) for pid in pid_file.read_text().split()]
    deadline = time.monotonic() + 10
    while any(_is_alive(pid) for pid in pids) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert [pid for pid in pids if _is_alive(pid)] == []


def _is_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True
