"""The ``loom_isolation`` plugin, as an inner pytest run sees it on a hostile host."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Callable, Mapping
from functools import cache
from typing import NamedTuple

import pytest

from loom.core.environment_variables import HOST_SELECTORS
from loom.pytest_isolation import FAKE_AWS_SETUP

_HOST_AWS = (
    "AWS_PROFILE",
    "AWS_DEFAULT_PROFILE",
    "AWS_SESSION_TOKEN",
    "AWS_ENDPOINT_URL",
    "AWS_DEFAULT_REGION",
)
_LOOM_HOST = ("LOOM__APP__NAME", *HOST_SELECTORS, "LOOM_DB_PASSWORD_APP")
_KEPT = ("LOOM_AWS_IT_URL", "APP__X")
_HOSTILE_HOST = dict.fromkeys((*_HOST_AWS, *_LOOM_HOST, *_KEPT, *FAKE_AWS_SETUP), "host")
_DROPPED_HEADER = f"loom_isolation: {len(_HOSTILE_HOST) - len(_KEPT)} inherited variables dropped"
_PREFIXES = "[tool.pytest.ini_options]\nloom_isolation_prefixes = [{}]\n"
_PROJECT_VALUES = {"AWS_DEFAULT_REGION": "eu-west-1", "LOOM__APP__NAME": "project"}
_PROJECT_ENV = "".join(f'{name} = "{value}"\n' for name, value in _PROJECT_VALUES.items())
_PROJECT = _PREFIXES.format('"APP__"') + "[tool.pytest_env]\n" + _PROJECT_ENV
_RUNNER_SWITCHES = ("PYTEST_DISABLE_PLUGIN_AUTOLOAD", "PYTEST_ADDOPTS")
_PASSING_TEST = "def test_nothing():\n    pass\n"
_RECORD_AT_IMPORT = "import json, os\nopen('seen.json', 'w').write(json.dumps(dict(os.environ)))\n"


class _Claim(NamedTuple):
    expected: Mapping[str, str | None]
    project: str = ""
    args: tuple[str, ...] = ()
    host: tuple[tuple[str, str], ...] = ()


_CLAIMS = {
    "host aws session and region dropped": _Claim(dict.fromkeys(_HOST_AWS)),
    "fake aws setup set": _Claim(FAKE_AWS_SETUP),
    "loom overrides, selectors and passwords dropped": _Claim(dict.fromkeys(_LOOM_HOST)),
    "other variables kept": _Claim(dict.fromkeys(_KEPT, "host")),
    "ini prefix dropped": _Claim({"APP__X": None}, _PROJECT),
    "pytest-env wins over default and drop": _Claim(_PROJECT_VALUES, _PROJECT),
    "named with autoload off": _Claim(
        dict.fromkeys(_LOOM_HOST),
        args=("-p", "loom_isolation"),
        host=(("PYTEST_DISABLE_PLUGIN_AUTOLOAD", "1"),),
    ),
    "turned off": _Claim({"AWS_PROFILE": "host"}, args=("-p", "no:loom_isolation")),
}


class _InnerRun(NamedTuple):
    returncode: int
    output: str
    seen: dict[str, str]


_Runner = Callable[[_Claim], _InnerRun]


@pytest.fixture(scope="module")
def inner_run(tmp_path_factory: pytest.TempPathFactory) -> _Runner:
    """Run an inner pytest once per project, arguments and host of a claim; cached."""

    @cache
    def run(project: str, args: tuple[str, ...], host: tuple[tuple[str, str], ...]) -> _InnerRun:
        root = tmp_path_factory.mktemp("inner")
        (root / "pyproject.toml").write_text(project, encoding="utf-8")
        (root / "conftest.py").write_text(_RECORD_AT_IMPORT, encoding="utf-8")
        (root / "test_inner.py").write_text(_PASSING_TEST, encoding="utf-8")
        inherited = {k: v for k, v in os.environ.items() if k not in _RUNNER_SWITCHES}
        env = inherited | _HOSTILE_HOST | dict(host)
        argv = [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", *args]
        done = subprocess.run(argv, cwd=root, env=env, capture_output=True, text=True, check=False)
        seen = root / "seen.json"
        recorded = json.loads(seen.read_text(encoding="utf-8")) if seen.exists() else {}
        return _InnerRun(done.returncode, done.stdout + done.stderr, recorded)

    return lambda claim: run(claim.project, claim.args, claim.host)


class TestInnerRun:
    @pytest.mark.parametrize("claim", _CLAIMS.values(), ids=list(_CLAIMS))
    def test_a_conftest_reads_at_import(self, inner_run: _Runner, claim: _Claim) -> None:
        run = inner_run(claim)

        seen = {name: run.seen.get(name) for name in claim.expected}
        assert (run.returncode, seen) == (0, dict(claim.expected))

    def test_the_header_counts_the_dropped_variables(self, inner_run: _Runner) -> None:
        run = inner_run(_CLAIMS["host aws session and region dropped"])

        assert _DROPPED_HEADER in run.output

    def test_a_run_turned_off_has_no_header(self, inner_run: _Runner) -> None:
        run = inner_run(_CLAIMS["turned off"])

        assert "loom_isolation:" not in run.output

    def test_a_blank_prefix_is_refused(self, inner_run: _Runner) -> None:
        run = inner_run(_Claim({}, _PREFIXES.format('" "')))

        refusal = "ERROR: loom_isolation_prefixes lists a blank prefix" in run.output
        assert (run.returncode != 0, run.seen, refusal) == (True, {}, True)


class TestEmbeddedRun:
    @pytest.mark.parametrize(
        ("conftest", "failed"),
        [("", False), ("raise RuntimeError('broken conftest')", True)],
        ids=["passing run", "failed run"],
    )
    def test_the_run_leaves_the_caller_as_it_was(
        self,
        pytester: pytest.Pytester,
        monkeypatch: pytest.MonkeyPatch,
        conftest: str,
        failed: bool,
    ) -> None:
        for name, value in _HOSTILE_HOST.items():
            monkeypatch.setenv(name, value)
        pytester.makeconftest(conftest)
        pytester.makepyfile(_PASSING_TEST)
        before = dict(os.environ)

        result = pytester.runpytest_inprocess("-p", "no:cacheprovider")

        assert (result.ret != 0, dict(os.environ)) == (failed, before)
