"""The ``loom_isolation`` plugin, as an inner pytest run sees it on a hostile host."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Callable
from functools import cache
from typing import NamedTuple

import pytest

from loom.pytest_isolation import FAKE_AWS_SETUP

_HOSTILE_HOST = {
    "AWS_PROFILE": "host-profile",
    "AWS_DEFAULT_PROFILE": "host-profile",
    "AWS_SESSION_TOKEN": "host-token",
    "AWS_CONFIG_FILE": "/host/.aws/config",
    "AWS_SHARED_CREDENTIALS_FILE": "/host/.aws/credentials",
    "AWS_ENDPOINT_URL": "https://host.example",
    "AWS_ACCESS_KEY_ID": "host-key",
    "AWS_SECRET_ACCESS_KEY": "host-secret",
    "AWS_DEFAULT_REGION": "eu-central-1",
    "LOOM__APP__NAME": "host",
    "LOOM_ENV": "production",
    "LOOM_CONFIG_DIR": "/host/config",
    "LOOM_DB_PASSWORD_APP": "host-secret",
    "LOOM_AWS_IT_URL": "http://localhost:4566",
    "APP__X": "host",
}
_RECORD_AT_IMPORT = (
    "import json, os, pathlib\npathlib.Path('seen.json').write_text(json.dumps(dict(os.environ)))\n"
)
_INNER_TEST = "import os\n\ndef test_isolated():\n    assert 'LOOM__APP__NAME' not in os.environ\n"
_HOST_SESSION = ("AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_SESSION_TOKEN", "AWS_ENDPOINT_URL")
_PROJECT_VALUES = {"AWS_DEFAULT_REGION": "eu-west-1", "LOOM__APP__NAME": "project"}
_PROJECT_ENV = "[tool.pytest_env]\n" + "".join(f'{k} = "{v}"\n' for k, v in _PROJECT_VALUES.items())
_PREFIXES = "[tool.pytest.ini_options]\nloom_isolation_prefixes = [{}]\n"
_AUTOLOAD_OFF = ("-p", "loom_isolation")
_CLAIMS = {
    "aws session dropped": ("", (), dict.fromkeys(_HOST_SESSION)),
    "fake aws setup set": ("", (), FAKE_AWS_SETUP),
    "loom overrides dropped": ("", (), {"LOOM__APP__NAME": None}),
    "selectors dropped": ("", (), {"LOOM_ENV": None, "LOOM_CONFIG_DIR": None}),
    "database passwords dropped": ("", (), {"LOOM_DB_PASSWORD_APP": None}),
    "other loom variables kept": ("", (), {"LOOM_AWS_IT_URL": "http://localhost:4566"}),
    "unlisted prefix kept": ("", (), {"APP__X": "host"}),
    "ini prefix dropped": (_PREFIXES.format('"APP__"'), (), {"APP__X": None}),
    "pytest-env wins over default and drop": (_PROJECT_ENV, (), _PROJECT_VALUES),
    "named with autoload off": ("", _AUTOLOAD_OFF, {"LOOM__APP__NAME": None}),
    "turned off": ("", ("-p", "no:loom_isolation"), {"AWS_PROFILE": "host-profile"}),
}


class _InnerRun(NamedTuple):
    output: str
    seen: dict[str, str]


@pytest.fixture(scope="module")
def inner_run(tmp_path_factory: pytest.TempPathFactory) -> Callable[..., _InnerRun]:
    """Run an inner pytest once per project and arguments on the hostile host; cached."""

    @cache
    def run(project: str, args: tuple[str, ...]) -> _InnerRun:
        root = tmp_path_factory.mktemp("inner")
        (root / "pyproject.toml").write_text(project, encoding="utf-8")
        (root / "conftest.py").write_text(_RECORD_AT_IMPORT, encoding="utf-8")
        (root / "test_inner.py").write_text("def test_nothing():\n    pass\n", encoding="utf-8")
        env = {**os.environ, **_HOSTILE_HOST, "PYTEST_ADDOPTS": ""}
        if args == _AUTOLOAD_OFF:
            env["PYTEST_DISABLE_PLUGIN_AUTOLOAD"] = "1"
        command = [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", *args]
        done = subprocess.run(
            command, cwd=root, env=env, capture_output=True, text=True, check=False
        )
        seen_file = root / "seen.json"
        seen = json.loads(seen_file.read_text(encoding="utf-8")) if seen_file.exists() else {}
        return _InnerRun(done.stdout + done.stderr, seen)

    return run


@pytest.fixture
def hostile_host(monkeypatch: pytest.MonkeyPatch) -> None:
    """Export the hostile host into this process."""
    for name, value in _HOSTILE_HOST.items():
        monkeypatch.setenv(name, value)


class TestInnerRun:
    @pytest.mark.parametrize(("project", "args", "expected"), _CLAIMS.values(), ids=list(_CLAIMS))
    def test_a_conftest_reads_at_import(
        self,
        inner_run: Callable[..., _InnerRun],
        project: str,
        args: tuple[str, ...],
        expected: dict[str, str | None],
    ) -> None:
        seen = inner_run(project, args).seen

        assert {name: seen.get(name) for name in expected} == expected

    def test_a_blank_prefix_is_refused(self, inner_run: Callable[..., _InnerRun]) -> None:
        run = inner_run(_PREFIXES.format('" "'), ())

        assert "ERROR: loom_isolation_prefixes lists a blank prefix" in run.output


@pytest.mark.usefixtures("hostile_host")
class TestEmbeddedRun:
    def test_an_isolated_run_leaves_the_caller_as_it_was(self, pytester: pytest.Pytester) -> None:
        pytester.makepyfile(_INNER_TEST)
        before = dict(os.environ)

        pytester.runpytest_inprocess("-p", "no:cacheprovider").assert_outcomes(passed=1)

        assert dict(os.environ) == before

    def test_a_broken_conftest_leaves_the_caller_as_it_was(self, pytester: pytest.Pytester) -> None:
        pytester.makeconftest("raise RuntimeError('broken conftest')")
        before = dict(os.environ)

        pytester.runpytest_inprocess("-p", "no:cacheprovider")

        assert dict(os.environ) == before
