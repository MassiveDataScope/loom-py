"""The ``loom_isolation`` plugin, as an inner pytest run sees it on a hostile host."""

from __future__ import annotations

import json
import os

import pytest

_HOSTILE_HOST = {
    "AWS_PROFILE": "host-profile",
    "AWS_DEFAULT_PROFILE": "host-profile",
    "AWS_SESSION_TOKEN": "host-token",
    "LOOM__APP__NAME": "bogus",
    "APP__X": "bogus",
}
_RECORD_ENVIRONMENT = """
import json, os, pathlib
def test_record_environment():
    pathlib.Path("seen.json").write_text(json.dumps(dict(os.environ)))
"""
_PREFIX_OPTION = '[tool.pytest.ini_options]\nloom_isolation_prefixes = ["APP__"]\n'
_PROJECT_REGION = '[tool.pytest_env]\nAWS_DEFAULT_REGION = "eu-west-1"\n'
_HIDDEN_PROFILE = dict.fromkeys(("AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_SESSION_TOKEN")) | {
    "AWS_CONFIG_FILE": os.devnull,
    "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
}
_CLAIMS = {
    "host aws profile hidden": ("", (), _HIDDEN_PROFILE),
    "loom overrides dropped": ("", (), {"LOOM__APP__NAME": None}),
    "ini prefix dropped": (_PREFIX_OPTION, (), {"APP__X": None}),
    "pytest-env value wins": (_PROJECT_REGION, (), {"AWS_DEFAULT_REGION": "eu-west-1"}),
    "disabled keeps the host": ("", ("-p", "no:loom_isolation"), {"AWS_PROFILE": "host-profile"}),
}


@pytest.fixture
def hostile_host(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """The host exports an AWS profile, a broken AWS config file and stray overrides."""
    broken_config = pytester.path / "host-aws-config"
    broken_config.write_text("[[[ not an ini file\n", encoding="utf-8")
    for name, value in {**_HOSTILE_HOST, "AWS_CONFIG_FILE": str(broken_config)}.items():
        monkeypatch.setenv(name, value)


@pytest.mark.usefixtures("hostile_host")
@pytest.mark.parametrize(("project", "args", "expected"), _CLAIMS.values(), ids=list(_CLAIMS))
def test_the_inner_run_sees_the_isolated_environment(
    pytester: pytest.Pytester, project: str, args: tuple[str, ...], expected: dict[str, str | None]
) -> None:
    pytester.makepyprojecttoml(project)
    pytester.makepyfile(_RECORD_ENVIRONMENT)

    pytester.runpytest_subprocess("-p", "no:cacheprovider", *args).assert_outcomes(passed=1)

    seen = json.loads((pytester.path / "seen.json").read_text(encoding="utf-8"))
    assert {name: seen.get(name) for name in expected} == expected
