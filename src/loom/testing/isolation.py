"""Keep the host's AWS profile and loom variables out of a test run.

A pytest plugin, on wherever loom is installed through the ``loom_isolation``
entry point; ``-p no:loom_isolation`` turns it off. Before any conftest loads,
it points botocore's config and credentials files at :data:`os.devnull`,
removes the profile and session variables, sets fake keys and a fixed region,
and drops every inherited variable whose name starts with loom's override
prefix or a prefix the ``loom_isolation_prefixes`` ini option lists. It runs
before pytest-env, so every value a project sets there wins.
"""

from __future__ import annotations

import os
from collections.abc import Generator
from typing import Final

import pytest

from loom.core.environment import OVERRIDE_PREFIX

PREFIXES_OPTION: Final = "loom_isolation_prefixes"
_ABSENT_FILES: Final = ("AWS_CONFIG_FILE", "AWS_SHARED_CREDENTIALS_FILE")
_PROFILE_VARIABLES: Final = ("AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_SESSION_TOKEN")
_FAKE_AWS: Final = {
    "AWS_ACCESS_KEY_ID": "testing",
    "AWS_SECRET_ACCESS_KEY": "testing",
    "AWS_DEFAULT_REGION": "us-east-1",
}


def pytest_addoption(parser: pytest.Parser) -> None:
    """Declare ``loom_isolation_prefixes``, the further variable prefixes to drop."""
    parser.addini(
        PREFIXES_OPTION,
        "prefixes of inherited environment variables to drop, besides loom's own",
        "linelist",  # type: ignore[maybe-unrecognized-str-typeform]
        [],
    )


@pytest.hookimpl(wrapper=True)
def pytest_load_initial_conftests(early_config: pytest.Config) -> Generator[None, None, None]:
    """Isolate the process environment before the conftests and the tests read it.

    A wrapper runs before every plain implementation of the hook, pytest-env's
    ``tryfirst`` one included, so the values a project sets there land on top.
    """
    prefixes = (OVERRIDE_PREFIX, *early_config.getini(PREFIXES_OPTION))
    for name in [name for name in os.environ if name.startswith(prefixes)]:
        del os.environ[name]
    for name in _PROFILE_VARIABLES:
        os.environ.pop(name, None)
    os.environ.update(dict.fromkeys(_ABSENT_FILES, os.devnull))
    os.environ.update(_FAKE_AWS)
    return (yield)
