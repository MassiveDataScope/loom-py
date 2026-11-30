"""Keep the host's AWS setup, loom's selectors and database passwords out of a test run.

A pytest plugin, on wherever loom is installed through the ``loom_isolation``
entry point; ``-p no:loom_isolation`` turns it off. Before any conftest loads
it drops every inherited ``AWS_*`` variable, the ``LOOM__*`` overrides, the
:data:`~loom.core.environment_variables.HOST_SELECTORS`, the
``LOOM_DB_PASSWORD_*`` passwords and every prefix the
``loom_isolation_prefixes`` ini option lists, then sets
:data:`FAKE_AWS_SETUP`. It runs before pytest-env, so a value a project sets
there wins. Every exit restores the environment it found.

Load it by its entry point name. With autoload on it is already loaded, and
``-p loom.pytest_isolation`` or ``pytest_plugins`` naming this module
registers it a second time and pytest stops. With
``PYTEST_DISABLE_PLUGIN_AUTOLOAD`` set, turn it on with ``-p loom_isolation``
or ``-p loom.pytest_isolation``; from ``pytest_plugins`` it loads after the
conftests and isolates nothing.
"""

from __future__ import annotations

import os
from collections.abc import Generator, Mapping
from types import MappingProxyType
from typing import Final

import pytest

from loom.core.environment_variables import DB_PASSWORD_PREFIX, HOST_SELECTORS, OVERRIDE_PREFIX

FAKE_AWS_SETUP: Final[Mapping[str, str]] = MappingProxyType(
    {
        "AWS_CONFIG_FILE": os.devnull,
        "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
        "AWS_ACCESS_KEY_ID": "testing",
        "AWS_SECRET_ACCESS_KEY": "testing",
        "AWS_DEFAULT_REGION": "us-east-1",
        "AWS_EC2_METADATA_DISABLED": "true",
    }
)
"""The AWS variables a test run starts with: fake keys, a region, no files, no metadata service."""

_PREFIXES_OPTION: Final = "loom_isolation_prefixes"
_AWS_PREFIX: Final = "AWS_"
_DROPPED: Final = pytest.StashKey[int]()


def pytest_addoption(parser: pytest.Parser) -> None:
    """Declare ``loom_isolation_prefixes``, the further variable prefixes to drop."""
    parser.addini(
        _PREFIXES_OPTION,
        help="prefixes of inherited variables to drop, besides AWS_*, loom's overrides, "
        "selectors and database passwords",
        type="linelist",  # type: ignore[maybe-unrecognized-str-typeform]
        default=[],
    )


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_load_initial_conftests(early_config: pytest.Config) -> Generator[None, None, None]:
    """Swap the host's AWS setup, overrides, selectors and passwords for the fake setup."""
    prefixes = (_AWS_PREFIX, OVERRIDE_PREFIX, DB_PASSWORD_PREFIX, *_listed_prefixes(early_config))
    inherited = dict(os.environ)
    early_config.add_cleanup(lambda: _replace_environment(inherited))
    dropped = [name for name in inherited if name.startswith(prefixes) or name in HOST_SELECTORS]
    for name in dropped:
        del os.environ[name]
    os.environ.update(FAKE_AWS_SETUP)
    early_config.stash[_DROPPED] = len(dropped)
    return (yield)


def pytest_report_header(config: pytest.Config) -> str | None:
    """Say how many inherited variables the run dropped, and how to keep them."""
    dropped = config.stash.get(_DROPPED, None)
    if dropped is None:
        return None
    return f"loom_isolation: {dropped} inherited variables dropped; -p no:loom_isolation keeps them"


def _listed_prefixes(config: pytest.Config) -> list[str]:
    prefixes: list[str] = config.getini(_PREFIXES_OPTION)
    if any(not prefix.strip() for prefix in prefixes):
        raise pytest.UsageError(f"{_PREFIXES_OPTION} lists a blank prefix, which drops everything")
    return prefixes


def _replace_environment(environment: dict[str, str]) -> None:
    os.environ.clear()
    os.environ.update(environment)
