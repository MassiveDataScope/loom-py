"""Keep the host's AWS setup and loom variables out of a test run.

A pytest plugin, on wherever loom is installed through the ``loom_isolation``
entry point; ``-p no:loom_isolation`` turns it off. With plugin autoload
disabled, load it by that name (``-p loom_isolation``), never by this module's
path: pytest would register it twice and stop. Before any conftest loads, it
drops every inherited ``AWS_*`` variable, loom override and variable whose
name starts with a prefix the ``loom_isolation_prefixes`` ini option lists,
then sets fake AWS credentials, a fixed region and no AWS config files. It
runs before pytest-env, so every value a project sets there wins. When the
session ends it restores the environment it found.
"""

from __future__ import annotations

import os
from collections.abc import Generator
from typing import Final

import pytest

from loom.core.environment_variables import OVERRIDE_PREFIX

_PREFIXES_OPTION: Final = "loom_isolation_prefixes"
_AWS_PREFIX: Final = "AWS_"
_TEST_VALUES: Final = {
    "AWS_CONFIG_FILE": os.devnull,
    "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
    "AWS_ACCESS_KEY_ID": "testing",
    "AWS_SECRET_ACCESS_KEY": "testing",
    "AWS_DEFAULT_REGION": "us-east-1",
}
_INHERITED: Final = pytest.StashKey[dict[str, str]]()


def pytest_addoption(parser: pytest.Parser) -> None:
    """Declare ``loom_isolation_prefixes``, the further variable prefixes to drop."""
    parser.addini(
        _PREFIXES_OPTION,
        help="prefixes of inherited environment variables to drop, besides AWS_ and loom's own",
        type="linelist",  # type: ignore[maybe-unrecognized-str-typeform]
        default=[],
    )


@pytest.hookimpl(wrapper=True)
def pytest_load_initial_conftests(early_config: pytest.Config) -> Generator[None, None, None]:
    """Replace the inherited AWS setup and loom variables with the test values."""
    early_config.stash[_INHERITED] = dict(os.environ)
    prefixes = (_AWS_PREFIX, OVERRIDE_PREFIX, *early_config.getini(_PREFIXES_OPTION))
    for name in [name for name in os.environ if name.startswith(prefixes)]:
        del os.environ[name]
    os.environ.update(_TEST_VALUES)
    return (yield)


def pytest_unconfigure(config: pytest.Config) -> None:
    """Restore the environment the session started with."""
    inherited = config.stash.get(_INHERITED, None)
    if inherited is None:
        return
    os.environ.clear()
    os.environ.update(inherited)
