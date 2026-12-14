"""Check sets and application check modules for the deploy-check tests.

The entry points target check sets of this module, or modules that do not
import, so a test builds the installed set it needs from them.

Each call of :func:`write_failing_check_module` writes a module registering
one error check under an area unique to the test directory, so the global
registry never holds two checks with one id. The check fails, or raises, only
when the configuration sets its trigger key, so it stays inert for every other
test in the process.

:class:`CheckCalls` hands out checks and preparers that record when they run.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from importlib.metadata import EntryPoint
from pathlib import Path
from typing import Protocol, TypedDict, Unpack

from loom.core.checks import (
    DEPLOY_CHECKS_GROUP,
    UNSCOPED,
    CheckRun,
    CheckScope,
    CheckSet,
    DeployReport,
    Finding,
    Prepare,
    RunCheck,
)
from loom.core.config import ConfigContext, ConfigError
from loom.core.environment import Environment
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.testing import make

_NON_IDENTIFIER = re.compile(r"\W", re.ASCII)
_SOURCE = """\
from loom.core.checks import Finding, deploy_check


@deploy_check("{check_id}")
def _triggered(config):
    if not config.has("{trigger}"):
        return None
    {outcome}
"""
_FINDS = 'return Finding(message="{trigger} is set", hint="unset {trigger}")'
_RAISES = 'raise RuntimeError("{check_id} raised")'

BILLING_CHECK = "billing.gateway.E001"

BILLING_CHECKS = CheckSet()
BILLING_CHECKS.register(BILLING_CHECK)(
    lambda config: Finding(message="gateway is sandbox", hint="use live")
)

SHIPPING_CHECKS = CheckSet()
"""Registers the id of ``BILLING_CHECKS`` a second time."""
SHIPPING_CHECKS.register(BILLING_CHECK)(lambda config: None)

BILLING = EntryPoint("billing", f"{__name__}:BILLING_CHECKS", DEPLOY_CHECKS_GROUP)
DISCOVERY = EntryPoint("app.entry_points", "loom.core.discovery.checks:CHECKS", DEPLOY_CHECKS_GROUP)
SHIPPING = EntryPoint("shipping", f"{__name__}:SHIPPING_CHECKS", DEPLOY_CHECKS_GROUP)
BILLING_WITHOUT_ITS_GATEWAY = EntryPoint(
    "billing", "acme_gateway.checks:CHECKS", DEPLOY_CHECKS_GROUP
)
"""A check set whose module needs ``acme_gateway``, which is never installed."""
REST_WITHOUT_ITS_MODULE = EntryPoint("app.rest", "loom.x:CHECKS", DEPLOY_CHECKS_GROUP)
"""A check set in a module of loom that does not exist."""

ONLY_BILLING = make(InstalledEntryPoints, entries=[BILLING])

APP_WITH_AN_UNKNOWN_GROUP = {"name": "acme", "entry_points": ["acme.unknown"]}
"""An ``app`` section declaring one required entry-point group nothing provides."""
UNKNOWN_GROUP_MESSAGE = "app.entry_points group 'acme.unknown' has no installed entry point."
UNKNOWN_GROUP_WARNING = (
    "loom.checks.deploy_warned",
    logging.WARNING,
    {"loom.checks.id": "loom.discovery.W001", "loom.checks.message": UNKNOWN_GROUP_MESSAGE},
    "",
)
"""The entry (``CapturedLog.entries``) a deployed start-up logs on ``loom.core.checks`` for it."""
UNLOADABLE_BILLING = make(InstalledEntryPoints, entries=[BILLING_WITHOUT_ITS_GATEWAY])


class DeployRunOverrides(TypedDict, total=False):
    installed: InstalledEntryPoints
    environment: Environment
    application: CheckSet


class DeployReportFactory(Protocol):
    """Run deploy checks against a configuration with optional run inputs."""

    def __call__(
        self,
        config: ConfigContext,
        *,
        scope: CheckScope = UNSCOPED,
        **overrides: Unpack[DeployRunOverrides],
    ) -> DeployReport: ...


@dataclass(frozen=True)
class FailingCheckModule:
    """A module registering an error check that fails when *trigger* is set.

    Attributes:
        module: Importable name, once *directory* is on ``sys.path``.
        check_id: Id of the registered check.
        trigger: Configuration key whose presence makes the check fail.
        directory: Directory holding the module.
    """

    module: str
    check_id: str
    trigger: str
    directory: Path

    def checks_section(self) -> dict[str, list[str]]:
        """Return the ``checks`` section listing the module."""
        return {"modules": [self.module]}


def write_failing_check_module(tmp_path: Path, *, raising: bool = False) -> FailingCheckModule:
    """Write the module into *tmp_path* and describe it; its check raises when *raising*."""
    unique = f"{tmp_path.parent.name}_{tmp_path.name}"
    area = f"apptest_{_NON_IDENTIFIER.sub('_', unique)}".lower()
    module = f"{area}_checks"
    check = FailingCheckModule(
        module=module,
        check_id=f"{area}.E001",
        trigger=f"{area}.unsafe",
        directory=tmp_path,
    )
    tmp_path.mkdir(parents=True, exist_ok=True)
    outcome = (_RAISES if raising else _FINDS).format(
        check_id=check.check_id, trigger=check.trigger
    )
    (tmp_path / f"{module}.py").write_text(
        _SOURCE.format(check_id=check.check_id, trigger=check.trigger, outcome=outcome),
        encoding="utf-8",
    )
    return check


class CheckCalls:
    """Checks and preparers that record their name, in call order, when they run.

    Attributes:
        calls: The names, one per call.
    """

    def __init__(self) -> None:
        self.calls: list[str] = []

    def check(self, name: str, *, raises: Exception | None = None) -> RunCheck:
        """A check recording *name* that finds nothing, or raises *raises* when given."""

        def run_check(run: CheckRun) -> Finding | None:
            self.calls.append(name)
            if raises is not None:
                raise raises
            return None

        return run_check

    def preparer(self, name: str, *, refusal: ConfigError | None = None) -> Prepare:
        """A preparer recording *name* that reads ``(name,)``, or raises *refusal* when given."""

        def prepare(run: CheckRun) -> tuple[object, ...]:
            self.calls.append(name)
            if refusal is not None:
                raise refusal
            return (name,)

        return prepare
