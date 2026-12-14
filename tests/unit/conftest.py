"""Fixtures shared by unit tests across packages."""

from __future__ import annotations

from typing import Unpack

import pytest

from loom.core.checks import UNSCOPED, CheckRun, CheckScope, DeployReport
from loom.core.config import ConfigContext
from loom.core.discovery.base import AppComponents
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.testing import make
from tests.helpers.deploy_checks import DeployReportFactory, DeployRunOverrides


@pytest.fixture
def deploy_report(installed: InstalledEntryPoints) -> DeployReportFactory:
    """Run the installed checks by default, with overrides for the inputs under test."""

    def run(
        config: ConfigContext,
        *,
        scope: CheckScope = UNSCOPED,
        **overrides: Unpack[DeployRunOverrides],
    ) -> DeployReport:
        inputs = {
            "installed": installed,
            "scan": lambda: AppComponents.from_classes(()),
            **overrides,
        }
        return make(CheckRun, config=config, **inputs).run(scope)

    return run
