"""Fixtures of the seal tests."""

from __future__ import annotations

from collections.abc import Callable

import pytest

from loom.composition import Project
from loom.core.config import ConfigContext
from loom.core.di.container import LoomContainer
from loom.core.di.scope import Scope
from loom.core.execution import ExecutionResolver
from tests.helpers.composition import composition_project
from tests.unit.composition.phases.paths import SQLITE
from tests.unit.core.di.graph import acme
from tests.unit.core.di.seal.doubles import (
    ACME_CRM,
    AcmeBoundLedger,
    AcmeCrmAdapter,
    AcmeCrmMarker,
    AcmeCrmResolver,
)


@pytest.fixture
def sealed() -> LoomContainer:
    """A sealed container with one singleton, ``AcmeBoundLedger``."""
    container = LoomContainer()
    container.register(AcmeBoundLedger, AcmeBoundLedger, scope=Scope.APPLICATION)
    container.seal()
    return container


@pytest.fixture
def bound_crm() -> Callable[[Scope], LoomContainer]:
    """Build a container with the CRM adapter registered in the given scope."""

    def build(scope: Scope) -> LoomContainer:
        container = acme.container()
        container.kinds.declare_type(AcmeCrmMarker, ACME_CRM)
        container.register(AcmeCrmAdapter, AcmeCrmAdapter, scope=scope)
        return container

    return build


@pytest.fixture
def acme_resolver() -> ExecutionResolver:
    """Return a resolver for the declared CRM kind."""
    return AcmeCrmResolver()


@pytest.fixture
def crm_project() -> Project:
    """Compose the seal scenario with a relational store."""
    return composition_project(
        ConfigContext.from_dict(
            {
                "app": {"name": "acme", "job_service": "inline"},
                "stores": {"default": SQLITE, "settings": {"cursors": {"signing": "ephemeral"}}},
            }
        )
    )
