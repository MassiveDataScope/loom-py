"""Containers for use-case construction tests."""

import pytest

from loom.core.di.container import LoomContainer
from loom.core.di.scope import Scope
from loom.core.stores.repository.registration import classify_key
from loom.core.use_case.factory import main_repository
from tests.unit.core.use_case.construction.test_verify import AcmeItem, AcmeItemRepo


@pytest.fixture
def mapped_repository() -> LoomContainer:
    """Map the model's repository without publishing capabilities."""
    container = LoomContainer(classify_key=classify_key, implicit=main_repository)
    container.register(AcmeItemRepo, AcmeItemRepo, scope=Scope.APPLICATION)
    container.register_repo(AcmeItem, AcmeItemRepo)
    return container
