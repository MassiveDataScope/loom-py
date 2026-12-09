"""Fixtures for inspecting and composing use-case factories."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Unpack

import pytest

from loom.core.di.container import LoomContainer
from loom.core.di.graph import ClassNode
from loom.core.di.introspection import KeyDependency, RepoDependency
from loom.core.di.scope import Scope
from loom.core.stores.repository import Listable
from loom.core.stores.repository.registration import (
    RepositoryBindingSpec,
    RepositoryRegistration,
    classify_key,
)
from loom.core.use_case.factory import UseCaseFactory, main_repository
from loom.core.use_case.use_case import UseCase
from loom.testing import InMemoryRepository, make
from tests.unit.core.doubles import IOrderRepo
from tests.unit.core.use_case.doubles import AcmeProduct, FakeProductRepo


@pytest.fixture
def dependencies() -> Callable[[UseCaseFactory, type], list[tuple[str, object]]]:
    """Read the injection keys and repository dependencies from a factory's graph."""

    def inspect(factory: UseCaseFactory, use_case_type: type) -> list[tuple[str, object]]:
        return [
            (name, dependency.key if isinstance(dependency, KeyDependency) else dependency)
            for name, dependency in factory.graph.constructor(ClassNode(use_case_type))
            if isinstance(dependency, KeyDependency | RepoDependency)
        ]

    return inspect


@pytest.fixture
def container_with() -> Callable[[Unpack[tuple[tuple[type, object], ...]]], LoomContainer]:
    def provider_of(instance: object) -> Callable[[], object]:
        def provide() -> object:
            return instance

        return provide

    def bind(*pairs: tuple[type, object]) -> LoomContainer:
        container = LoomContainer(classify_key=classify_key, implicit=main_repository)
        for interface, instance in pairs:
            container.register(interface, provider_of(instance), scope=Scope.REQUEST)
        return container

    return bind


@pytest.fixture
def container_mapping_repository() -> Callable[[type, type], LoomContainer]:
    def bind(model: type, repository: type) -> LoomContainer:
        container = LoomContainer(classify_key=classify_key, implicit=main_repository)
        container.register(repository, repository, scope=Scope.APPLICATION)
        container.register_repo(model, repository)
        return container

    return bind


@pytest.fixture
def unserved_product_repository(
    request: pytest.FixtureRequest,
    container_mapping_repository: Callable[[type, type], LoomContainer],
) -> LoomContainer:
    container = container_mapping_repository(AcmeProduct, FakeProductRepo)
    if request.param:
        container.register(Listable[AcmeProduct], FakeProductRepo, scope=Scope.APPLICATION)
    return container


@pytest.fixture
def use_case_with_unresolvable_annotations() -> type[UseCase[Any, Any]]:
    """Build a UseCase whose ``__init__`` annotations only ``inspect`` can read."""

    def __init__(self: Any, repo: Any) -> None:
        self._repo = repo

    async def execute(self: Any) -> None:
        return None

    __init__.__annotations__ = {"repo": IOrderRepo, "return": "NotImportable"}
    return type(
        "UnresolvableAnnotationsUseCase",
        (UseCase,),
        {"__init__": __init__, "execute": execute},
    )


@pytest.fixture
def invoker_repository() -> Callable[[LoomContainer], None]:
    from tests.unit.core.use_case.test_invoker import InvokerItem

    repository = InMemoryRepository(InvokerItem)
    registration = make(
        RepositoryRegistration, model=InvokerItem, repository_type=InMemoryRepository
    )

    def bind(container: LoomContainer) -> None:
        RepositoryBindingSpec.serving(registration).bind(container, lambda: repository)

    return bind
