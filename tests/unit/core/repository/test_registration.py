"""Capability detection and default DI keys of the repository registration module."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from loom.core.config import ConfigError
from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel
from loom.core.stores.catalog import DEFAULT_STORE, store_binding
from loom.core.stores.repository import (
    BulkCreatable,
    Countable,
    Creatable,
    Deletable,
    FieldReadable,
    Listable,
    Readable,
    RepositoryCatalog,
    Updatable,
)
from loom.core.stores.repository.registration import (
    RepositoryCapabilities,
    RepositoryDecorator,
)
from loom.core.stores.repository.registry import (
    DefaultRepositoryBuilder,
    RepositoryBuildContext,
    RepositoryRegistration,
    RepositoryToken,
)
from loom.stores.dynamodb.repository import DynamoDBRepository
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.testing import make
from loom.testing.overrides import Override
from tests.helpers.repository_registration import registered_repository
from tests.unit.core.repository.conftest import (
    BulkOrderRepository,
    CountingBuilder,
    DefaultOrderRepository,
    Order,
    OrderLookup,
    RepositoryContainerFactory,
    UrgentOrder,
)


class TestRepositoryCapabilities:
    @pytest.mark.parametrize(
        ("repository_type", "as_collection", "expected"),
        [
            pytest.param(
                DynamoDBRepository,
                set,
                {Readable, Creatable, BulkCreatable, Updatable, Deletable},
                id="dynamodb-key-operations",
            ),
            pytest.param(BulkOrderRepository, set, {Creatable, BulkCreatable}, id="bulk-create"),
            pytest.param(
                SQLAlchemyRepository,
                tuple,
                (
                    Readable,
                    FieldReadable,
                    Creatable,
                    BulkCreatable,
                    Updatable,
                    Deletable,
                    Listable,
                    Countable,
                ),
                id="sqlalchemy-declaration-order",
            ),
        ],
    )
    def test_standard_protocols(
        self,
        repository_type: type,
        as_collection: Callable[[tuple[type, ...]], set[type] | tuple[type, ...]],
        expected: set[type] | tuple[type, ...],
    ) -> None:
        capabilities = make(RepositoryCapabilities, repository_type=repository_type)
        assert as_collection(capabilities.standard_protocols()) == expected


class TestDefaultKeys:
    def test_default_repository_omits_custom_protocols(
        self, default_order_bindings: LoomContainer
    ) -> None:
        assert not default_order_bindings.is_registered(OrderLookup)

    def test_unregistered_explicit_model_is_skipped(
        self, default_order_bindings: LoomContainer
    ) -> None:
        assert not default_order_bindings.is_registered(make(RepositoryToken, model=UrgentOrder))

    def test_derived_from_the_default_repository_type(
        self, bulk_order_bindings: LoomContainer
    ) -> None:
        container = bulk_order_bindings

        assert container.is_registered(Creatable[Order])
        assert container.is_registered(BulkCreatable[Order])
        assert not container.is_registered(Listable[Order])
        assert not container.is_registered(Readable[Order])

    def test_no_default_type_binds_no_capability(
        self, repository_container: RepositoryContainerFactory
    ) -> None:
        container = repository_container({DEFAULT_STORE: (Order,)})

        assert container.is_registered(make(RepositoryToken, model=Order))
        assert not container.is_registered(Readable[Order])
        assert not container.is_registered(Creatable[Order])

    def test_capability_key_only_binding_is_refused(
        self, repository_container: RepositoryContainerFactory
    ) -> None:
        container = LoomContainer()
        container.register_instance(Creatable[Order], object())

        with pytest.raises(ConfigError, match="Override.repository"):
            repository_container(
                {DEFAULT_STORE: (Order,)},
                default_repository_type=BulkOrderRepository,
                container=container,
            )

    def test_capability_resolves_through_repository_token(
        self, bulk_order_bindings: LoomContainer
    ) -> None:
        container = bulk_order_bindings
        double = object()
        container.register_instance(make(RepositoryToken, model=Order), double)

        assert container.resolve(Creatable[Order]) is double
        assert container.resolve(BulkCreatable[Order]) is double
        assert container.resolve_repo(Order) is double

    def test_override_reaches_capability_and_both_catalog_lookups(
        self, bulk_order_bindings: LoomContainer
    ) -> None:
        container = bulk_order_bindings
        catalog = RepositoryCatalog(container, {DEFAULT_STORE: (Order,)})
        original = catalog[Order]
        double = object()

        with Override.repository(Order, double).apply(container):
            assert container.resolve(Creatable[Order]) is double
            assert catalog[Order] is double
            assert catalog.for_table("registration_orders") is double

        assert container.resolve(Creatable[Order]) is original
        assert catalog[Order] is original
        assert catalog.for_table("registration_orders") is original


class _Wrapped:
    def __init__(self, repository: Any) -> None:
        self.repository = repository


class _CountingDecorator:
    def __init__(self) -> None:
        self.calls = 0

    def __call__(self, repository: Any) -> Any:
        self.calls += 1
        return _Wrapped(repository)


class TestProviderMemo:
    def test_every_key_of_the_model_resolves_the_same_instance(
        self, bulk_order_bindings: LoomContainer
    ) -> None:
        container = bulk_order_bindings

        primary = container.resolve(make(RepositoryToken, model=Order))

        assert container.resolve(Creatable[Order]) is primary
        assert container.resolve(BulkCreatable[Order]) is primary

    def test_a_registered_decorator_is_applied_once_per_model(
        self, bulk_order_bindings: LoomContainer
    ) -> None:
        container = bulk_order_bindings
        decorator = _CountingDecorator()
        container.register_instance(RepositoryDecorator, decorator)

        primary = container.resolve(make(RepositoryToken, model=Order))
        container.resolve(Creatable[Order])
        container.resolve(BulkCreatable[Order])

        assert isinstance(primary, _Wrapped)
        assert isinstance(primary.repository, BulkOrderRepository)
        assert decorator.calls == 1

    def test_the_repository_is_untouched_without_a_decorator(
        self, bulk_order_bindings: LoomContainer
    ) -> None:
        container = bulk_order_bindings

        assert isinstance(
            container.resolve(make(RepositoryToken, model=Order)), BulkOrderRepository
        )

    def test_every_lookup_returns_the_instance_the_provider_built_once(
        self, repository_container: RepositoryContainerFactory
    ) -> None:
        built: list[object] = []

        def build(context: RepositoryBuildContext) -> object:
            repository = object()
            built.append(repository)
            return repository

        container = repository_container(
            {DEFAULT_STORE: (Order,)},
            default_repository_type=BulkOrderRepository,
            default_builder=build,
        )
        catalog = RepositoryCatalog(container, {DEFAULT_STORE: (Order,)})

        primary = catalog[Order]

        assert container.resolve(Creatable[Order]) is primary
        assert container.resolve(BulkCreatable[Order]) is primary
        assert container.resolve_repo(Order) is primary
        assert catalog.for_table("registration_orders") is primary
        assert built == [primary]


class TestRepositoryRegistration:
    @pytest.mark.parametrize(
        ("model", "default", "expected"),
        [
            pytest.param(Order, DefaultOrderRepository, BulkOrderRepository, id="registered-wins"),
            pytest.param(
                UrgentOrder, DefaultOrderRepository, DefaultOrderRepository, id="subclass-default"
            ),
            pytest.param(UrgentOrder, None, None, id="subclass-without-default"),
        ],
    )
    def test_selects_the_registered_type_or_default(
        self, model: type[BaseModel], default: type | None, expected: type | None
    ) -> None:
        with registered_repository(Order, BulkOrderRepository):
            selected = RepositoryRegistration.repository_type_for(model, default)

        assert selected is expected

    def test_subclass_can_register_its_own_repository(self) -> None:
        with (
            registered_repository(Order, BulkOrderRepository),
            registered_repository(UrgentOrder, DefaultOrderRepository),
        ):
            selected = RepositoryRegistration.repository_type_for(UrgentOrder, None)

        assert selected is DefaultOrderRepository

    def test_subclass_uses_the_default_binding(
        self, repository_container: RepositoryContainerFactory, builder: CountingBuilder
    ) -> None:
        with registered_repository(Order, BulkOrderRepository):
            container = repository_container(
                {DEFAULT_STORE: (UrgentOrder,)}, default_repository_type=DefaultOrderRepository
            )

        container.resolve_repo(UrgentOrder)

        assert (builder.builds, set(container.bindings())) == (
            {UrgentOrder: 1},
            {
                store_binding(DefaultRepositoryBuilder, DEFAULT_STORE),
                make(RepositoryToken, model=UrgentOrder),
                Readable[UrgentOrder],
            },
        )
