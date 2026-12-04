"""Capability detection and default DI keys of the repository registration module."""

from __future__ import annotations

import pytest

from loom.core.config import ConfigError
from loom.core.di.container import LoomContainer
from loom.core.errors import InvalidValue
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
    RepositoryBindingSpec,
    RepositoryCapabilities,
    RepositoryDecorator,
)
from loom.core.stores.repository.registry import (
    DefaultRepositoryBuilder,
    RepositoryRegistration,
    RepositoryToken,
)
from loom.stores.dynamodb.repository import DynamoDBRepository
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.testing import make
from loom.testing.overrides import Override
from tests.unit.core._doubles import RepositoryRegistrationFactory
from tests.unit.core.repository._doubles import (
    ORDER_MODELS,
    BulkOrderRepository,
    CountingDecorator,
    DefaultOrderRepository,
    Order,
    OrderAudit,
    OrderLookup,
    RegisteredOrderRepository,
    RepositoryContainerFactory,
    UrgentOrder,
    WrappedRepository,
)
from tests.unit.core.repository.conftest import CountingBuilder


class TestRepositoryCapabilities:
    @pytest.mark.parametrize(
        ("repository_type", "expected"),
        [
            pytest.param(
                DynamoDBRepository,
                (Readable, Creatable, BulkCreatable, Updatable, Deletable),
                id="dynamodb-key-operations",
            ),
            pytest.param(BulkOrderRepository, (Creatable, BulkCreatable), id="bulk-create"),
            pytest.param(
                SQLAlchemyRepository,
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
    def test_standard_protocols_follow_declaration_order(
        self,
        repository_type: type,
        expected: tuple[type, ...],
    ) -> None:
        capabilities = make(RepositoryCapabilities, repository_type=repository_type)
        assert capabilities.standard_protocols() == expected

    def test_keys_deduplicate_specializations_of_the_same_protocol(
        self, repository_with_repeated_lookup: type
    ) -> None:
        capabilities = make(RepositoryCapabilities, repository_type=repository_with_repeated_lookup)

        assert capabilities.keys_for(Order) == (OrderLookup,)


class TestRepositoryBindingSpec:
    def test_can_bind_the_same_spec_twice(self) -> None:
        container = LoomContainer()
        spec = RepositoryBindingSpec.serving(Order, BulkOrderRepository)
        spec.bind(container, BulkOrderRepository)
        repository = container.resolve(Creatable[Order])

        spec.bind(container, BulkOrderRepository)

        assert container.resolve(Creatable[Order]) is repository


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
        assert bulk_order_bindings.is_registered(Creatable[Order])
        assert bulk_order_bindings.is_registered(BulkCreatable[Order])
        assert not bulk_order_bindings.is_registered(Listable[Order])
        assert not bulk_order_bindings.is_registered(Readable[Order])

    def test_no_default_type_binds_no_capability(
        self, repository_container: RepositoryContainerFactory
    ) -> None:
        container = repository_container(ORDER_MODELS)

        assert container.is_registered(make(RepositoryToken, model=Order))
        assert not container.is_registered(Readable[Order])
        assert not container.is_registered(Creatable[Order])

    def test_capability_key_only_binding_is_refused(
        self, repository_container: RepositoryContainerFactory
    ) -> None:
        container = LoomContainer()
        container.register_instance(Creatable[Order], object())

        with pytest.raises(ConfigError) as error:
            repository_container(
                ORDER_MODELS,
                default_repository_type=BulkOrderRepository,
                container=container,
            )

        assert str(error.value) == (
            "Repository capability "
            "loom.core.stores.repository.capabilities.Creatable[tests.unit.core.repository._doubles.Order]"
            " is bound independently; use Override.repository(Model, double) in loom.testing"
        )

    def test_capability_resolves_through_repository_token(
        self, bulk_order_bindings: LoomContainer
    ) -> None:
        double = object()
        bulk_order_bindings.register_instance(make(RepositoryToken, model=Order), double)

        assert bulk_order_bindings.resolve(Creatable[Order]) is double
        assert bulk_order_bindings.resolve(BulkCreatable[Order]) is double
        assert bulk_order_bindings.resolve_repo(Order) is double

    def test_override_reaches_capability(self, bulk_order_bindings: LoomContainer) -> None:
        original = bulk_order_bindings.resolve(Creatable[Order])
        double = object()

        with Override.repository(Order, double).apply(bulk_order_bindings):
            overridden = bulk_order_bindings.resolve(Creatable[Order])

        assert (overridden, bulk_order_bindings.resolve(Creatable[Order])) == (double, original)


class TestProviderMemo:
    def test_a_registered_decorator_is_applied_once_per_model(
        self, bulk_order_bindings: LoomContainer
    ) -> None:
        decorator = CountingDecorator()
        bulk_order_bindings.register_instance(RepositoryDecorator, decorator)

        primary = bulk_order_bindings.resolve(make(RepositoryToken, model=Order))
        bulk_order_bindings.resolve(Creatable[Order])
        bulk_order_bindings.resolve(BulkCreatable[Order])

        assert isinstance(primary, WrappedRepository)
        assert isinstance(primary.repository, BulkOrderRepository)
        assert decorator.calls == 1

    def test_the_repository_is_untouched_without_a_decorator(
        self, bulk_order_bindings: LoomContainer
    ) -> None:
        assert isinstance(
            bulk_order_bindings.resolve(make(RepositoryToken, model=Order)), BulkOrderRepository
        )

    def test_every_lookup_returns_the_instance_the_provider_built_once(
        self, bulk_order_bindings: LoomContainer, bulk_order_builder: CountingBuilder
    ) -> None:
        catalog = RepositoryCatalog(bulk_order_bindings, ORDER_MODELS)
        primary = catalog[Order]

        assert (
            bulk_order_bindings.resolve(Creatable[Order]),
            bulk_order_bindings.resolve(BulkCreatable[Order]),
            bulk_order_bindings.resolve_repo(Order),
            catalog.for_table("registration_orders"),
            bulk_order_builder.instances,
        ) == (primary, primary, primary, primary, [primary])


@pytest.mark.usefixtures("registered_order")
class TestRepositoryRegistration:
    @pytest.mark.parametrize(
        ("model", "expected"),
        [
            pytest.param(Order, BulkOrderRepository, id="registered-wins"),
            pytest.param(UrgentOrder, DefaultOrderRepository, id="subclass-default"),
        ],
    )
    def test_selects_the_registered_type_or_default(
        self, model: type[BaseModel], expected: type
    ) -> None:
        selected = RepositoryRegistration.repository_type_for(model, DefaultOrderRepository)

        assert selected is expected

    def test_subclass_can_register_its_own_repository(
        self, registered_repository: RepositoryRegistrationFactory
    ) -> None:
        registered_repository(UrgentOrder, DefaultOrderRepository)

        assert (
            RepositoryRegistration.repository_type_for(UrgentOrder, None) is DefaultOrderRepository
        )

    def test_a_different_repository_cannot_replace_the_registration(
        self, registered_repository: RepositoryRegistrationFactory
    ) -> None:
        with pytest.raises(InvalidValue) as error:
            registered_repository(Order, DefaultOrderRepository)

        assert (
            str(error.value) == "Repository already registered for model Order: BulkOrderRepository"
        )

    def test_the_same_repository_can_register_again(
        self, registered_repository: RepositoryRegistrationFactory
    ) -> None:
        assert registered_repository(Order, BulkOrderRepository) is BulkOrderRepository

    def test_subclass_uses_the_default_binding(
        self, repository_container: RepositoryContainerFactory, builder: CountingBuilder
    ) -> None:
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


class TestRepositoryRegistrationModule:
    def test_installs_standard_then_custom_aliases_in_declaration_order(
        self,
        registered_repository: RepositoryRegistrationFactory,
        repository_container: RepositoryContainerFactory,
    ) -> None:
        registered_repository(Order, RegisteredOrderRepository)

        container = repository_container(ORDER_MODELS)

        assert tuple(container.bindings()) == (
            store_binding(DefaultRepositoryBuilder, DEFAULT_STORE),
            make(RepositoryToken, model=Order),
            Readable[Order],
            Creatable[Order],
            BulkCreatable[Order],
            OrderLookup,
            OrderAudit,
        )

    @pytest.mark.parametrize(
        ("first", "second"),
        [(Order, UrgentOrder), (UrgentOrder, Order)],
        ids=("base-explicit", "subclass-explicit"),
    )
    @pytest.mark.usefixtures("registered_order")
    def test_registered_specs_follow_explicit_models_first(
        self,
        first: type[BaseModel],
        second: type[BaseModel],
        registered_repository: RepositoryRegistrationFactory,
        repository_container: RepositoryContainerFactory,
    ) -> None:
        registered_repository(UrgentOrder, DefaultOrderRepository)
        container = repository_container({DEFAULT_STORE: (second, first)}, explicit_models=(first,))

        assert tuple(
            key.model for key in container.bindings() if isinstance(key, RepositoryToken)
        ) == (first, second)
