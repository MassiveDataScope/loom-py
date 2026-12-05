"""Capability detection and default DI keys of the repository registration module."""

from __future__ import annotations

from contextlib import AbstractContextManager, nullcontext

import pytest

from loom.core.config import ConfigError
from loom.core.di.container import LoomContainer
from loom.core.di.scope import Scope
from loom.core.errors import InvalidType, InvalidValue
from loom.core.model import BaseModel, LoomStruct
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
    RepositoryRegistrationModule,
    Updatable,
)
from loom.core.stores.repository.registration import (
    RepositoryBindingSpec,
    RepositoryCapabilities,
    RepositoryDecorator,
)
from loom.core.stores.repository.registry import (
    RepositoryBuilder,
    RepositoryRegistration,
    RepositoryToken,
)
from loom.stores.dynamodb.repository import DynamoDBRepository
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.testing import make
from loom.testing.overrides import Override
from tests.unit.core._doubles import RecordEvent, RepositoryRegistrationFactory
from tests.unit.core.repository._doubles import (
    ORDER_MODELS,
    BulkOrderRepository,
    CountingBuilder,
    CountingDecorator,
    Customer,
    DefaultOrderRepository,
    Invoice,
    Order,
    OrderAudit,
    OrderLookup,
    OrderView,
    Product,
    Refund,
    RegisteredOrderRepository,
    RepositoryContainerFactory,
    Return,
    Shipment,
    UrgentOrder,
    WrappedRepository,
)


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


class TestRepositoryBindingSpec:
    def test_can_bind_the_same_spec_twice(self) -> None:
        container = LoomContainer()
        metadata = make(RepositoryRegistration, model=Order, repository_type=BulkOrderRepository)
        spec = RepositoryBindingSpec.serving(metadata)
        spec.bind(container, BulkOrderRepository)
        repository = container.resolve(Creatable[Order])

        spec.bind(container, BulkOrderRepository)

        assert container.resolve(Creatable[Order]) is repository

    def test_capability_key_only_binding_is_refused(
        self, repository_container: RepositoryContainerFactory
    ) -> None:
        container = LoomContainer()
        container.register_instance(Creatable[Order], object())

        with pytest.raises(ConfigError) as error:
            repository_container(
                ORDER_MODELS,
                repository_type=BulkOrderRepository,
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


class TestDefaultKeys:
    def test_default_repository_omits_custom_protocols(
        self, default_order_bindings: LoomContainer
    ) -> None:
        assert not default_order_bindings.is_registered(OrderLookup)

    def test_derived_from_the_store_repository_type(
        self, bulk_order_bindings: LoomContainer
    ) -> None:
        assert bulk_order_bindings.is_registered(Creatable[Order])
        assert bulk_order_bindings.is_registered(BulkCreatable[Order])
        assert not bulk_order_bindings.is_registered(Listable[Order])
        assert not bulk_order_bindings.is_registered(Readable[Order])

    def test_a_store_type_without_capabilities_binds_none(
        self, repository_container: RepositoryContainerFactory
    ) -> None:
        container = repository_container(ORDER_MODELS)

        assert container.is_registered(make(RepositoryToken, model=Order))
        assert not container.is_registered(Readable[Order])
        assert not container.is_registered(Creatable[Order])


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

    def test_every_lookup_returns_the_instance_the_provider_built_once(
        self, bulk_order_bindings: LoomContainer, builder: CountingBuilder
    ) -> None:
        catalog = RepositoryCatalog(bulk_order_bindings, ORDER_MODELS)
        primary = catalog[Order]
        direct = bulk_order_bindings.resolve(make(RepositoryToken, model=Order))

        assert (
            id(direct),
            bulk_order_bindings.resolve(Creatable[Order]),
            bulk_order_bindings.resolve(BulkCreatable[Order]),
            bulk_order_bindings.resolve_repo(Order),
            catalog.for_table("registration_orders"),
            builder.instances,
        ) == (id(primary), primary, primary, primary, primary, [primary])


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

    @pytest.mark.parametrize(
        ("model", "repository_type", "declared", "outcome"),
        [
            pytest.param(
                OrderView,
                BulkOrderRepository,
                WrappedRepository,
                nullcontext((WrappedRepository, {})),
                id="declared-wins",
            ),
            pytest.param(
                Order,
                RegisteredOrderRepository,
                None,
                nullcontext((RegisteredOrderRepository, {Order: 1})),
                id="family-class-uses-the-store-builder",
            ),
            pytest.param(
                OrderView,
                DefaultOrderRepository,
                None,
                nullcontext((DefaultOrderRepository, {})),
                id="other-class-is-built-with-no-arguments",
            ),
            pytest.param(
                RecordEvent,
                RegisteredOrderRepository,
                None,
                pytest.raises(
                    InvalidType,
                    match="^BulkOrderRepository cannot serve non-persistible type RecordEvent$",
                ),
                id="store-builder-refuses-a-model-without-own-table",
            ),
        ],
    )
    def test_chooses_the_declared_then_the_store_then_the_no_argument_builder(
        self,
        builder: CountingBuilder,
        model: type[LoomStruct],
        repository_type: type,
        declared: RepositoryBuilder | None,
        outcome: AbstractContextManager[object],
    ) -> None:
        registration = make(
            RepositoryRegistration, model=model, repository_type=repository_type, builder=declared
        )
        spec = RepositoryBindingSpec.serving(registration)
        with outcome as expected:
            selected = registration.builder_for(builder, BulkOrderRepository)
            repository = spec.provider(LoomContainer(), selected)()

            assert (type(repository), dict(builder.builds)) == expected


class TestRepositoryRegistrationModule:
    def test_unregistered_explicit_model_is_skipped(
        self, default_order_bindings: LoomContainer
    ) -> None:
        assert not default_order_bindings.is_registered(make(RepositoryToken, model=UrgentOrder))

    @pytest.mark.usefixtures("registered_order")
    def test_subclass_uses_the_default_binding(
        self, repository_container: RepositoryContainerFactory, builder: CountingBuilder
    ) -> None:
        container = repository_container(
            {DEFAULT_STORE: (UrgentOrder,)}, repository_type=DefaultOrderRepository
        )

        container.resolve_repo(UrgentOrder)

        assert (builder.builds, set(container.bindings())) == (
            {UrgentOrder: 1},
            {
                store_binding(RepositoryBuilder, DEFAULT_STORE),
                make(RepositoryToken, model=UrgentOrder),
                Readable[UrgentOrder],
            },
        )

    def test_a_store_builder_may_depend_on_a_key_registered_after_the_module(
        self, repository_container: RepositoryContainerFactory
    ) -> None:
        def factory(delegate: CountingBuilder) -> RepositoryBuilder:
            return delegate

        container = LoomContainer()
        container.register(
            store_binding(RepositoryBuilder, DEFAULT_STORE),
            factory,
            scope=Scope.APPLICATION,
        )
        repository_container(ORDER_MODELS, container=container)
        recorder = CountingBuilder()
        container.register_instance(CountingBuilder, recorder)

        container.seal()

        assert recorder.builds == {Order: 1}

    def test_refused_install_leaves_the_store_available_for_retry(
        self,
        registered_repository: RepositoryRegistrationFactory,
        builder: CountingBuilder,
    ) -> None:
        container = LoomContainer()
        registered_repository(Order, DefaultOrderRepository)
        registered_repository(OrderView, DefaultOrderRepository)
        refused = RepositoryRegistrationModule.for_store(
            models=ORDER_MODELS[DEFAULT_STORE],
            explicit_models=(Order, OrderView),
            builder=builder,
            repository_type=DefaultOrderRepository,
            store=DEFAULT_STORE,
            dependencies=lambda container: container.register_instance(CountingBuilder, builder),
        )

        with pytest.raises(InvalidType):
            refused(container)
        refused_bindings = tuple(container.bindings())

        retry_builder = CountingBuilder()
        RepositoryRegistrationModule.for_store(
            models=ORDER_MODELS[DEFAULT_STORE],
            builder=retry_builder,
            repository_type=DefaultOrderRepository,
            store=DEFAULT_STORE,
        )(container)
        container.resolve_repo(Order)

        assert (dict(builder.builds), dict(retry_builder.builds), refused_bindings) == (
            {},
            {Order: 1},
            (),
        )

    def test_installs_standard_then_custom_aliases_in_declaration_order(
        self,
        registered_repository: RepositoryRegistrationFactory,
        repository_container: RepositoryContainerFactory,
    ) -> None:
        registered_repository(Order, RegisteredOrderRepository)

        container = repository_container(ORDER_MODELS)

        assert tuple(container.bindings()) == (
            store_binding(RepositoryBuilder, DEFAULT_STORE),
            make(RepositoryToken, model=Order),
            Readable[Order],
            Creatable[Order],
            BulkCreatable[Order],
            OrderLookup,
            OrderAudit,
        )

    def test_installs_explicit_then_remaining_registered_then_default_models(
        self, mixed_order_bindings: LoomContainer
    ) -> None:
        assert tuple(
            key for key in mixed_order_bindings.bindings() if isinstance(key, RepositoryToken)
        ) == (
            make(RepositoryToken, model=Order),
            make(RepositoryToken, model=Invoice),
            make(RepositoryToken, model=Refund),
            make(RepositoryToken, model=Customer),
            make(RepositoryToken, model=Shipment),
            make(RepositoryToken, model=Product),
            make(RepositoryToken, model=Return),
            make(RepositoryToken, model=UrgentOrder),
        )
