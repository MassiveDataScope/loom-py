from __future__ import annotations

import pytest

from loom.core.config import ConfigError
from loom.core.errors import InvalidType
from loom.core.stores.catalog import DEFAULT_STORE, store_binding
from loom.core.stores.repository import Creatable, Readable, RepositoryBuilder
from loom.stores.dynamodb.registry import DynamoDBRepositoryBuilder
from loom.stores.dynamodb.repository import DynamoDBRepository
from loom.testing import make
from tests.unit.core._doubles import RepositoryRegistrationFactory

from .doubles import (
    AUDIT,
    AcmeProductView,
    AcmeProductViewRepository,
    Product,
    ProductCreate,
    RegistryContainer,
    RequestRow,
)


class TestDynamoDBRegistry:
    def test_module_registers_the_store_builder(
        self, registry_container: RegistryContainer
    ) -> None:
        container = registry_container()

        builder = container.resolve(RepositoryBuilder)
        assert isinstance(builder, DynamoDBRepositoryBuilder)

    def test_module_registers_the_builder_under_its_store(
        self, registry_container: RegistryContainer
    ) -> None:
        container = registry_container(store=AUDIT)

        builder = container.resolve(store_binding(RepositoryBuilder, AUDIT))
        assert isinstance(builder, DynamoDBRepositoryBuilder)

    def test_store_builder_builds_the_registered_subclass(
        self,
        registered_repository: RepositoryRegistrationFactory,
        registry_container: RegistryContainer,
    ) -> None:
        class RegisteredRepository(DynamoDBRepository[Product, int]):
            pass

        registered_repository(Product, RegisteredRepository)
        container = registry_container()

        assert type(container.resolve_repo(Product)) is RegisteredRepository

    def test_registered_family_repository_over_a_non_persistible_model_is_refused(
        self,
        registered_repository: RepositoryRegistrationFactory,
        registry_container: RegistryContainer,
    ) -> None:
        registered_repository(AcmeProductView, AcmeProductViewRepository)

        with pytest.raises(
            InvalidType,
            match="^DynamoDBRepository cannot serve non-persistible type AcmeProductView$",
        ):
            registry_container((AcmeProductView,))

    def test_a_registered_logical_model_needs_the_shape_of_the_table(
        self, registered_repository: RepositoryRegistrationFactory
    ) -> None:
        registered_repository(AcmeProductView, AcmeProductViewRepository)
        builder = make(DynamoDBRepositoryBuilder)

        with pytest.raises(ConfigError, match="AcmeProductView: no __table__"):
            builder.registration_module(
                (RequestRow,),
                store=DEFAULT_STORE,
                repository_type=DynamoDBRepository,
                logical_models=(AcmeProductView,),
            )

    def test_module_registers_capability_bindings(
        self, registry_container: RegistryContainer
    ) -> None:
        container = registry_container()

        repo = container.resolve(Readable[Product])
        assert isinstance(repo, DynamoDBRepository)
        assert container.resolve_repo(Product) is not None

    @pytest.mark.asyncio
    async def test_default_repository_persists_through_dynamodb(
        self,
        registry_container: RegistryContainer,
    ) -> None:
        container = registry_container()

        expected = make(Product, id=1, name="Widget", price=2.5)
        repo = container.resolve(Creatable[Product])
        created = await repo.create(make(ProductCreate, id=1, name="Widget", price=2.5))
        assert created == expected

        reader = container.resolve(Readable[Product])
        assert await reader.get_by_id(1) == expected
