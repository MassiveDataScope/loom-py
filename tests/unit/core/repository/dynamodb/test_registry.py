from __future__ import annotations

import pytest

from loom.core.errors import InvalidType
from loom.core.stores.repository import Creatable, Readable, RepositoryBuilder
from loom.stores.dynamodb.registry import DynamoDBRepositoryBuilder
from loom.stores.dynamodb.repository import DynamoDBRepository
from loom.testing import make
from tests.unit.core._doubles import RepositoryRegistrationFactory

from .doubles import (
    AcmeProductView,
    AcmeProductViewRepository,
    Product,
    ProductCreate,
    RegistryContainer,
)


class TestDynamoDBRegistry:
    def test_module_registers_the_store_builder(
        self, registry_container: RegistryContainer
    ) -> None:
        container = registry_container()

        builder = container.resolve(RepositoryBuilder)
        assert isinstance(builder, DynamoDBRepositoryBuilder)

    def test_registered_family_repository_over_a_non_persistible_model_is_refused(
        self,
        registry_container: RegistryContainer,
        registered_repository: RepositoryRegistrationFactory,
    ) -> None:
        registered_repository(AcmeProductView, AcmeProductViewRepository)
        container = registry_container((AcmeProductView,))

        with pytest.raises(
            InvalidType,
            match="^DynamoDBRepositoryBuilder cannot build a repository "
            "for non-persistible type AcmeProductView$",
        ):
            container.resolve_repo(AcmeProductView)

    def test_module_registers_capability_bindings(
        self, registry_container: RegistryContainer
    ) -> None:
        container = registry_container()

        repo = container.resolve(Readable[Product])
        assert isinstance(repo, DynamoDBRepository)
        assert container.resolve_repo(Product) is not None

    @pytest.mark.asyncio
    async def test_registered_repository_persists_through_dynamodb(
        self,
        registry_container: RegistryContainer,
    ) -> None:
        container = registry_container()

        repo = container.resolve(Creatable[Product])
        created = await repo.create(make(ProductCreate, id=1, name="Widget", price=2.5))
        assert created == make(Product, id=1, name="Widget", price=2.5)

        reader = container.resolve(Readable[Product])
        assert await reader.get_by_id(1) == make(Product, id=1, name="Widget", price=2.5)
