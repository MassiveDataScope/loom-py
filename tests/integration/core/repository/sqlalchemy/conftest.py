from __future__ import annotations

from datetime import date
from typing import cast

import pytest

from loom.core.cache import (
    CachedRepository,
    GenerationalDependencyResolver,
)
from loom.core.stores.repository import CursorCodec, Repository
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import compile_all, get_compiled
from loom.testing import RepositoryIntegrationHarness, ScenarioDict
from tests.integration.fake_repo.product.category.schemas import CreateCategory
from tests.integration.fake_repo.product.relations import CreateProductCategoryLink
from tests.integration.fake_repo.product.review.schemas import CreateProductReview
from tests.integration.fake_repo.product.schemas import CreateProduct

from ._doubles import CreateDatedEvent, DatedEvent, UpdateDatedEvent, _Gateways


@pytest.fixture
def scenario_one_product() -> ScenarioDict:
    return {
        "product": [
            CreateProduct(name="seed", price=100.0),
        ],
    }


@pytest.fixture
def scenario_two_products() -> ScenarioDict:
    return {
        "product": [
            CreateProduct(name="one", price=10.0),
            CreateProduct(name="two", price=20.0),
        ],
    }


@pytest.fixture
def scenario_catalog_with_price_20() -> ScenarioDict:
    return {
        "product": [
            CreateProduct(name="a", price=10.0),
            CreateProduct(name="b", price=20.0),
            CreateProduct(name="c", price=20.0),
        ],
    }


@pytest.fixture
def scenario_one_product_with_details() -> ScenarioDict:
    return {
        "product": [
            CreateProduct(name="laptop", price=1500.0),
        ],
        "category": [
            CreateCategory(name="electronics"),
        ],
        "category_link": [
            CreateProductCategoryLink(product_id=1, category_id=1),
        ],
        "review": [
            CreateProductReview(product_id=1, rating=5, comment="great"),
            CreateProductReview(product_id=1, rating=4, comment="solid"),
        ],
    }


@pytest.fixture
async def cached_dated_repo(
    integration_context: RepositoryIntegrationHarness,
    cache_gateways: _Gateways,
    ephemeral_cursor_codec: CursorCodec,
) -> CachedRepository[DatedEvent, CreateDatedEvent, UpdateDatedEvent, date]:
    compile_all(DatedEvent)
    compiled = get_compiled(DatedEvent)
    assert compiled is not None
    async with integration_context.session_manager.engine.begin() as connection:
        await connection.run_sync(compiled.metadata.create_all)
    repository: SQLAlchemyRepository[DatedEvent, date] = SQLAlchemyRepository(
        session_manager=integration_context.session_manager,
        model=DatedEvent,
        cursor_codec=ephemeral_cursor_codec,
    )
    return CachedRepository(
        repository=cast(
            Repository[DatedEvent, CreateDatedEvent, UpdateDatedEvent, date], repository
        ),
        config=cache_gateways.config,
        cache=cache_gateways.data,
        dependency_resolver=GenerationalDependencyResolver(cache_gateways.counters),
    )
