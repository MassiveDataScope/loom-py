from __future__ import annotations

from pathlib import Path

import pytest

from loom.core.errors import Conflict, InvalidUse
from loom.core.model import BaseModel, ColumnField
from loom.testing import TestApp
from tests.integration.fake_repo.product.category.model import Category
from tests.integration.fake_repo.product.model import Product
from tests.integration.fake_repo.product.relations import ProductCategoryLink
from tests.integration.fake_repo.product.review.model import ProductReview


class _Device(BaseModel):
    __tablename__ = "test_app_devices"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    model: str = ColumnField(length=40)


CATALOG = TestApp(Category).with_seed(Category, id=1, name="tools")
SHOP = (
    TestApp(ProductCategoryLink)
    .with_seed(Category, id=1, name="tools")
    .with_seed(Product, id=7, name="hammer")
    .with_seed(ProductReview, id=3, product_id=7, rating=5)
)


class TestRunning:
    async def test_starts_with_the_seed_rows(self, tmp_path: Path) -> None:
        async with CATALOG.running(tmp_path) as app:
            categories = app.repositories[Category]

            assert await categories.count() == 1
            assert (await categories.get_by_id(1)).name == "tools"

    async def test_each_run_starts_from_the_seed(self, tmp_path: Path) -> None:
        async with CATALOG.running(tmp_path) as app:
            await app.repositories[Category].create({"name": "toys"})
            assert await app.repositories[Category].count() == 2

        async with CATALOG.running(tmp_path) as app:
            assert await app.repositories[Category].count() == 1

    async def test_related_seed_rows_reference_each_other_by_id(self, tmp_path: Path) -> None:
        async with SHOP.running(tmp_path) as app:
            review = await app.repositories[ProductReview].get_by_id(3)

            assert review.product_id == 7
            assert (await app.repositories[Product].get_by_id(7)).name == "hammer"

    async def test_a_seed_that_fails_names_the_composed_classes(self, tmp_path: Path) -> None:
        clashing = CATALOG.with_seed(Category, id=1, name="again")

        with pytest.raises(Conflict) as raised:
            async with clashing.running(tmp_path):
                pass

        assert "TestApp composing Category did not start" in raised.value.__notes__

    async def test_an_error_of_the_test_body_passes_unchanged(self, tmp_path: Path) -> None:
        running = CATALOG.running(tmp_path)

        with pytest.raises(LookupError) as raised:
            async with running:
                raise LookupError("from the test")

        assert not getattr(raised.value, "__notes__", ())


class TestCopies:
    def test_with_seed_composes_the_model_and_leaves_the_original(self) -> None:
        empty = TestApp()

        seeded = empty.with_seed(Category, name="tools")

        assert (empty.classes, seeded.classes) == ((), (Category,))

    async def test_a_seed_may_set_a_field_named_model(self, tmp_path: Path) -> None:
        labelled = TestApp().with_seed(_Device, id=1, model="X-1")

        async with labelled.running(tmp_path) as app:
            assert (await app.repositories[_Device].get_by_id(1)).model == "X-1"

    async def test_a_copy_does_not_share_nested_store_config(self, tmp_path: Path) -> None:
        convention = {"pk": "pk_%(table_name)s"}
        parent = CATALOG.with_store_config(schema={"naming_convention": convention})
        convention["pk"] = "changed_%(table_name)s"
        parent.with_store_config(schema={"naming_convention": {"pk": "child_%(table_name)s"}})

        async with parent.running(tmp_path) as app:
            metadata = app.repositories[Category].session_manager.metadata

            assert metadata.naming_convention["pk"] == "pk_%(table_name)s"

    def test_with_components_adds_each_class_once(self) -> None:
        assert CATALOG.with_components(Category, Product).classes == (Category, Product)

    @pytest.mark.parametrize("owned", ["backend", "url"])
    def test_with_store_config_refuses_the_keys_the_app_owns(self, owned: str) -> None:
        with pytest.raises(InvalidUse, match=owned):
            CATALOG.with_store_config(**{owned: "x"})

    async def test_with_store_config_reaches_the_store(self, tmp_path: Path) -> None:
        convention = {"pk": "pk_%(table_name)s"}
        named = CATALOG.with_store_config(schema={"naming_convention": convention})

        async with named.running(tmp_path) as app:
            metadata = app.repositories[Category].session_manager.metadata

            assert metadata.naming_convention["pk"] == "pk_%(table_name)s"

    def test_pytest_does_not_collect_it(self) -> None:
        assert TestApp.__test__ is False
