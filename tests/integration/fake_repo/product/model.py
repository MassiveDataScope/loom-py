from __future__ import annotations

from typing import Any

from loom.core.model import (
    BaseModel,
    Cardinality,
    ColumnFieldSpec,
    OnDelete,
    ProjectionField,
    RelationField,
)
from loom.core.projection.loaders import CountLoader, ExistsLoader, JoinFieldsLoader
from tests.integration.fake_repo.product.review.model import ProductReview


class Product(BaseModel):
    __tablename__ = "products"

    id: int = ColumnFieldSpec.column(primary_key=True, autoincrement=True)
    name: str = ColumnFieldSpec.column(length=120)
    price: float = ColumnFieldSpec.column()

    categories: list[dict[str, Any]] = RelationField(
        foreign_key="product_id",
        cardinality=Cardinality.MANY_TO_MANY,
        secondary="product_category_links",
        on_delete=OnDelete.CASCADE,
        profiles=("with_details",),
        depends_on=("product_category_links:product_id",),
    )
    reviews: list[ProductReview] = RelationField(
        foreign_key="product_id",
        cardinality=Cardinality.ONE_TO_MANY,
        on_delete=OnDelete.CASCADE,
        profiles=("with_details",),
        depends_on=("product_reviews:product_id",),
    )

    has_reviews: bool = ProjectionField(
        loader=ExistsLoader(model=ProductReview),
        profiles=("with_details",),
        depends_on=("product_reviews:product_id",),
        default=False,
    )
    count_reviews: int = ProjectionField(
        loader=CountLoader(model=ProductReview),
        profiles=("with_details",),
        depends_on=("product_reviews:product_id",),
        default=0,
    )
    review_snippets: list[dict[str, Any]] = ProjectionField(
        loader=JoinFieldsLoader(
            model=ProductReview,
            value_columns=("id", "rating", "comment"),
        ),
        profiles=("with_details",),
        depends_on=("product_reviews:product_id",),
        default=[],
    )
