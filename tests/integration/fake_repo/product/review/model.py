from __future__ import annotations

from loom.core.model import BaseModel, ColumnFieldSpec, OnDelete


class ProductReview(BaseModel):
    __tablename__ = "product_reviews"

    id: int = ColumnFieldSpec.column(primary_key=True, autoincrement=True)
    product_id: int = ColumnFieldSpec.column(foreign_key="products.id", on_delete=OnDelete.CASCADE)
    rating: int = ColumnFieldSpec.column()
    comment: str = ColumnFieldSpec.column(length=255)
