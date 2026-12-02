from __future__ import annotations

from loom.core.model import BaseModel, ColumnFieldSpec


class Category(BaseModel):
    __tablename__ = "categories"

    id: int = ColumnFieldSpec.column(primary_key=True, autoincrement=True)
    name: str = ColumnFieldSpec.column(length=100)
