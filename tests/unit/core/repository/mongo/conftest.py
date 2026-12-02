from __future__ import annotations

from datetime import datetime

import pytest

from loom.core.model import BaseModel, ColumnFieldSpec, DateTime
from loom.stores.mongo.query_compiler import MongoQueryCompiler


class Article(BaseModel):
    """Model with a non-``_id`` primary key so the ``slug`` -> ``_id`` mapping is exercised."""

    __tablename__ = "articles"

    slug: str = ColumnFieldSpec.column(primary_key=True, length=32)
    title: str = ColumnFieldSpec.column(length=64)
    views: int = ColumnFieldSpec.column()
    published_at: datetime | None = ColumnFieldSpec.column(
        DateTime(tz=False), nullable=True, default=None
    )


@pytest.fixture
def compiler() -> MongoQueryCompiler:
    return MongoQueryCompiler(Article, "slug")
