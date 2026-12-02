from __future__ import annotations

from typing import Annotated

import msgspec
import pytest
from msgspec import UnsetType

from loom.core.model import (
    BaseModel,
    Cardinality,
    ColumnFieldSpec,
    ModelDeclaration,
    OnDelete,
    ProjectionField,
    RelationField,
)
from loom.testing import make


class AcmeModelProduct(BaseModel):
    __tablename__ = "products"
    id: int = ColumnFieldSpec.column(primary_key=True, autoincrement=True)
    name: str = ColumnFieldSpec.column(length=120)
    price: float = ColumnFieldSpec.column()
    active: bool = ColumnFieldSpec.column(default=True)

    reviews: list[dict[str, object]] = RelationField(
        foreign_key="product_id",
        cardinality=Cardinality.ONE_TO_MANY,
        on_delete=OnDelete.CASCADE,
        profiles=("with_details",),
        depends_on=("reviews:product_id",),
    )
    count_reviews: int = ProjectionField(
        loader=None,
        profiles=("with_details",),
        depends_on=("reviews:product_id",),
        default=0,
    )
    rating: Annotated[int, "stars"] = ProjectionField(loader=None, default=0)


class _Line(BaseModel):
    __tablename__ = "lines"
    order_id: int = ColumnFieldSpec.column(primary_key=True)
    line_no: int = ColumnFieldSpec.column(primary_key=True)


class TestModelMetadata:
    def test_annotated_projection_keeps_its_metadata(self) -> None:
        types = {field.name: field.type for field in msgspec.structs.fields(AcmeModelProduct)}
        assert types["rating"] == Annotated[int, "stars"] | UnsetType


class TestModelIntrospection:
    def test_column_fields(self) -> None:
        fields = make(ModelDeclaration, model=AcmeModelProduct).column_fields()
        assert set(fields.keys()) == {"id", "name", "price", "active"}
        assert fields["id"].field.primary_key is True
        assert fields["name"].column_type.kind == "String"
        assert fields["name"].column_type.args == (120,)
        assert fields["price"].column_type.kind == "Float"

    def test_id_attribute_and_table_name(self) -> None:
        assert make(ModelDeclaration, model=AcmeModelProduct).id_attribute() == "id"
        assert make(ModelDeclaration, model=AcmeModelProduct).table_name() == "products"

    def test_id_attributes_list_every_key_column_in_declaration_order(self) -> None:
        assert make(ModelDeclaration, model=AcmeModelProduct).id_attributes() == ("id",)
        assert make(ModelDeclaration, model=_Line).id_attributes() == ("order_id", "line_no")

    def test_relations_and_projections(self) -> None:
        assert "reviews" in make(ModelDeclaration, model=AcmeModelProduct).relations()
        assert (
            make(ModelDeclaration, model=AcmeModelProduct).relations()["reviews"].cardinality
            == Cardinality.ONE_TO_MANY
        )
        assert "count_reviews" in make(ModelDeclaration, model=AcmeModelProduct).projections()
        assert (
            make(ModelDeclaration, model=AcmeModelProduct).projections()["count_reviews"].default
            == 0
        )


class TestStructBehavior:
    def test_frozen_and_omit_defaults(self) -> None:
        p = AcmeModelProduct(id=1, name="x", price=1.0, active=False)
        data = msgspec.json.decode(msgspec.json.encode(p))
        # Non-default column fields are present
        assert set(data.keys()) == {"id", "name", "price", "active"}
        # Frozen
        with pytest.raises(AttributeError):
            p.name = "y"

    def test_camel_rename_and_loaded_fields(self) -> None:
        p = AcmeModelProduct(id=1, name="x", price=1.0, active=True, count_reviews=5)
        data = msgspec.json.decode(msgspec.json.encode(p))
        assert data["countReviews"] == 5
