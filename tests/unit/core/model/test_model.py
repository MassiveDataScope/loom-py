from __future__ import annotations

from typing import Annotated

import msgspec
import pytest
from msgspec import UnsetType

from loom.core.errors import InvalidType
from loom.core.model import (
    BaseModel,
    Cardinality,
    ColumnField,
    LoomStruct,
    ModelDeclaration,
    OnDelete,
    ProjectionField,
    RelationField,
    TimestampedModel,
)
from loom.testing import make
from tests.unit.core._doubles import (
    RECORD_EVENT_TABLE_ERROR,
    ExternalReview,
    RecordEvent,
    RecordWithoutTable,
    StoredRecord,
)


class AcmeModelProduct(BaseModel):
    __tablename__ = "products"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=120)
    price: float = ColumnField()
    active: bool = ColumnField(default=True)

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
    order_id: int = ColumnField(primary_key=True)
    line_no: int = ColumnField(primary_key=True)


class TestModelMetadata:
    def test_annotated_projection_keeps_its_metadata(self) -> None:
        types = {field.name: field.type for field in msgspec.structs.fields(AcmeModelProduct)}
        assert types["rating"] == Annotated[int, "stars"] | UnsetType


class TestModelIntrospection:
    @pytest.mark.parametrize(
        ("model", "loom_model", "persistible_model"),
        [
            pytest.param(StoredRecord, StoredRecord, StoredRecord, id="own-table"),
            pytest.param(RecordEvent, RecordEvent, None, id="inherited-table"),
            pytest.param(RecordWithoutTable, RecordWithoutTable, None, id="none-table"),
            pytest.param(ExternalReview, None, None, id="non-loom-with-table"),
            pytest.param(LoomStruct, None, None, id="loom-struct"),
            pytest.param(TimestampedModel, TimestampedModel, None, id="timestamped-model"),
        ],
    )
    def test_loom_and_persistible_models(
        self, model: type, loom_model: type | None, persistible_model: type | None
    ) -> None:
        declaration = make(ModelDeclaration, model=model)

        assert (declaration.loom_model, declaration.persistible_model) == (
            loom_model,
            persistible_model,
        )

    def test_table_name_refuses_an_inherited_table(self) -> None:
        declaration = make(ModelDeclaration, model=RecordEvent)

        with pytest.raises(InvalidType, match=RECORD_EVENT_TABLE_ERROR):
            _ = declaration.table_name

    def test_column_fields(self) -> None:
        fields = make(ModelDeclaration, model=AcmeModelProduct).column_fields
        assert set(fields.keys()) == {"id", "name", "price", "active"}
        assert fields["id"].field.primary_key is True
        assert fields["name"].column_type.kind == "String"
        assert fields["name"].column_type.args == (120,)
        assert fields["price"].column_type.kind == "Float"

    def test_id_attribute_and_table_name(self) -> None:
        assert make(ModelDeclaration, model=AcmeModelProduct).id_attribute == "id"
        assert make(ModelDeclaration, model=AcmeModelProduct).table_name == "products"

    def test_id_attributes_list_every_key_column_in_declaration_order(self) -> None:
        assert make(ModelDeclaration, model=AcmeModelProduct).id_attributes == ("id",)
        assert make(ModelDeclaration, model=_Line).id_attributes == ("order_id", "line_no")

    def test_relations_and_projections(self) -> None:
        assert "reviews" in make(ModelDeclaration, model=AcmeModelProduct).relations
        assert (
            make(ModelDeclaration, model=AcmeModelProduct).relations["reviews"].cardinality
            == Cardinality.ONE_TO_MANY
        )
        assert "count_reviews" in make(ModelDeclaration, model=AcmeModelProduct).projections
        assert (
            make(ModelDeclaration, model=AcmeModelProduct).projections["count_reviews"].default == 0
        )


class TestRecordEvent:
    def test_round_trips_as_plain_data(self) -> None:
        event = make(RecordEvent, event_id=19, occurred_at="2026-12-05")

        round_trip = msgspec.json.decode(msgspec.json.encode(event), type=RecordEvent)

        decoded = (round_trip, round_trip.label, round_trip.event_id, round_trip.occurred_at)
        assert decoded == (event, "pending", 19, "2026-12-05")

    def test_make_generates_the_inherited_id(self) -> None:
        event = make(RecordEvent)

        assert type(event.id) is int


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
