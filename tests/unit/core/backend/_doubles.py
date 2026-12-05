"""Models and factories shared by the backend compiler tests."""

from typing import Any

from loom.core.model import BaseModel, Cardinality, ColumnField, RelationField


class Child(BaseModel):
    __tablename__ = "children"
    id: int = ColumnField(primary_key=True)
    parent_id: int = ColumnField(foreign_key="parents.id")


class ChildEvent(Child):
    pass


class OtherChild(Child):
    __tablename__ = "other_children"


class Parent(BaseModel):
    __tablename__ = "parents"
    id: int = ColumnField(primary_key=True)
    events: list[ChildEvent] = RelationField(
        foreign_key="children.parent_id", cardinality=Cardinality.ONE_TO_MANY
    )


class ParentFactory:
    def many_to_many(
        self,
        *,
        foreign_key: str = "owner_id",
        annotation: Any = list[Child],
        secondary: str | None = "child_links",
    ) -> type[BaseModel]:
        return self(
            foreign_key, annotation, cardinality=Cardinality.MANY_TO_MANY, secondary=secondary
        )

    def __call__(
        self,
        foreign_key: str,
        annotation: Any = list[dict[str, object]],
        *,
        cardinality: Cardinality = Cardinality.ONE_TO_MANY,
        secondary: str | None = None,
        back_populates: str | None = None,
    ) -> type[BaseModel]:
        return type(
            "ParentRow",
            (BaseModel,),
            {
                "__tablename__": Parent.__tablename__,
                "__annotations__": {"id": int, "children": annotation},
                "id": ColumnField(primary_key=True),
                "children": RelationField(
                    foreign_key=foreign_key,
                    cardinality=cardinality,
                    secondary=secondary,
                    back_populates=back_populates,
                ),
            },
        )
