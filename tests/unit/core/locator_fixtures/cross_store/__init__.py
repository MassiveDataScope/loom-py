from __future__ import annotations

from loom.core.model import BaseModel, Cardinality, ColumnField, RelationField
from loom.core.stores.catalog import StoreKey

AUDIT_STORE = StoreKey("audit")
SQLITE_STORE = {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///"}
DEFAULT_STORE_RELATION_ERROR = (
    r"Local\.children targets Remote in store 'audit', but the owner is in store 'default'"
)


class Remote(BaseModel):
    __store__ = AUDIT_STORE
    __tablename__ = "remote_children"
    id: int = ColumnField(primary_key=True)
    parent_id: int = ColumnField(foreign_key="parents.id")


class Local(BaseModel):
    __tablename__ = "parents"
    id: int = ColumnField(primary_key=True)
    children: list[Remote] = RelationField(
        foreign_key="parent_id", cardinality=Cardinality.ONE_TO_MANY
    )
