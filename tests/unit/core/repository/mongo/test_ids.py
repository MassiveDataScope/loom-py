"""Mongo generation follows the model's declared primary-key fill."""

from __future__ import annotations

from uuid import UUID

import pytest
from bson import ObjectId

from loom.core.errors import InvalidUse, InvalidValue
from loom.core.model import BaseModel, ColumnField, ServerDefault
from loom.core.stores.repository import CursorCodec
from loom.stores.mongo.ids import ObjectIdPolicy
from loom.stores.mongo.repository import MongoRepository

from ._fake import FakeCollection


class _ObjectKey(BaseModel):
    __tablename__ = "ids_object_keys"

    id: str = ColumnField(primary_key=True, server_default=ServerDefault.OBJECT_ID)


class _UuidKey(BaseModel):
    __tablename__ = "ids_uuid_keys"

    id: UUID = ColumnField(primary_key=True, server_default=ServerDefault.UUID4)


class _IntKey(BaseModel):
    __tablename__ = "ids_int_keys"

    id: int = ColumnField(primary_key=True)


class TestMongoGeneratedIds:
    async def test_A4_object_id_policy_generates_the_declared_key(
        self, ephemeral_cursor_codec: CursorCodec
    ) -> None:
        collection = FakeCollection()
        repository = MongoRepository(
            _ObjectKey, collection, ObjectIdPolicy(), cursor_codec=ephemeral_cursor_codec
        )

        await repository.create({})

        assert isinstance(next(iter(collection.documents)), ObjectId)

    async def test_A4_an_undeclared_id_is_required(
        self, ephemeral_cursor_codec: CursorCodec
    ) -> None:
        collection = FakeCollection()
        repository = MongoRepository(_IntKey, collection, cursor_codec=ephemeral_cursor_codec)

        with pytest.raises(InvalidValue):
            await repository.create({})
        assert not collection.documents

    @pytest.mark.parametrize(
        ("model", "policy"),
        [(_ObjectKey, None), (_UuidKey, ObjectIdPolicy())],
        ids=["object-id-with-uuid-policy", "uuid-with-object-id-policy"],
    )
    def test_A4_a_mismatched_policy_is_refused(
        self,
        model: type[BaseModel],
        policy: ObjectIdPolicy | None,
        ephemeral_cursor_codec: CursorCodec,
    ) -> None:
        with pytest.raises(InvalidUse, match="the store cannot execute"):
            MongoRepository(model, FakeCollection(), policy, cursor_codec=ephemeral_cursor_codec)
