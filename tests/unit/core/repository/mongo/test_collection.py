"""``MongoCollection``: the stored names of a model and the repository that refuses them."""

from __future__ import annotations

from typing import Any

import msgspec
import pytest

from loom.core.config import ConfigError
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.repository import CursorCodec
from loom.stores.mongo import MongoCollection
from loom.stores.mongo.repository import MongoRepository

from ._fake import FakeCollection, FakeMongoClient
from .doubles import Article, RegistryContainer
from .test_composite_key import AcmeMongoLine


class Line(msgspec.Struct):
    unit_price: int


class Claim(BaseModel):
    __tablename__ = "claims"
    claim_id: str = ColumnField(primary_key=True)
    car_license: str = ColumnField()
    version: int = ColumnField()


class Twice(BaseModel):
    __tablename__ = "twice"
    claim_id: str = ColumnField(primary_key=True)
    car_license: str = ColumnField()
    Car_license: str = ColumnField()


class Renamed(Claim):
    __tablename__ = "renamed"
    __table__ = MongoCollection(rename="camel")


class Elsewhere(Claim):
    __tablename__ = "elsewhere"
    __table__ = MongoCollection(field_names={"version": "__v"})


class Extended(Claim):
    __tablename__ = "extended"
    __table__ = MongoCollection(normalize_extended_json=True)


class TestMongoCollection:
    @pytest.mark.parametrize(
        ("collection", "expected"),
        [
            pytest.param(
                MongoCollection(),
                {"claim_id": ("_id",), "car_license": ("car_license",), "version": ("version",)},
                id="exact-names",
            ),
            pytest.param(
                MongoCollection(rename="pascal", field_names={"version": ("v", "__v")}),
                {"claim_id": ("_id",), "car_license": ("CarLicense",), "version": ("v", "__v")},
                id="field-names-win",
            ),
        ],
    )
    def test_answers_the_stored_names_of_each_field(
        self, collection: MongoCollection, expected: dict[str, tuple[str, ...]]
    ) -> None:
        assert collection.stored_names(Claim) == expected

    def test_field_names_resolve_a_collision_of_rename(self) -> None:
        collection = MongoCollection(rename="pascal", field_names={"Car_license": "legacy"})

        assert collection.stored_names(Twice)["car_license"] == ("CarLicense",)

    @pytest.mark.parametrize(
        ("options", "message"),
        [
            pytest.param({"rename": "snake"}, "rename='snake' is unsupported", id="rename"),
            pytest.param(
                {"field_names": {"plate": "p"}}, "no field of the model: plate", id="name"
            ),
            pytest.param({"field_names": {"claim_id": "c"}}, "is the primary key", id="key"),
            pytest.param(
                {"field_names": {"version": "car_license"}},
                "two fields read car_license",
                id="two-fields",
            ),
            pytest.param({"field_names": {"version": "_id"}}, "two fields read _id", id="id"),
        ],
    )
    def test_refuses_what_does_not_fit_the_model(
        self, options: dict[str, Any], message: str
    ) -> None:
        with pytest.raises(ConfigError, match=message):
            MongoCollection(**options).stored_names(Claim)

    def test_refuses_a_composite_primary_key(self) -> None:
        with pytest.raises(ConfigError, match="a composite primary key"):
            MongoCollection().stored_names(AcmeMongoLine)


class TestRepositoryGuard:
    @pytest.mark.parametrize("model", [Renamed, Elsewhere])
    def test_the_repository_refuses_a_model_stored_under_other_names(
        self, registry_container: RegistryContainer, model: type[BaseModel]
    ) -> None:
        with pytest.raises(ConfigError, match=f"{model.__name__}: the Mongo repository"):
            registry_container(FakeMongoClient(), models=(model,))

    def test_a_repository_built_by_hand_refuses_it_too(
        self, ephemeral_cursor_codec: CursorCodec
    ) -> None:
        with pytest.raises(ConfigError, match="Renamed: the Mongo repository"):
            MongoRepository(Renamed, FakeCollection(), cursor_codec=ephemeral_cursor_codec)

    def test_a_model_with_neither_is_registered(
        self, registry_container: RegistryContainer
    ) -> None:
        container = registry_container(FakeMongoClient(), models=(Extended, Article))

        assert container.resolve_repo(Extended) is not None
