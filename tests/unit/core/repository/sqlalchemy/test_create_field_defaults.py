"""Creating through the SQLAlchemy repository stores a field left at its default."""

from __future__ import annotations

import msgspec

from loom.core.command import Command
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository

from ._doubles import _Asset


class _CreateAsset(Command, frozen=True):
    name: str
    fields_present: list[str] = []
    rank: int = 0


class _UpdateAsset(Command, frozen=True):
    name: str | msgspec.UnsetType = msgspec.UNSET
    rank: int | msgspec.UnsetType = msgspec.UNSET
    fields_present: list[str] | msgspec.UnsetType = msgspec.UNSET


class TestCreateKeepsFieldDefaults:
    async def test_create_stores_a_field_left_at_its_default(
        self, asset_repository: SQLAlchemyRepository[_Asset, int]
    ) -> None:
        created = await asset_repository.create(_CreateAsset(name="a"))

        assert (created.fields_present, created.rank) == ([], 0)

    async def test_create_object_holds_a_field_left_at_its_default(
        self, asset_repository: SQLAlchemyRepository[_Asset, int]
    ) -> None:
        obj = asset_repository.create_object(_CreateAsset(name="a"))

        assert (obj.fields_present, obj.rank) == ([], 0)

    async def test_create_many_stores_a_field_left_at_its_default_in_every_row(
        self, asset_repository: SQLAlchemyRepository[_Asset, int]
    ) -> None:
        created = await asset_repository.create_many(
            [_CreateAsset(name="a"), _CreateAsset(name="b")]
        )

        assert [(row.fields_present, row.rank) for row in created] == [([], 0), ([], 0)]

    async def test_create_many_keeps_a_value_set_in_one_row_only(
        self, asset_repository: SQLAlchemyRepository[_Asset, int]
    ) -> None:
        created = await asset_repository.create_many(
            [_CreateAsset(name="a", rank=3), _CreateAsset(name="b")]
        )

        assert [row.rank for row in created] == [3, 0]


class TestUpdateKeepsUnsentFields:
    async def test_update_does_not_overwrite_a_field_the_caller_did_not_send(
        self, asset_repository: SQLAlchemyRepository[_Asset, int]
    ) -> None:
        created = await asset_repository.create(
            _CreateAsset(name="a", fields_present=["x"], rank=5)
        )

        updated = await asset_repository.update(created.id, _UpdateAsset(name="b"))

        assert updated is not None
        assert (updated.name, updated.fields_present, updated.rank) == ("b", ["x"], 5)
