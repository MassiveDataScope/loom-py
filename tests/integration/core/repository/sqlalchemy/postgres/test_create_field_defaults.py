"""Creating on Postgres stores a field left at its default; a missing value names its column."""

from __future__ import annotations

import pytest

from loom.core.command import Command
from loom.core.errors import Conflict
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository

from ._doubles import AcmeAsset

pytestmark = pytest.mark.integration


class CreateAsset(Command, frozen=True):
    name: str
    fields_present: list[str] = []


class CreateNamelessAsset(Command, frozen=True):
    fields_present: list[str] = []


class TestCreateKeepsFieldDefaults:
    async def test_create_stores_a_field_left_at_its_default(
        self, asset_repository: SQLAlchemyRepository[AcmeAsset, int]
    ) -> None:
        created = await asset_repository.create(CreateAsset(name="a"))

        assert created.fields_present == []

    async def test_create_many_stores_a_field_left_at_its_default_in_every_row(
        self, asset_repository: SQLAlchemyRepository[AcmeAsset, int]
    ) -> None:
        created = await asset_repository.create_many([CreateAsset(name="a"), CreateAsset(name="b")])

        assert [row.fields_present for row in created] == [[], []]


class TestNotNullViolationNamesItsColumn:
    async def test_create_names_the_column_that_is_required(
        self, asset_repository: SQLAlchemyRepository[AcmeAsset, int]
    ) -> None:
        with pytest.raises(Conflict, match=r"^A required field is missing \(name\)\.$"):
            await asset_repository.create(CreateNamelessAsset())
