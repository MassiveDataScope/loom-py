"""Creating on Postgres stores a field left at its default; a missing value names its column."""

from __future__ import annotations

import pytest

from loom.core.command import Command
from loom.core.errors import InvalidValue
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.testing import make
from tests.unit.core.repository.contract.test_write import (
    TestDestinationFills as TestDestinationFills,
)
from tests.unit.core.repository.contract.test_write import (
    TestUuidIdentity as TestUuidIdentity,
)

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
        created = await asset_repository.create(make(CreateAsset, name="a"))

        assert created.fields_present == []

    async def test_create_many_stores_a_field_left_at_its_default_in_every_row(
        self, asset_repository: SQLAlchemyRepository[AcmeAsset, int]
    ) -> None:
        created = await asset_repository.create_many(
            [make(CreateAsset, name="a"), make(CreateAsset, name="b")]
        )

        assert [row.fields_present for row in created] == [[], []]


class TestMissingRequiredColumn:
    async def test_create_names_the_column_that_is_required(
        self, asset_repository: SQLAlchemyRepository[AcmeAsset, int]
    ) -> None:
        with pytest.raises(InvalidValue, match=r"required columns missing: name$"):
            await asset_repository.create(make(CreateNamelessAsset))
