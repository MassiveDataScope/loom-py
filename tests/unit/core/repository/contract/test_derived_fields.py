"""Contract: a field derived beside the id, on every backend."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from typing import Any

import pytest

from loom.core.command import Command
from loom.core.errors import BoundaryValidationError
from loom.core.model import ColumnField, KeyHash
from loom.core.stores.repository import Creatable, Readable, Updatable
from loom.testing import make

from .conftest import AcmeContractListing, BackendCase, CreateListing, require

OpenRepository = Callable[..., AbstractAsyncContextManager[Any]]

_NORTH = make(CreateListing, portal="north", external_id="7", id=None)
_DIGEST = "16115b82fc2a2f6ee6f6430b366a56dd49fc435605a7070f919b4e646e8b703a"


class AcmeContractCodedListing(AcmeContractListing):
    __tablename__ = "contract_coded_listings"

    listing_key: str = ColumnField(derived=KeyHash.sha256(), length=64)


class UpdateListingKey(Command, frozen=True):
    listing_key: str


class UpdateListingTitle(Command, frozen=True):
    title: str


class TestContractDerivedField:
    async def test_create_stores_the_field_derived_beside_the_id(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        require(case, Creatable, Readable)

        async with open_repository(AcmeContractCodedListing) as listings:
            created = await listings.create(_NORTH)
            stored = await listings.get_by_id(created.id)

        assert stored is not None
        assert (stored.id, stored.listing_key) == (
            "7df2ac38-4698-5d74-832d-8bc4805bd1eb",
            _DIGEST,
        )

    async def test_update_refuses_the_derived_field_and_keeps_the_row(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        require(case, Creatable, Updatable, Readable)

        async with open_repository(AcmeContractCodedListing) as listings:
            created = await listings.create(_NORTH)

            with pytest.raises(BoundaryValidationError) as raised:
                await listings.update(created.id, make(UpdateListingKey, listing_key="chosen"))

            assert (raised.value.message, raised.value.violations) == (
                "AcmeContractCodedListing.id is derived from its business key, so (listing_key) "
                "cannot be updated; create a new row instead",
                (("listing_key", "is derived from the business key"),),
            )
            assert await listings.get_by_id(created.id) == created

    async def test_unrelated_update_preserves_the_derived_field(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        require(case, Creatable, Updatable, Readable)

        async with open_repository(AcmeContractCodedListing) as listings:
            created = await listings.create(_NORTH)
            await listings.update(created.id, make(UpdateListingTitle, title="changed"))
            stored = await listings.get_by_id(created.id)

        assert stored is not None
        assert (stored.title, stored.listing_key) == ("changed", _DIGEST)
