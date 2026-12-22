from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from typing import Any
from uuid import uuid4

import msgspec
import pytest

from loom.core.config import ConfigError
from loom.core.errors import Conflict, InvalidUse, InvalidValue, UnsupportedQuery
from loom.core.model import ColumnField
from loom.core.stores.repository import (
    BulkCreatable,
    Creatable,
    Deletable,
    OnConflict,
    Readable,
    Updatable,
)
from loom.testing import make

from ._doubles import (
    AcmeContractLine,
    AcmeContractListing,
    AcmeContractSlot,
    BackendCase,
    CreateLine,
    CreateListing,
    CreateSlot,
    PartialListing,
    UpdateListing,
)

OpenRepository = Callable[..., AbstractAsyncContextManager[Any]]

_NORTH_LISTING = make(CreateListing, portal="north", external_id="123", title="First")
_SOUTH_LISTING = make(CreateListing, portal="south", external_id="123", title="Second")
_NFC_JOSE = "Jos\u00e9"
_NFD_JOSE = "Jose\u0301"
_NORMALIZED_ID = "1b70994b-5a91-5ba6-9b2e-cd557ec28b91"
_JOSE_NFC = make(CreateListing, portal="north", external_id=_NFC_JOSE)
_JOSE_NFD = make(CreateListing, portal="north", external_id=_NFD_JOSE)
_DERIVED_ID = "fa6b7a3d-fc89-5458-83ea-4b13559f3816"
_SECOND_DERIVED_ID = "7663726d-11ff-5331-ae2d-1687547d0b0c"


class TestContractDerivedKey:
    @pytest.mark.parametrize("many", [False, True], ids=["create", "create_many"])
    async def test_create_refuses_an_empty_business_key_part(
        self, case: BackendCase, open_repository: OpenRepository, many: bool
    ) -> None:
        case.require(Creatable, BulkCreatable)
        empty = make(CreateListing, portal="north", external_id="", id=None)

        async with open_repository(AcmeContractListing) as listings:
            command = [empty] if many else empty
            create = listings.create_many if many else listings.create

            with pytest.raises(InvalidValue, match="'external_id' has no value"):
                await create(command)

    async def test_create_fills_the_id_the_business_key_derives(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(Creatable, Readable)

        async with open_repository(AcmeContractListing) as listings:
            created = await listings.create(_NORTH_LISTING)

            assert created.id == _DERIVED_ID
            assert await listings.get_by_id(_DERIVED_ID) == created

    async def test_create_accepts_the_id_the_business_key_derives(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(Creatable)

        async with open_repository(AcmeContractListing) as listings:
            created = await listings.create(
                make(CreateListing, portal="north", external_id="123", id=_DERIVED_ID)
            )

        assert created.id == _DERIVED_ID

    async def test_create_refuses_an_id_the_business_key_does_not_derive(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(Creatable, Readable)

        async with open_repository(AcmeContractListing) as listings:
            with pytest.raises(InvalidValue, match=r"AcmeContractListing\.id is derived from"):
                await listings.create(
                    make(CreateListing, portal="north", external_id="123", id="chosen")
                )

            assert await listings.get_by_id("chosen") is None
            assert await listings.get_by_id(_DERIVED_ID) is None

    async def test_creating_the_same_business_key_again_conflicts(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(Creatable)

        async with open_repository(AcmeContractListing) as listings:
            await listings.create(_NORTH_LISTING)

            with pytest.raises(Conflict):
                await listings.create(_NORTH_LISTING)

    async def test_update_refuses_a_business_key_field(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(Creatable, Updatable, Readable)

        async with open_repository(AcmeContractListing) as listings:
            created = await listings.create(_NORTH_LISTING)

            with pytest.raises(InvalidUse, match="cannot change derived key"):
                await listings.update(created.id, make(UpdateListing, portal="south"))

            assert await listings.get_by_id(created.id) == created

    async def test_update_changes_the_fields_outside_the_business_key(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(Creatable, Updatable)

        async with open_repository(AcmeContractListing) as listings:
            created = await listings.create(_NORTH_LISTING)

            updated = await listings.update(created.id, make(UpdateListing, title="penthouse"))

        assert (updated.id, updated.title) == (created.id, "penthouse")

    async def test_create_many_derives_every_id(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(BulkCreatable)

        async with open_repository(AcmeContractListing) as listings:
            created = await listings.create_many([_NORTH_LISTING, _SOUTH_LISTING])

        assert [row.id for row in created] == [_DERIVED_ID, _SECOND_DERIVED_ID]

    async def test_ignore_drops_existing_and_repeated_business_keys(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(BulkCreatable, Creatable, Readable)

        async with open_repository(AcmeContractListing) as listings:
            existing = await listings.create(_NORTH_LISTING)

            created = await listings.create_many(
                [_NORTH_LISTING, _SOUTH_LISTING, _SOUTH_LISTING], on_conflict=OnConflict.IGNORE
            )

            assert [row.portal for row in created] == ["south"]
            assert await listings.get_by_id(existing.id) == existing


class TestContractNormalizedBusinessKey:
    """Equal text in NFC and NFD is one identity: the stored value is what the id hashes."""

    async def test_create_stores_the_nfc_form_of_a_decomposed_key(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(Creatable, Readable)

        async with open_repository(AcmeContractListing) as listings:
            created = await listings.create(_JOSE_NFD)

            stored = await listings.get_by_id(created.id)

        assert created.id == _NORMALIZED_ID
        assert stored is not None
        assert stored.external_id == _NFC_JOSE

    async def test_create_conflicts_on_the_same_key_in_the_other_form(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(Creatable)

        async with open_repository(AcmeContractListing) as listings:
            await listings.create(_JOSE_NFC)

            with pytest.raises(Conflict):
                await listings.create(_JOSE_NFD)

    async def test_ignore_stores_one_row_for_both_forms_of_a_key(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(BulkCreatable, Readable)

        async with open_repository(AcmeContractListing) as listings:
            created = await listings.create_many(
                [_JOSE_NFC, _JOSE_NFD], on_conflict=OnConflict.IGNORE
            )

            stored = await listings.get_by_id(_NORMALIZED_ID)

        assert len(created) == 1
        assert stored is not None
        assert stored.external_id == _NFC_JOSE


class TestContractCreateCheckpoint:
    async def test_create_stores_a_model_whose_id_it_derived_on_construction(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(Creatable, Readable)
        listing = make(AcmeContractListing, portal="north", external_id="123")

        async with open_repository(AcmeContractListing) as listings:
            created = await listings.create(listing)

            assert created.id == listing.id == _DERIVED_ID
            assert await listings.get_by_id(_DERIVED_ID) == created

    async def test_create_refuses_a_stale_id_after_a_key_field_was_reassigned(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(Creatable, Readable)
        listing = make(AcmeContractListing, portal="north", external_id="123")
        msgspec.structs.force_setattr(listing, "external_id", "999")

        async with open_repository(AcmeContractListing) as listings:
            with pytest.raises(InvalidValue, match=r"AcmeContractListing\.id is derived from"):
                await listings.create(listing)

            assert await listings.get_by_id(_DERIVED_ID) is None

    @pytest.mark.parametrize(
        ("operation", "command"),
        [
            pytest.param("create", make(PartialListing, portal="north"), id="single"),
            pytest.param(
                "create_many", [_NORTH_LISTING, make(PartialListing, portal="south")], id="bulk"
            ),
        ],
    )
    async def test_creation_refuses_a_row_missing_a_business_key_field(
        self, case: BackendCase, open_repository: OpenRepository, operation: str, command: Any
    ) -> None:
        case.require(Creatable, BulkCreatable, Readable)

        async with open_repository(AcmeContractListing) as listings:
            with pytest.raises(InvalidValue, match="required columns missing: external_id"):
                await getattr(listings, operation)(command)

            assert await listings.get_by_id(_DERIVED_ID) is None


class TestContractUniqueBusinessKey:
    """A business key under a random id is unique by constraint where the store has one."""

    async def test_a_second_row_with_the_same_business_key_conflicts(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(Creatable)
        case.require_unique_business_keys()

        async with open_repository(AcmeContractSlot) as slots:
            await slots.create(make(CreateSlot, id=str(uuid4()), portal="north", slot=1))

            with pytest.raises(Conflict):
                await slots.create(make(CreateSlot, id=str(uuid4()), portal="north", slot=1))

    async def test_G2b_ignore_refuses_an_existing_business_key(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require_unique_business_keys()

        async with open_repository(AcmeContractSlot) as slots:
            await slots.create(make(CreateSlot, id="first", portal="north", slot=1))

            second = make(CreateSlot, id="second", portal="north", slot=1)

            with pytest.raises(Conflict):
                await slots.create_many([second], on_conflict=OnConflict.IGNORE)

    async def test_G2b_ignore_skips_a_primary_key_even_with_a_business_key(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require_unique_business_keys()

        async with open_repository(AcmeContractSlot) as slots:
            created = await slots.create_many(
                [
                    make(CreateSlot, id="first", portal="north", slot=1),
                    make(CreateSlot, id="first", portal="north", slot=2),
                ],
                on_conflict=OnConflict.IGNORE,
            )

        assert [row.slot for row in created] == [1]

    async def test_G2e_update_to_an_occupied_business_key_is_refused(
        self, case: BackendCase, open_repository: OpenRepository, stored_row: Any
    ) -> None:
        case.require_unique_business_keys()

        async with open_repository(AcmeContractSlot) as slots:
            await slots.create_many(
                [
                    make(CreateSlot, id="first", portal="north", slot=1),
                    make(CreateSlot, id="second", portal="north", slot=2),
                ]
            )

            with pytest.raises(Conflict):
                await slots.update("second", {"slot": 1})
            assert (await stored_row(slots, "second"))["slot"] == 2

    async def test_create_does_not_overwrite_a_stored_primary_key(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(Creatable, Readable)
        case.require_unique_business_keys()

        async with open_repository(AcmeContractSlot) as slots:
            stored = await slots.create(make(CreateSlot, id="1", portal="north", slot=1))

            with pytest.raises(Conflict):
                await slots.create(make(CreateSlot, id="1", portal="north", slot=2))

            assert await slots.get_by_id("1") == stored

    async def test_deleting_a_row_frees_its_business_key(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(Creatable, Deletable, Readable)
        case.require_unique_business_keys()

        async with open_repository(AcmeContractSlot) as slots:
            await slots.create(make(CreateSlot, id="1", portal="north", slot=1))
            await slots.delete("1")

            recreated = await slots.create(make(CreateSlot, id="2", portal="north", slot=1))

            assert await slots.get_by_id("2") == recreated

    async def test_a_store_that_cannot_enforce_the_key_refuses_the_model(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        if not case.refuses_unhashed_business_key:
            pytest.skip(f"{case.name} does not refuse a business key without a hash")

        with pytest.raises(ConfigError, match="AcmeContractSlot declares a business key"):
            async with open_repository(AcmeContractSlot):
                pass


class TestContractIgnoreBusinessKey:
    """``IGNORE_BUSINESS_KEY`` skips by business key where the store enforces one."""

    async def test_callable_column_default_feeds_the_business_key(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require_unique_business_keys()

        class DefaultSlot(AcmeContractSlot):
            __tablename__ = "contract_default_slots"
            slot: int = ColumnField(default=lambda: 1)

        async with open_repository(DefaultSlot) as slots:
            await slots.create({"id": "first", "portal": "north"})
            skipped = await slots.create_many(
                [{"id": "second", "portal": "north"}], on_conflict=OnConflict.IGNORE_BUSINESS_KEY
            )
            stored = await slots.get_by_id("first")

        assert (stored.slot, skipped) == (1, ())

    async def test_skips_a_row_whose_business_key_is_stored(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(Readable)
        case.require_unique_business_keys()

        async with open_repository(AcmeContractSlot) as slots:
            await slots.create(make(CreateSlot, id="first", portal="north", slot=1))

            created = await slots.create_many(
                [
                    make(CreateSlot, id="second", portal="north", slot=1),
                    make(CreateSlot, id="third", portal="north", slot=2),
                ],
                on_conflict=OnConflict.IGNORE_BUSINESS_KEY,
            )

            assert [row.id for row in created] == ["third"]
            assert await slots.get_by_id("second") is None

    async def test_keeps_the_first_row_of_a_business_key_repeated_in_the_batch(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require_unique_business_keys()

        async with open_repository(AcmeContractSlot) as slots:
            created = await slots.create_many(
                [
                    make(CreateSlot, id="a", portal="north", slot=2),
                    make(CreateSlot, id="b", portal="north", slot=1),
                    make(CreateSlot, id="c", portal="north", slot=2),
                    make(CreateSlot, id="d", portal="north", slot=3),
                ],
                on_conflict=OnConflict.IGNORE_BUSINESS_KEY,
            )

        assert [row.id for row in created] == ["a", "b", "d"]

    async def test_a_stored_primary_key_under_another_business_key_conflicts(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(Readable)
        case.require_unique_business_keys()

        async with open_repository(AcmeContractSlot) as slots:
            await slots.create(make(CreateSlot, id="first", portal="north", slot=1))

            with pytest.raises(Conflict):
                await slots.create_many(
                    [
                        make(CreateSlot, id="second", portal="north", slot=2),
                        make(CreateSlot, id="first", portal="north", slot=3),
                    ],
                    on_conflict=OnConflict.IGNORE_BUSINESS_KEY,
                )

            assert await slots.get_by_id("second") is None

    async def test_a_model_without_a_business_key_is_refused(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(Readable)
        case.require_unique_business_keys()

        async with open_repository(AcmeContractLine) as lines:
            with pytest.raises(
                UnsupportedQuery, match=r"AcmeContractLine: .*IGNORE_BUSINESS_KEY.*__business_key__"
            ):
                await lines.create_many(
                    [make(CreateLine, order_id=1, line_no=1, quantity=2)],
                    on_conflict=OnConflict.IGNORE_BUSINESS_KEY,
                )

            assert await lines.get_by_id((1, 1)) is None

    async def test_a_store_that_does_not_enforce_the_key_refuses_it(
        self, case: BackendCase, open_repository: OpenRepository
    ) -> None:
        case.require(BulkCreatable, Readable)
        if case.enforces_unique:
            pytest.skip(f"{case.name} enforces the business key")

        async with open_repository(AcmeContractListing) as listings:
            with pytest.raises(
                UnsupportedQuery, match=r"AcmeContractListing: .*enforces the business key"
            ) as refused:
                await listings.create_many(
                    [_NORTH_LISTING], on_conflict=OnConflict.IGNORE_BUSINESS_KEY
                )

            assert (refused.value.backend, await listings.get_by_id(_DERIVED_ID)) == (
                listings.backend_name,
                None,
            )
