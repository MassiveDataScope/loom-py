"""A secret read by its name: identity by the name, its value only from reveal()."""

from __future__ import annotations

import copy
import pickle

import pytest

from loom.core.config.convert import dump_config
from loom.core.errors import InvalidType, SecretNotGranted
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Dsn, RedactedMap, Secret, SecretRef
from tests.unit.core.model.conftest import RecordingOpener


class Payments(LoomFrozenStruct, frozen=True, kw_only=True):
    api_key: Secret[str]
    options: RedactedMap


class TestSecretRefIdentity:
    def test_references_to_one_name_are_equal_without_reading_it(
        self, opener: RecordingOpener
    ) -> None:
        bound = SecretRef("api_key").bound(opener)

        assert bound == SecretRef("api_key")
        assert hash(bound) == hash(SecretRef("api_key"))
        assert bound != SecretRef("db_url")
        assert opener.opened == []

    def test_a_reference_never_equals_a_secret_holding_its_value(
        self, opener: RecordingOpener
    ) -> None:
        bound = SecretRef("api_key").bound(opener)

        assert bound != Secret("key-1")
        assert Secret("key-1") != bound
        assert opener.opened == []

    def test_a_copy_is_the_reference_itself(self, opener: RecordingOpener) -> None:
        bound = SecretRef("api_key").bound(opener)
        payments = Payments(api_key=bound, options=RedactedMap({"token": bound}))

        copied = copy.deepcopy(payments)

        assert copied.api_key is bound
        assert copy.copy(bound) is bound
        assert opener.opened == []

    def test_a_reference_is_not_pickled(self, opener: RecordingOpener) -> None:
        bound = SecretRef("api_key").bound(opener)

        with pytest.raises(TypeError, match="secret 'api_key' is read in the process"):
            pickle.dumps(bound)
        assert opener.opened == []

    def test_an_address_held_in_a_reference_is_not_pickled(self, opener: RecordingOpener) -> None:
        address = SecretRef("db_url").bound(opener).as_dsn()

        with pytest.raises(TypeError, match="secret 'db_url'"):
            pickle.dumps(address)


class TestSecretRefDisplay:
    def test_a_bound_reference_shows_the_mask(self, opener: RecordingOpener) -> None:
        bound = SecretRef("api_key").bound(opener)

        assert (str(bound), repr(bound), f"{bound}") == ("***", "***", "***")
        assert opener.opened == []

    def test_an_unbound_reference_refuses_to_become_text(self) -> None:
        with pytest.raises(SecretNotGranted, match="'api_key'"):
            str(SecretRef("api_key"))

    def test_a_dump_masks_a_reference_without_reading_it(self, opener: RecordingOpener) -> None:
        bound = SecretRef("api_key").bound(opener)

        dumped = dump_config(Payments(api_key=bound, options=RedactedMap({"auth": bound})))

        assert dumped == {"api_key": "***", "options": {"auth": "***"}}
        assert opener.opened == []


class TestSecretRefReveal:
    def test_reveal_reads_the_value_through_its_opener(self, opener: RecordingOpener) -> None:
        assert SecretRef("api_key").bound(opener).reveal() == "key-1"
        assert opener.opened == ["api_key"]

    def test_an_unbound_reference_reveals_nothing(self) -> None:
        reference = SecretRef("api_key")

        with pytest.raises(SecretNotGranted, match="'api_key'"):
            reference.reveal()

    def test_an_address_reads_its_parts_from_the_secret(self, opener: RecordingOpener) -> None:
        address = SecretRef("db_url").bound(opener).as_dsn()

        assert isinstance(address, Dsn)
        assert (address.scheme, address.has_userinfo(), str(address)) == (
            "postgresql",
            True,
            "***",
        )

    def test_an_address_tells_from_the_secret_whether_it_carries_one(
        self, opener: RecordingOpener
    ) -> None:
        assert SecretRef("db_url").bound(opener).as_dsn().carries_secret()

    def test_a_free_mapping_reveals_the_references_it_nests(self, opener: RecordingOpener) -> None:
        bound = SecretRef("api_key").bound(opener)
        options = RedactedMap({"auth": {"tokens": [bound]}, "retries": 3})

        assert options.reveal() == {"auth": {"tokens": ["key-1"]}, "retries": 3}

    def test_a_free_mapping_hashes_a_reference_by_its_name(self, opener: RecordingOpener) -> None:
        options = RedactedMap({"auth": SecretRef("api_key").bound(opener)})

        assert hash(options) == hash(RedactedMap({"auth": SecretRef("api_key")}))
        assert opener.opened == []


class TestDsnFromSection:
    def test_a_reference_stays_a_reference_read_on_reveal(self, opener: RecordingOpener) -> None:
        address = Dsn.from_section(SecretRef("db_url").bound(opener))

        assert opener.opened == []
        assert address is not None
        assert address.reveal() == "postgresql://app:pw@db:5432/app"

    def test_an_address_with_a_password_passes_as_it_is(self) -> None:
        written = Dsn("postgresql://app:pw@db:5432/app")

        address = Dsn.from_section(written)

        assert address is written
        assert address.reveal() == "postgresql://app:pw@db:5432/app"

    def test_text_is_read_stripped(self) -> None:
        address = Dsn.from_section("  s3://lake/orders ")

        assert address is not None
        assert address.reveal() == "s3://lake/orders"

    @pytest.mark.parametrize("value", [None, "", "   "])
    def test_none_or_blank_text_holds_no_address(self, value: str | None) -> None:
        assert Dsn.from_section(value) is None

    def test_any_other_type_is_refused_naming_the_type_never_the_value(self) -> None:
        with pytest.raises(InvalidType, match="got `int`") as raised:
            Dsn.from_section(5432)

        assert "5432" not in str(raised.value)
