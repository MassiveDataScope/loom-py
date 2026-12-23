"""Secret, Dsn and the redacted mapping: display hides the secret, reveal returns it."""

from __future__ import annotations

from collections.abc import Callable, ItemsView
from functools import reduce
from typing import Any, NamedTuple

import msgspec
import pytest

from loom.core.config.convert import dump_config
from loom.core.model import LoomFrozenStruct, LoomStruct, StrictStruct
from loom.core.model.redaction import (
    Dsn,
    RedactedMap,
    Secret,
    is_secret_name,
    mask_dsn,
    mask_structure,
)
from loom.testing import make


class Envelope(LoomFrozenStruct, frozen=True, kw_only=True):
    payload: dict[str, Any]


class StrictEnvelope(StrictStruct):
    payload: dict[str, Any]


class MutableEnvelope(LoomStruct, kw_only=True):
    payload: dict[str, Any]


class WalkedMapping(dict[str, Any]):
    """A mapping that records in *walks* each time its entries are read."""

    def __init__(self, entries: dict[str, Any], walks: list[str]) -> None:
        super().__init__(entries)
        self._walks = walks

    def items(self) -> ItemsView[str, Any]:
        self._walks.append("items")
        return super().items()


class Point(NamedTuple):
    x: int
    y: int


FAMILY_MEMBERS = [
    pytest.param(Envelope, id="loom_frozen_struct"),
    pytest.param(StrictEnvelope, id="strict_struct"),
    pytest.param(MutableEnvelope, id="loom_struct"),
]


class Settings(LoomFrozenStruct, frozen=True, kw_only=True):
    password: Secret[str] | None = None
    dsn: Dsn | None = None
    options: RedactedMap | None = None


class TestRedaction:
    def test_a_secret_displays_as_a_mask_on_every_path(self) -> None:
        secret = Secret("s3cr3t")

        shown = f"{secret!r} {secret} {secret:s} {[secret]!r}"

        assert "s3cr3t" not in shown
        assert shown.count("***") == 4

    def test_reveal_returns_the_secret_and_a_copy_of_a_mapping(self) -> None:
        secret = Secret({"token": "s3cr3t"})

        revealed = secret.reveal()
        revealed["token"] = "other"

        assert secret.reveal() == {"token": "s3cr3t"}
        assert revealed is not secret.reveal()

    def test_two_secrets_are_equal_by_value(self) -> None:
        left = Secret("s3cr3t")
        right = Secret("s3cr3t")

        assert left == right
        assert left != Secret("other")

    def test_a_blank_secret_is_refused(self) -> None:
        with pytest.raises(ValueError, match="must not be empty"):
            Secret("  ")

    def test_an_absent_secret_is_not_a_mask(self) -> None:
        assert Secret("s3cr3t") != None  # noqa: E711
        assert str(None) != "***"

    def test_a_dsn_hides_only_the_password_and_secret_query_values(self) -> None:
        address = Dsn("postgresql+asyncpg://app:s3cr3t@db:5432/app?sslmode=require&password=s3cr3t")

        shown = f"{address!r} {address} {address:s}"

        assert "s3cr3t" not in shown
        assert "postgresql+asyncpg://app:***@db:5432/app?sslmode=require&password=***" in shown

    def test_a_dsn_without_a_secret_is_shown_whole(self) -> None:
        address = Dsn("https://example.com/path")

        assert str(address) == "https://example.com/path"
        assert address.reveal() == "https://example.com/path"

    def test_an_at_sign_in_the_path_does_not_hide_the_host(self) -> None:
        assert mask_dsn("http://host/db?q=a@b") == "http://host/db?q=a@b"
        assert mask_dsn("http://host/a@b") == "http://host/a@b"
        assert mask_dsn("http://user:s3cr3t@host/a@b") == "http://user:***@host/a@b"

    @pytest.mark.parametrize(
        ("dsn", "password"),
        [
            pytest.param(
                "clickhouse://user:p/ss@host:8123/db",
                "p/ss",
                id="a_slash_in_the_password_stays_out_of_the_display",
            ),
            pytest.param(
                "clickhouse://user:p@ss@host:8123/db",
                "p@ss",
                id="a_raw_at_sign_in_the_password_stays_out_of_the_display",
            ),
        ],
    )
    def test_a_special_character_in_the_password_stays_out_of_the_display(
        self, dsn: str, password: str
    ) -> None:
        shown = mask_dsn(dsn)

        assert password not in shown
        assert shown == "clickhouse://user:***@host:8123/db"

    def test_an_empty_password_in_an_address_is_refused(self) -> None:
        with pytest.raises(ValueError, match="password must not be empty") as caught:
            Dsn("postgresql://app:@db/app")

        assert "postgresql" not in str(caught.value)

    def test_reveal_returns_the_address_the_driver_dials(self) -> None:
        raw = "clickhouse://user:s3cr3t@host:8123/db"
        assert Dsn(raw).reveal() == raw

    def test_a_redacted_map_shows_keys_and_hides_secret_values(self) -> None:
        mapping = RedactedMap(
            {"ssl": "require", "password": "s3cr3t", "headers": {"Authorization": "Bearer s3cr3t"}}
        )

        shown = f"{mapping!r} {mapping}"

        assert "s3cr3t" not in shown
        assert "ssl" in shown
        assert "require" in shown
        assert "Authorization" in shown

    def test_reveal_of_a_redacted_map_is_a_copy(self) -> None:
        mapping = RedactedMap({"password": "s3cr3t", "ssl": "require"})

        revealed = mapping.reveal()
        revealed["password"] = "other"

        assert mapping.reveal()["password"] == "s3cr3t"

    def test_a_blank_secret_entry_is_refused_without_quoting_it(self) -> None:
        with pytest.raises(ValueError, match="a secret entry must not be empty"):
            RedactedMap({"password": "  ", "ssl": "require"})

    @pytest.mark.parametrize(
        ("name", "secret"),
        [
            ("password", True),
            ("api_key", True),
            ("signing_key", True),
            ("ssl.key.password", True),
            ("tlsCertificateKeyFilePassword", True),
            ("webhook_url", True),
            ("authorization", True),
            ("cookie", True),
            ("authMechanismProperties", True),
            ("X-Api-Key", True),
            ("keyboard", False),
            ("passive", False),
            ("primary_key", False),
            ("foreign_key", False),
            ("partition_key", False),
            ("sort_key", False),
            ("PrimaryKey", False),
        ],
    )
    def test_a_name_is_secret_by_token(self, name: str, secret: bool) -> None:
        assert is_secret_name(name) is secret

    def test_a_plain_string_is_refused_on_a_secret_field(self) -> None:
        with pytest.raises(TypeError, match="password must be Secret"):
            Settings(password="s3cr3t")  # type: ignore[arg-type]


class TestStructRepr:
    @pytest.mark.parametrize("model", FAMILY_MEMBERS)
    def test_a_secret_named_entry_of_a_mapping_field_is_masked(
        self, model: type[LoomStruct | LoomFrozenStruct]
    ) -> None:
        struct = make(model, payload={"password": "hunter2"})

        assert "payload={'password': '***'}" in repr(struct)

    @pytest.mark.parametrize(
        ("value", "shown"),
        [
            pytest.param({"auth": {"api_key": "x"}}, "{'auth': {'api_key': '***'}}", id="mapping"),
            pytest.param({"rows": [{"token": "x"}]}, "{'rows': [{'token': '***'}]}", id="list"),
            pytest.param({"pair": ({"token": "x"},)}, "{'pair': ({'token': '***'},)}", id="tuple"),
            pytest.param(
                {"inner": make(StrictEnvelope, payload={"token": "x"})},
                "{'inner': StrictEnvelope(payload={'token': '***'})}",
                id="family_struct",
            ),
            pytest.param(
                {"password": "x", 1: "one"}, "{'password': '***', 1: 'one'}", id="sibling_key"
            ),
            pytest.param({"keys": [Secret("x")]}, "{'keys': ['***']}", id="secret_in_list"),
        ],
    )
    def test_a_secret_named_entry_is_masked_at_any_depth(self, value: object, shown: str) -> None:
        struct = make(Envelope, payload=value)

        assert f"payload={shown}" in repr(struct)

    @pytest.mark.parametrize("model", FAMILY_MEMBERS)
    def test_a_struct_without_secrets_shows_as_msgspec_shows_it(
        self, model: type[LoomStruct | LoomFrozenStruct]
    ) -> None:
        struct = make(model, payload={1: "one", "point": Point(1, 2), "names": ["a"]})

        assert repr(struct) == msgspec.Struct.__repr__(struct)

    @pytest.mark.parametrize(
        ("fill", "shown"),
        [
            pytest.param(
                lambda struct: struct.payload.update(password="x", self=struct.payload),
                "MutableEnvelope(payload={'password': '***', 'self': {...}})",
                id="cyclic_mapping",
            ),
            pytest.param(
                lambda struct: struct.payload.update(password="x", self=struct),
                "MutableEnvelope(payload={'password': '***', 'self': ...})",
                id="struct_holding_itself",
            ),
            pytest.param(
                lambda struct: struct.payload.update(self=struct, password="x"),
                "MutableEnvelope(payload={'self': ..., 'password': '***'})",
                id="struct_in_mapping_points_back",
            ),
        ],
    )
    def test_a_cycle_shows_as_msgspec_shows_it(
        self, fill: Callable[[MutableEnvelope], None], shown: str
    ) -> None:
        struct = make(MutableEnvelope, payload={})
        fill(struct)

        assert repr(struct) == shown

    def test_rich_shows_the_masked_value(self) -> None:
        struct = make(StrictEnvelope, payload={"password": "hunter2"})

        assert dict(struct.__rich_repr__()) == {"payload": {"password": "***"}}

    def test_typed_secret_fields_keep_their_own_display(self) -> None:
        struct = make(
            Settings,
            password=Secret("hunter2"),
            dsn=Dsn("postgresql://app:hunter2@db/app"),
            options=RedactedMap({"token": "hunter2", "ssl": "require"}),
        )

        assert repr(struct) == (
            "Settings(password=***, dsn=postgresql://app:***@db/app, "
            "options={'token': '***', 'ssl': 'require'})"
        )


class TestMaskStructure:
    def test_a_value_with_nothing_to_mask_is_returned_as_it_is(self) -> None:
        value = [({"order": {"id": 1}},)]

        assert mask_structure(value) is value

    def test_masking_reads_each_level_a_bounded_number_of_times(self) -> None:
        walks: list[str] = []
        nested = reduce(
            lambda inner, _: WalkedMapping({"inner": inner}, walks), range(200), {"token": "x"}
        )

        mask_structure(nested)

        assert len(walks) <= 2 * 200

    @pytest.mark.parametrize(
        "render",
        [
            pytest.param(repr, id="redacted_map_repr"),
            pytest.param(str, id="redacted_map_str"),
            pytest.param(format, id="redacted_map_format"),
            pytest.param(lambda mapping: repr(dump_config(mapping)), id="dump_config"),
        ],
    )
    def test_a_non_string_key_is_kept_as_written(
        self, render: Callable[[RedactedMap], str]
    ) -> None:
        mapping = RedactedMap({"ports": {1: "http"}, "conn": {"password": "x", 1: "one"}})

        assert render(mapping) == "{'ports': {1: 'http'}, 'conn': {'password': '***', 1: 'one'}}"
