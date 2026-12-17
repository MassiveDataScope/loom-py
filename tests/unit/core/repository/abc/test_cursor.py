from __future__ import annotations

import base64
import secrets
from collections.abc import Callable
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import StrEnum
from typing import Any, Literal
from uuid import UUID, uuid4

import msgspec
import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.di.container import LoomContainer
from loom.core.environment import Environment
from loom.core.environment_variables import ENVIRONMENT_VARIABLE
from loom.core.errors import UnsupportedQuery
from loom.core.errors.codes import ErrorCode
from loom.core.stores.event import StoresEvent, StoresKey
from loom.core.stores.repository import (
    CURSOR_SIGNING_CHECK,
    Cursor,
    CursorCodec,
    FilterOp,
    FilterSpec,
    PaginationMode,
    QuerySpec,
    SortSpec,
)
from loom.testing import make
from tests.helpers.loggers import CapturedLog

from .doubles import (
    _BACKEND,
    _INVALID,
    _MODEL,
    _POSITION,
    _QUERY,
    _SCOPE,
    _UNTYPED,
    BoundCursorCodec,
)


def _key() -> bytes:
    return secrets.token_bytes(32)


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


class TestRoundTrip:
    @pytest.mark.parametrize(
        "key",
        [
            pytest.param(datetime(2026, 9, 6, 12, 30, tzinfo=UTC), id="key0"),
            pytest.param(UUID("b7cdfa6d-0805-4c13-8071-af9317c08254"), id="key1"),
            pytest.param("a/b+c", id="a/b+c"),
            pytest.param(7, id="7"),
            pytest.param(20.5, id="20.5"),
            pytest.param(True, id="True"),
            pytest.param(None, id="None"),
            pytest.param(date(2026, 9, 6), id="key7"),
            pytest.param(time(9, 30, 15, 250), id="key8"),
            pytest.param(time(9, 30, tzinfo=timezone(timedelta(hours=2))), id="key9"),
            pytest.param(Decimal("19.90"), id="key10"),
        ],
    )
    def test_every_supported_key_type_comes_back_with_its_type(
        self, codec: BoundCursorCodec, key: object
    ) -> None:
        position = make(Cursor, backend=_BACKEND, keys=(key,), tie_breaker=key)
        cursor = codec.decode(codec.encode(position))

        assert cursor == position
        assert type(cursor.keys[0]) is type(key)
        assert type(cursor.tie_breaker) is type(key)

    def test_a_composite_tie_breaker_keeps_every_value(self, codec: BoundCursorCodec) -> None:
        position = make(Cursor, backend=_BACKEND, keys=("b",), tie_breaker=(7, uuid4()))

        assert codec.decode(codec.encode(position), primary_key=("account_id", "id")) == position

    def test_a_naive_datetime_is_carried_as_utc(self, codec: BoundCursorCodec) -> None:
        when = datetime(2026, 9, 6, 12, 30)
        position = make(Cursor, backend=_BACKEND, keys=(when,), tie_breaker=1)
        cursor = codec.decode(codec.encode(position))

        assert cursor.keys == (datetime(2026, 9, 6, 12, 30, tzinfo=UTC),)

    def test_an_aware_datetime_keeps_its_instant(self, codec: BoundCursorCodec) -> None:
        madrid = datetime(2026, 9, 6, 14, 30, tzinfo=timezone(timedelta(hours=2)))

        position = make(Cursor, backend=_BACKEND, keys=(madrid,), tie_breaker=1)
        cursor = codec.decode(codec.encode(position))

        assert cursor.keys == (madrid,)

    def test_the_token_is_unpadded_base64url(self, codec: BoundCursorCodec) -> None:
        token = codec.encode(make(Cursor, backend=_BACKEND, keys=("a/b+c?" * 7,), tie_breaker=1))

        payload, tag = token.split(".")
        assert set(payload + tag) <= set(
            "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
        )


class TestStrictDecoding:
    """Layer 1 holds in every mode; the unsigned codec lets a test hand-craft payloads."""

    @staticmethod
    def _token(payload: object) -> str:
        return _b64(msgspec.json.encode(payload))

    def test_a_naive_datetime_key_is_refused(self, unsigned: BoundCursorCodec) -> None:
        token = self._token(
            {"b": _BACKEND, "k": [{"type": "datetime", "v": "2026-09-06T12:30:00"}], "id": 1}
        )

        unsigned.assert_refused(token, _INVALID)

    @pytest.mark.parametrize(
        "payload",
        [
            {"b": _BACKEND, "k": [{"type": "money", "v": "1"}], "id": 1},
            {"b": _BACKEND, "k": [{"type": "uuid", "v": "not-a-uuid"}], "id": 1},
            {"b": _BACKEND, "k": "created_at", "id": 1},
            {"b": _BACKEND, "k": [1], "id": {"x": 1}},
            {"b": _BACKEND, "k": [1]},
            {"b": _BACKEND, "k": [1], "id": 1, "extra": True},
            [_BACKEND, [1], 1],
            {"id": 42},
        ],
        ids=["tag", "uuid", "keys", "id", "missing", "unknown", "array", "legacy"],
    )
    def test_a_payload_of_the_wrong_shape_is_refused(
        self, unsigned: BoundCursorCodec, payload: object
    ) -> None:
        token = self._token(payload)

        unsigned.assert_refused(token, _INVALID)

    @pytest.mark.parametrize(
        "token",
        ["", "not base64!", "Zm9v", "eyJiIjo", "e30=", "A", "+/+/", "e30.e30"],
        ids=["empty", "alphabet", "json", "truncated", "padding", "length", "std", "dotted"],
    )
    def test_undecodable_text_is_refused(self, unsigned: BoundCursorCodec, token: str) -> None:
        with pytest.raises(UnsupportedQuery) as excinfo:
            unsigned.decode(token)

        assert excinfo.value.code == ErrorCode.UNSUPPORTED_QUERY

    def test_a_token_from_another_backend_is_refused(self, unsigned: BoundCursorCodec) -> None:
        token = unsigned.encode(make(Cursor, backend="mongo", keys=(1,), tie_breaker=1))

        with pytest.raises(UnsupportedQuery) as excinfo:
            unsigned.decode(token)

        assert excinfo.value.backend == _BACKEND
        assert excinfo.value.model == _MODEL
        assert excinfo.value.reason == "cursor token was issued by another backend"

    def test_a_token_for_another_sort_is_refused(self, unsigned: BoundCursorCodec) -> None:
        token = unsigned.encode(make(Cursor, backend=_BACKEND, keys=(1, "a"), tie_breaker=1))

        unsigned.assert_refused(token, "cursor token does not match the sort")

    @pytest.mark.parametrize(
        ("tie_breaker", "primary_key"),
        [
            pytest.param(7, ("account_id", "id"), id="7-primary_key0"),
            pytest.param((7,), ("id",), id="tie_breaker1-primary_key1"),
            pytest.param((7, 3), ("id",), id="tie_breaker2-primary_key2"),
            pytest.param((7, 3, 1), ("account_id", "id"), id="tie_breaker3-primary_key3"),
        ],
    )
    def test_a_token_for_another_primary_key_is_refused(
        self, unsigned: BoundCursorCodec, tie_breaker: object, primary_key: tuple[str, ...]
    ) -> None:
        token = unsigned.encode(make(Cursor, backend=_BACKEND, keys=(1,), tie_breaker=tie_breaker))

        unsigned.assert_refused(
            token, "cursor token does not match the primary key", primary_key=primary_key
        )

    def test_a_signed_codec_applies_the_same_shape_checks(self) -> None:
        key = _key()
        issuer = BoundCursorCodec.signed(current=key)
        token = issuer.encode(make(Cursor, backend=_BACKEND, keys=(1, "a"), tie_breaker=1))

        verifier = BoundCursorCodec.signed(current=key)
        verifier.assert_refused(token, "cursor token does not match the sort")


class AcmeCursorStatus(StrEnum):
    OPEN = "open"
    CLOSED = "closed"


_TYPED: dict[str, Any] = {
    "created_at": datetime,
    "closed_at": datetime | None,
    "held_on": date,
    "starts_at": time,
    "rank": int,
    "code": str,
    "status": AcmeCursorStatus,
    "amount": Decimal,
    "ref": UUID,
    "account_id": int,
    "id": int,
}


class TestTypedValues:
    """A forged token holds values the server never issued; each must have its column's type."""

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            pytest.param("rank", "7", id="str-int"),
            pytest.param("rank", True, id="bool-int"),
            pytest.param("rank", None, id="null"),
            pytest.param("code", 7, id="int-str"),
            pytest.param("created_at", "2026-09-06T12:30:00+00:00", id="str-dt"),
            pytest.param("created_at", date(2026, 9, 6), id="date-dt"),
            pytest.param("held_on", "2026-09-06", id="str-date"),
            pytest.param("held_on", datetime(2026, 9, 6, tzinfo=UTC), id="dt-date"),
            pytest.param("starts_at", "09:30:00", id="str-time"),
            pytest.param("starts_at", datetime(2026, 9, 6, 9, 30, tzinfo=UTC), id="dt-time"),
            pytest.param("ref", "b7cdfa6d-0805-4c13-8071-af9317c08254", id="str-uuid"),
            pytest.param("amount", 19.9, id="float-dec"),
            pytest.param("status", "archived", id="enum"),
        ],
    )
    def test_a_sort_value_of_another_type_is_refused(
        self,
        sorted_query: Callable[[str], QuerySpec],
        unsigned: BoundCursorCodec,
        field: str,
        value: object,
    ) -> None:
        query = sorted_query(field)
        token = unsigned.encode(
            make(Cursor, backend=_BACKEND, keys=(value,), tie_breaker=1), query=query
        )

        unsigned.assert_refused(
            token, "cursor token does not match the sort", query=query, columns=_TYPED
        )

    @pytest.mark.parametrize(
        ("tie_breaker", "primary_key"),
        [("9", ("id",)), ((7, "9"), ("account_id", "id")), (None, ("id",))],
        ids=["str-id", "composite", "null"],
    )
    def test_a_primary_key_value_of_another_type_is_refused(
        self,
        sorted_query: Callable[[str], QuerySpec],
        unsigned: BoundCursorCodec,
        tie_breaker: object,
        primary_key: tuple[str, ...],
    ) -> None:
        query = sorted_query("rank")
        token = unsigned.encode(
            make(Cursor, backend=_BACKEND, keys=(3,), tie_breaker=tie_breaker),
            query=query,
        )

        unsigned.assert_refused(
            token,
            "cursor token does not match the primary key",
            query=query,
            columns=_TYPED,
            primary_key=primary_key,
        )

    def test_a_validly_signed_token_of_another_type_is_refused(
        self, sorted_query: Callable[[str], QuerySpec], codec: BoundCursorCodec
    ) -> None:
        query = sorted_query("rank")
        token = codec.encode(
            make(Cursor, backend=_BACKEND, keys=("7",), tie_breaker=1), query=query
        )

        with pytest.raises(UnsupportedQuery):
            codec.decode(token, query=query, columns=_TYPED)

    def test_a_sort_field_without_a_known_type_is_refused(
        self, sorted_query: Callable[[str], QuerySpec], unsigned: BoundCursorCodec
    ) -> None:
        query = sorted_query("category.name")
        token = unsigned.encode(
            make(Cursor, backend=_BACKEND, keys=("a",), tie_breaker=1), query=query
        )

        unsigned.assert_refused(
            token, "cursor token does not match the sort", query=query, columns=_TYPED
        )

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            pytest.param(
                "created_at", datetime(2026, 9, 6, 12, 30, tzinfo=UTC), id="created_at-value0"
            ),
            pytest.param("closed_at", None, id="closed_at-None"),
            pytest.param("held_on", date(2026, 9, 6), id="held_on-value2"),
            pytest.param("starts_at", time(9, 30), id="starts_at-value3"),
            pytest.param("rank", 7, id="rank-7"),
            pytest.param("code", "0123", id="code-0123"),
            pytest.param("status", AcmeCursorStatus.CLOSED, id="status-closed"),
            pytest.param("amount", Decimal("19.90"), id="amount-value7"),
            pytest.param("ref", UUID("b7cdfa6d-0805-4c13-8071-af9317c08254"), id="ref-value8"),
        ],
    )
    def test_a_value_of_its_column_type_comes_back_as_issued(
        self,
        sorted_query: Callable[[str], QuerySpec],
        codec: BoundCursorCodec,
        field: str,
        value: object,
    ) -> None:
        query = sorted_query(field)

        position = make(Cursor, backend=_BACKEND, keys=(value,), tie_breaker=1)
        token = codec.encode(position, query=query)
        cursor = codec.decode(token, query=query, columns=_TYPED)

        assert cursor.keys == (value,)
        assert type(cursor.keys[0]) is type(value)


class TestSignature:
    def test_a_tampered_payload_is_refused(self, codec: BoundCursorCodec) -> None:
        payload, tag = codec.encode().split(".")
        forged = _b64(_unb64(payload).replace(b'"id":1', b'"id":2'))
        assert forged != payload

        codec.assert_refused(f"{forged}.{tag}")

    def test_a_tampered_tag_is_refused(self, codec: BoundCursorCodec) -> None:
        payload, tag = codec.encode().split(".")
        raw = bytearray(_unb64(tag))
        raw[-1] ^= 0x01

        forged = f"{payload}.{_b64(bytes(raw))}"
        codec.assert_refused(forged)

    def test_a_token_signed_with_another_key_is_refused(self, codec: BoundCursorCodec) -> None:
        token = BoundCursorCodec.signed(current=_key()).encode()

        codec.assert_refused(token)

    def test_a_missing_signature_is_refused(self, codec: BoundCursorCodec) -> None:
        payload, _ = codec.encode().split(".")

        codec.assert_refused(payload)

    def test_an_empty_signature_is_refused(self, codec: BoundCursorCodec) -> None:
        payload, _ = codec.encode().split(".")

        codec.assert_refused(f"{payload}.")

    def test_an_unsigned_token_is_refused_by_a_signed_codec(
        self, codec: BoundCursorCodec, unsigned: BoundCursorCodec
    ) -> None:
        token = unsigned.encode()

        codec.assert_refused(token)

    def test_the_refusal_never_echoes_the_token(self, codec: BoundCursorCodec) -> None:
        marker = "<script>alert(1)</script>"
        token = _b64(msgspec.json.encode({"b": marker, "k": [marker], "id": marker}))

        with pytest.raises(UnsupportedQuery) as excinfo:
            codec.decode(f"{token}.{token}")

        rendered = f"{excinfo.value} {excinfo.value.reason} {excinfo.value!r}"
        assert marker not in rendered
        assert token not in rendered


class TestRotation:
    def test_a_token_from_a_retired_key_still_verifies(self) -> None:
        old, new = _key(), _key()
        token = BoundCursorCodec.signed(old=old).encode()
        rotated = BoundCursorCodec(
            signing="signed", keys={"new": new, "old": old}, current_key_id="new"
        )

        assert rotated.decode(token) == _POSITION

    def test_a_rotated_codec_signs_with_the_current_key(self) -> None:
        old, new = _key(), _key()
        rotated = BoundCursorCodec(
            signing="signed", keys={"new": new, "old": old}, current_key_id="new"
        )
        token = rotated.encode()

        assert BoundCursorCodec.signed(new=new).decode(token) == _POSITION

    def test_a_token_naming_an_unknown_key_id_is_refused(self) -> None:
        key = _key()
        token = BoundCursorCodec.signed(gone=key).encode()

        verifier = BoundCursorCodec.signed(current=key)
        verifier.assert_refused(token, _INVALID)


class TestBinding:
    def test_a_cursor_bound_to_one_tenant_is_refused_in_another(
        self, codec: BoundCursorCodec
    ) -> None:
        token = codec.encode(scope="tenant-a")

        codec.assert_refused(token, scope="tenant-b")

    def test_a_cursor_bound_to_one_filter_is_refused_with_another(
        self, codec: BoundCursorCodec, status_query: Callable[[object], QuerySpec]
    ) -> None:
        token = codec.encode(query=status_query("open"))

        closed = status_query("closed")
        codec.assert_refused(token, query=closed)

    def test_a_cursor_issued_for_one_direction_is_refused_for_the_other(
        self, codec: BoundCursorCodec
    ) -> None:
        ascending = make(
            QuerySpec, sort=(make(SortSpec, field="created_at"),), pagination=PaginationMode.CURSOR
        )
        token = codec.encode(query=ascending)

        codec.assert_refused(token)

    def test_a_cursor_issued_for_one_sort_field_is_refused_for_another(
        self, codec: BoundCursorCodec
    ) -> None:
        by_update = make(
            QuerySpec,
            sort=(make(SortSpec, field="updated_at", direction="DESC"),),
            pagination=PaginationMode.CURSOR,
        )
        token = codec.encode(query=by_update)

        codec.assert_refused(token)

    def test_a_class_is_bound_by_module_and_named_without_it(self, codec: BoundCursorCodec) -> None:
        billing = type("Invoice", (), {"__module__": "billing.models"})
        archive = type("Invoice", (), {"__module__": "archive.models"})
        token = codec.encode(_POSITION, model=billing, query=_QUERY, scope=_SCOPE)

        with pytest.raises(UnsupportedQuery) as excinfo:
            codec.decode(
                token,
                backend=_BACKEND,
                model=archive,
                query=_QUERY,
                scope=_SCOPE,
                columns=_UNTYPED,
                primary_key=("id",),
            )

        assert excinfo.value.model == "Invoice"
        assert "models" not in str(excinfo.value)

    def test_a_cursor_for_one_model_is_refused_for_another(self, codec: BoundCursorCodec) -> None:
        token = codec.encode(_POSITION, model="billing.Refund", query=_QUERY, scope=_SCOPE)

        codec.assert_refused(token)

    def test_the_same_instant_in_another_zone_is_the_same_filter(
        self, codec: BoundCursorCodec, status_query: Callable[[object], QuerySpec]
    ) -> None:
        utc = datetime(2026, 9, 6, 12, 30, tzinfo=UTC)
        token = codec.encode(query=status_query(utc))
        madrid = utc.astimezone(timezone(timedelta(hours=2)))

        assert codec.decode(token, query=status_query(madrid)) == _POSITION

    def test_the_order_of_and_filters_does_not_change_the_binding(
        self, codec: BoundCursorCodec, filtered_query: Callable[..., QuerySpec]
    ) -> None:
        first = make(FilterSpec, field="status", op=FilterOp.EQ, value="open")
        second = make(FilterSpec, field="total", op=FilterOp.GT, value=10)

        token = codec.encode(query=filtered_query(first, second))

        assert codec.decode(token, query=filtered_query(second, first)) == _POSITION

    def test_page_size_is_not_part_of_the_binding(self, codec: BoundCursorCodec) -> None:
        token = codec.encode()
        larger = make(QuerySpec, sort=_QUERY.sort, pagination=PaginationMode.CURSOR, limit=200)

        assert codec.decode(token, query=larger) == _POSITION


class TestValuesATokenCannotCarry:
    @pytest.mark.parametrize(
        "value",
        [b"raw", float("nan"), float("inf"), Decimal("NaN"), Decimal("-Infinity"), object()],
        ids=["bytes", "nan", "inf", "decimal-nan", "decimal-inf", "object"],
    )
    def test_issuing_the_next_token_is_an_unsupported_query(
        self, codec: BoundCursorCodec, value: object
    ) -> None:
        cursor = make(Cursor, backend=_BACKEND, keys=(value,), tie_breaker=1)
        with pytest.raises(UnsupportedQuery) as excinfo:
            codec.encode(cursor)

        assert excinfo.value.code == ErrorCode.UNSUPPORTED_QUERY
        assert excinfo.value.backend == _BACKEND

    def test_a_token_with_unused_trailing_bits_is_refused(self, unsigned: BoundCursorCodec) -> None:
        payload = msgspec.json.encode({"b": _BACKEND, "k": [1], "id": 1})
        payload += b" " * ((1 - len(payload)) % 3)  # one byte past a group: 4 unused bits
        token = _b64(payload)
        alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
        variant = token[:-1] + alphabet[alphabet.index(token[-1]) ^ 1]
        assert unsigned.decode(token) == _POSITION
        assert _unb64(variant) == payload

        with pytest.raises(UnsupportedQuery):
            unsigned.decode(variant)


class TestOneCodecPerProcess:
    def test_the_same_codec_registers_twice(self, codec: BoundCursorCodec) -> None:
        container = LoomContainer()

        codec.register_in(container)
        codec.register_in(container)

        assert container.resolve(CursorCodec) is codec

    def test_a_second_codec_is_refused(self, codec: BoundCursorCodec) -> None:
        container = LoomContainer()
        codec.register_in(container)

        second = CursorCodec(signing="ephemeral")
        with pytest.raises(ConfigError, match="one codec per application"):
            second.register_in(container)


class TestOptOutsInADeployedEnvironment:
    """A codec built in code skips loom.cursors.E001, so registering it checks the same rule."""

    @staticmethod
    def _container(environment: Environment) -> LoomContainer:
        container = LoomContainer()
        container.register_instance(Environment, environment)
        return container

    @pytest.mark.parametrize("signing", ["unsigned", "ephemeral"], ids=str)
    def test_an_opt_out_built_in_code_is_refused(
        self, signing: Literal["unsigned", "ephemeral"]
    ) -> None:
        container = self._container(Environment.PRODUCTION)

        codec = CursorCodec(signing=signing)
        with pytest.raises(ConfigError, match=r"loom\.cursors\.E001"):
            codec.register_in(container)

    def test_without_a_registered_environment_the_process_environment_decides(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv(ENVIRONMENT_VARIABLE, raising=False)
        codec = CursorCodec(signing="unsigned")

        container = LoomContainer()
        with pytest.raises(ConfigError, match=r"'production'"):
            codec.register_in(container)

    def test_an_opt_out_whose_configuration_silences_the_check_registers(self) -> None:
        ctx = ConfigContext.from_dict(
            {
                "checks": {"silenced": [CURSOR_SIGNING_CHECK]},
                "stores": {"settings": {"cursors": {"signing": "ephemeral"}}},
            }
        )
        container = self._container(Environment.STAGING)
        codec = CursorCodec.from_context(ctx)

        codec.register_in(container)

        assert container.resolve(CursorCodec) is codec

    def test_the_disabled_codec_registers_in_a_deployed_environment(self) -> None:
        container = self._container(Environment.PRODUCTION)

        CursorCodec.disabled().register_in(container)

        assert container.resolve(CursorCodec) is CursorCodec.disabled()

    def test_an_opt_out_registers_outside_a_deployed_environment(self) -> None:
        container = self._container(Environment.DEVELOPMENT)

        CursorCodec(signing="unsigned").register_in(container)

        assert container.resolve(CursorCodec).signing == "unsigned"


class TestModes:
    def test_the_unsigned_mode_accepts_an_unsigned_token(self, unsigned: BoundCursorCodec) -> None:
        token = _b64(msgspec.json.encode({"b": _BACKEND, "k": [3], "id": 9}))

        assert unsigned.decode(token) == make(Cursor, backend=_BACKEND, keys=(3,), tie_breaker=9)

    @pytest.mark.parametrize("signing", ["unsigned", "ephemeral"], ids=str)
    def test_a_weakened_mode_warns_when_built(
        self, caplog: pytest.LogCaptureFixture, signing: Literal["unsigned", "ephemeral"]
    ) -> None:
        CursorCodec(signing=signing)

        assert CapturedLog(caplog).named(StoresEvent.CURSOR_SIGNING_WEAKENED) == [
            {StoresKey.CURSOR_SIGNING: signing}
        ]

    def test_the_ephemeral_mode_round_trips(self) -> None:
        ephemeral = BoundCursorCodec(signing="ephemeral")

        assert ephemeral.decode(ephemeral.encode()) == _POSITION

    def test_two_ephemeral_codecs_do_not_share_a_key(self) -> None:
        token = BoundCursorCodec(signing="ephemeral").encode()

        verifier = BoundCursorCodec(signing="ephemeral")
        with pytest.raises(UnsupportedQuery):
            verifier.decode(token)

    def test_a_short_key_is_refused(self) -> None:
        short_key = secrets.token_bytes(31)
        with pytest.raises(ConfigError, match="32 bytes"):
            BoundCursorCodec.signed(current=short_key)

    def test_a_signed_codec_needs_its_current_key(self) -> None:
        keys = {"old": _key()}
        with pytest.raises(ConfigError, match="current_key_id"):
            CursorCodec(signing="signed", keys=keys, current_key_id="new")

    def test_a_signed_codec_without_keys_is_refused(self) -> None:
        with pytest.raises(ConfigError, match=r"stores\.settings\.cursors\.signing: ephemeral"):
            CursorCodec(signing="signed")
