from __future__ import annotations

import base64
import secrets
from pathlib import Path
from typing import Literal

import pytest
import yaml

from loom.connections.resolvers import with_built_in_resolvers
from loom.core.config import ConfigContext, ConfigError
from loom.core.errors import SecretNotGranted, UnsupportedQuery
from loom.core.model.redaction import ClosedSecret, Secret
from loom.core.stores.repository import (
    Cursor,
    CursorCodec,
    CursorConfig,
    PaginationMode,
    QuerySpec,
)
from loom.testing import make

_QUERY = make(QuerySpec, pagination=PaginationMode.CURSOR)
_POSITION = Cursor(backend="sqlalchemy", keys=(), tie_breaker=1)


def _key_text(size: int = 32) -> str:
    """A key as ``openssl rand -base64`` writes one."""
    return base64.b64encode(secrets.token_bytes(size)).decode()


def _round_trip(issuer: CursorCodec, verifier: CursorCodec) -> Cursor:
    token = issuer.encode(_POSITION, model="Invoice", query=_QUERY, scope="")
    return verifier.decode(
        token,
        backend="sqlalchemy",
        model="Invoice",
        query=_QUERY,
        scope="",
        columns={"id": int},
        primary_key=("id",),
    )


def _signed(secret: str) -> CursorCodec:
    return CursorCodec.from_config(CursorConfig(current_key_id="k1", keys={"k1": Secret(secret)}))


class TestDefaultMode:
    def test_without_keys_the_default_fails_and_names_the_opt_out(self) -> None:
        with pytest.raises(ConfigError, match=r"stores\.settings\.cursors\.signing: ephemeral"):
            CursorCodec.from_config(CursorConfig())

    def test_the_default_signs_and_refuses_an_unsigned_token(self) -> None:
        codec = _signed(_key_text())
        unsigned = CursorCodec(signing="unsigned")

        with pytest.raises(UnsupportedQuery):
            _round_trip(unsigned, codec)


class TestSection:
    @pytest.mark.parametrize(
        "section",
        [
            {"signing": "sigend"},
            {"signing": "disabled"},
            {"singing": "ephemeral"},
            {"keys": {"k1": {}}},
        ],
        ids=["unknown-mode", "disabled-mode", "unknown-field", "sourceless-key"],
    )
    def test_an_invalid_section_fails_startup(self, section: dict[str, object]) -> None:
        ctx = ConfigContext.from_dict({"stores": {"settings": {"cursors": section}}})

        with pytest.raises(ConfigError, match=r"stores\.settings\.cursors"):
            CursorCodec.from_context(ctx)

    def test_an_absent_section_builds_the_disabled_codec(self) -> None:
        ctx = ConfigContext.from_dict({"stores": {"default": {"backend": "sqlalchemy"}}})

        assert CursorCodec.from_context(ctx) is CursorCodec.disabled()

    def test_an_empty_section_is_the_signed_default_and_needs_keys(self) -> None:
        ctx = ConfigContext.from_dict({"stores": {"settings": {"cursors": {}}}})

        with pytest.raises(ConfigError, match=r"stores\.settings\.cursors\.signing: ephemeral"):
            CursorCodec.from_context(ctx)


class TestKeySecrets:
    def test_a_key_read_from_its_secret_signs(self) -> None:
        secret = _key_text()

        assert _round_trip(_signed(secret), _signed(f"{secret}\n")) == _POSITION

    def test_a_short_key_fails_without_echoing_it(self) -> None:
        secret = _key_text(31)

        with pytest.raises(ConfigError, match="32 bytes") as excinfo:
            _signed(secret)

        assert secret not in str(excinfo.value)

    @pytest.mark.parametrize(
        "secret",
        [
            "a long passphrase is text, not random bytes in base64",
            base64.urlsafe_b64encode(b"\xfb" * 48).decode(),
            base64.b64encode(secrets.token_bytes(32)).decode().rstrip("="),
        ],
        ids=["text", "urlsafe-alphabet", "unpadded"],
    )
    def test_a_key_that_is_not_standard_base64_fails_without_echoing_it(self, secret: str) -> None:
        with pytest.raises(ConfigError, match="base64") as excinfo:
            _signed(secret)

        assert secret not in str(excinfo.value)

    def test_a_key_the_service_does_not_open_names_the_key_and_its_secret(self) -> None:
        config = CursorConfig(current_key_id="k1", keys={"k1": ClosedSecret("cursor_k1")})

        expected = r"stores\.settings\.cursors\.keys\.k1 holds secret 'cursor_k1'"
        with pytest.raises(SecretNotGranted, match=expected):
            CursorCodec.from_config(config)

    def test_a_key_is_read_by_its_name_from_the_configuration(self, tmp_path: Path) -> None:
        secret = _key_text()
        written = tmp_path / "app.yaml"
        written.write_text(
            yaml.safe_dump(
                {
                    "secrets": {"cursor_k1": {"value": secret}},
                    "stores": {
                        "settings": {
                            "cursors": {
                                "current_key_id": "k1",
                                "keys": {"k1": "${secrets:cursor_k1}"},
                            }
                        }
                    },
                }
            ),
            encoding="utf-8",
        )
        ctx = ConfigContext.from_yaml(str(written), resolvers=with_built_in_resolvers())

        assert _round_trip(CursorCodec.from_context(ctx), _signed(secret)) == _POSITION

    def test_the_current_key_must_be_configured(self) -> None:
        config = CursorConfig(current_key_id="k2", keys={"k1": Secret(_key_text())})

        with pytest.raises(ConfigError, match="current_key_id"):
            CursorCodec.from_config(config)

    def test_a_key_id_outside_the_token_alphabet_is_refused(self) -> None:
        config = CursorConfig(current_key_id="k 1", keys={"k 1": Secret(_key_text())})

        with pytest.raises(ConfigError, match="key id"):
            CursorCodec.from_config(config)


class TestOptOuts:
    @pytest.mark.parametrize(
        "signing",
        [
            pytest.param("ephemeral", id="ephemeral_needs_no_key_and_warns"),
            pytest.param("unsigned", id="unsigned_needs_no_key_and_warns"),
        ],
    )
    def test_an_opt_out_needs_no_key_and_warns(
        self, signing: Literal["ephemeral", "unsigned"], caplog: pytest.LogCaptureFixture
    ) -> None:
        codec = CursorCodec.from_config(CursorConfig(signing=signing))

        assert _round_trip(codec, codec) == _POSITION
        assert any(record.levelname == "WARNING" for record in caplog.records)

    def test_an_opt_out_does_not_read_the_configured_keys(self) -> None:
        config = CursorConfig(signing="ephemeral", keys={"k1": ClosedSecret("cursor_k1")})

        codec = CursorCodec.from_config(config)

        assert _round_trip(codec, codec) == _POSITION
