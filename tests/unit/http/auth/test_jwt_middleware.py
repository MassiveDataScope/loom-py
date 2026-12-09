"""Tests for the native stateless ``JwtAuthMiddleware`` and its config (spec §3/§7.10)."""

from __future__ import annotations

import base64
import json
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import jwt as pyjwt
import msgspec
import pytest

from loom.core.config import ConfigContext
from loom.core.config.convert import dump_config
from loom.core.config.errors import ConfigError
from loom.core.model.redaction import Secret
from loom.http.auth.abc import RequestCredentials
from loom.http.auth.config import JwtAuthConfig
from loom.http.auth.jwt import JwtAuthenticator
from loom.http.auth.middleware import JwtAuthMiddleware
from tests.helpers.asgi import ok_app
from tests.helpers.extras import without_extra
from tests.unit.http.auth.doubles import HmacConfig, JwtGet
from tests.unit.http.doubles import HS256_SECRET, SecretFile, SignToken

_ROLES_CLAIM = "loom_roles"
_EMAIL = "ada@example.com"


def _unsigned_token(**claims: Any) -> str:
    """Craft an ``alg: none`` token by hand, since pyjwt refuses to."""

    def _b64(part: dict[str, Any]) -> str:
        return base64.urlsafe_b64encode(json.dumps(part).encode()).rstrip(b"=").decode()

    payload: dict[str, Any] = {"sub": "user-1", "exp": int(time.time()) + 3600}
    payload.update(claims)
    return f"{_b64({'alg': 'none', 'typ': 'JWT'})}.{_b64(payload)}."


class TestJwtConfigValidation:
    def test_config_parses_from_the_app_rest_auth_jwt_section(
        self, secret_file: SecretFile
    ) -> None:
        """The YAML section binds with the documented defaults (leeway 0, docs excluded)."""
        ctx = ConfigContext.from_dict(
            {
                "app": {
                    "rest": {
                        "auth": {"jwt": {"secret_path": secret_file(), "algorithms": ["HS256"]}}
                    }
                }
            }
        )
        config = ctx.section("app.rest.auth.jwt", JwtAuthConfig)
        assert (config.leeway_seconds, "/openapi.json" in config.exclude_paths) == (0, True)

    def test_config_fails_when_secret_and_public_keys_are_both_set(
        self, secret_file: SecretFile
    ) -> None:
        """Exactly one of ``secret_path``/``public_keys`` is allowed (fail-fast)."""
        with pytest.raises(ConfigError):
            JwtAuthConfig(
                secret_path=secret_file(),
                public_keys={"k1": "-----BEGIN PUBLIC KEY-----"},
                algorithms=("HS256",),
            )

    def test_config_fails_when_neither_secret_nor_public_keys_is_set(self) -> None:
        """A key source is mandatory: neither ``secret_path`` nor ``public_keys``."""
        with pytest.raises(ConfigError):
            JwtAuthConfig(algorithms=("HS256",))

    def test_config_fails_when_algorithms_is_empty(self, secret_file: SecretFile) -> None:
        """An empty ``algorithms`` allowlist is rejected fail-fast."""
        with pytest.raises(ConfigError):
            JwtAuthConfig(secret_path=secret_file(), algorithms=())

    def test_config_forbids_the_none_algorithm_even_alongside_others(
        self, secret_file: SecretFile
    ) -> None:
        """``none`` is always forbidden in the allowlist, even mixed with HS256."""
        with pytest.raises(ConfigError):
            JwtAuthConfig(secret_path=secret_file(), algorithms=("HS256", "none"))

    def test_config_fails_when_hs_algorithm_is_paired_with_public_keys(self) -> None:
        """HS* requires ``secret``: pairing it with ``public_keys`` is incoherent."""
        with pytest.raises(ConfigError):
            JwtAuthConfig(public_keys={"k1": "-----BEGIN PUBLIC KEY-----"}, algorithms=("HS256",))

    def test_config_fails_when_rs_algorithm_is_paired_with_secret(
        self, secret_file: SecretFile
    ) -> None:
        """RS*/ES* require ``public_keys``: pairing them with ``secret`` is incoherent."""
        with pytest.raises(ConfigError):
            JwtAuthConfig(secret_path=secret_file(), algorithms=("RS256",))


class TestJwtRequestAuthentication:
    def test_valid_token_passes_and_publishes_the_identity(
        self, hmac_config: HmacConfig, jwt_get: JwtGet, sign: SignToken
    ) -> None:
        """A valid HS256 token reaches the route as an identity, not as raw claims."""
        response = jwt_get(hmac_config(), f"Bearer {sign()}")
        assert (response.status_code, response.json()["subject"]) == (200, "user-1")

    def test_expired_token_returns_401(
        self, hmac_config: HmacConfig, jwt_get: JwtGet, sign: SignToken
    ) -> None:
        """An expired ``exp`` claim is rejected with 401."""
        response = jwt_get(hmac_config(), f"Bearer {sign(expires_in=-3600)}")
        assert response.status_code == 401

    def test_invalid_signature_returns_401(
        self, hmac_config: HmacConfig, jwt_get: JwtGet, sign: SignToken
    ) -> None:
        """A token signed with a different secret is rejected with 401."""
        response = jwt_get(hmac_config(), f"Bearer {sign('other-secret')}")
        assert response.status_code == 401

    def test_wrong_audience_returns_401(
        self, hmac_config: HmacConfig, jwt_get: JwtGet, sign: SignToken
    ) -> None:
        """When ``audience`` is configured, a mismatching ``aud`` claim is rejected."""
        response = jwt_get(hmac_config(audience="loom-api"), f"Bearer {sign(aud='other-api')}")
        assert response.status_code == 401

    def test_matching_audience_passes(
        self, hmac_config: HmacConfig, jwt_get: JwtGet, sign: SignToken
    ) -> None:
        """When ``audience`` is configured, a matching ``aud`` claim is accepted."""
        response = jwt_get(hmac_config(audience="loom-api"), f"Bearer {sign(aud='loom-api')}")
        assert response.status_code == 200

    def test_token_without_subject_returns_401(
        self, hmac_config: HmacConfig, jwt_get: JwtGet
    ) -> None:
        """A token with no ``sub`` carries no identity to bind or audit: rejected."""
        token = pyjwt.encode({"exp": int(time.time()) + 3600}, HS256_SECRET, algorithm="HS256")
        response = jwt_get(hmac_config(), f"Bearer {token}")
        assert response.status_code == 401

    def test_missing_authorization_header_returns_401(
        self, hmac_config: HmacConfig, jwt_get: JwtGet
    ) -> None:
        """No ``Authorization`` header means no access (fail-closed)."""
        response = jwt_get(hmac_config())
        assert response.status_code == 401

    @pytest.mark.parametrize(
        "header_value",
        ["Token abc", "Bearer", "bearer-xyz"],
        ids=["wrong-scheme", "bearer-without-token", "not-a-scheme"],
    )
    def test_malformed_authorization_header_returns_401(
        self, header_value: str, jwt_get: JwtGet, hmac_config: HmacConfig
    ) -> None:
        """A malformed ``Authorization`` header is rejected with 401."""
        response = jwt_get(hmac_config(), header_value, "/claims")
        assert response.status_code == 401

    def test_alg_none_token_is_rejected(self, hmac_config: HmacConfig, jwt_get: JwtGet) -> None:
        """An unsigned ``alg: none`` token is always rejected with 401."""
        response = jwt_get(hmac_config(), f"Bearer {_unsigned_token()}")
        assert response.status_code == 401

    def test_default_exclude_paths_bypass_authentication(
        self, jwt_get: JwtGet, hmac_config: HmacConfig
    ) -> None:
        """``exclude_paths`` defaults keep /docs reachable without a token."""
        response = jwt_get(hmac_config(), path="/docs")
        assert response.status_code == 200

    def test_401_body_uses_the_standard_error_shape(
        self, hmac_config: HmacConfig, jwt_get: JwtGet
    ) -> None:
        """The 401 body carries the framework error keys: code, message, trace_id."""
        response = jwt_get(hmac_config())
        assert {"code", "message", "trace_id"} <= set(response.json()["detail"])

    def test_401_message_does_not_leak_the_cryptographic_reason(
        self, jwt_get: JwtGet, sign: SignToken, hmac_config: HmacConfig
    ) -> None:
        """Expired and bad-signature failures share one generic message (no oracle)."""
        config = hmac_config()
        expired = jwt_get(config, f"Bearer {sign(expires_in=-3600)}").json()["detail"]["message"]
        bad_signature = jwt_get(config, f"Bearer {sign('other-secret')}").json()["detail"][
            "message"
        ]
        assert (expired == bad_signature, "signature" in expired.lower()) == (True, False)


class TestJwtConfigHidesTheSecret:
    def test_the_config_never_holds_the_shared_secret(self, hmac_config: HmacConfig) -> None:
        """The released ``secret_path`` form keeps the value out of the struct entirely."""
        config = hmac_config()

        assert HS256_SECRET not in repr(config)
        assert HS256_SECRET.encode() not in msgspec.json.encode(config)
        assert HS256_SECRET not in str(msgspec.to_builtins(config))
        key = config.keyring().pick(None)
        assert key is not None
        assert key.material == HS256_SECRET
        assert HS256_SECRET not in repr(key)

    def test_a_secret_in_the_config_is_shown_by_no_serializer(self) -> None:
        """``secret`` holds the value as a ``Secret``: a repr and a dump mask it, and an
        encoder that does not know the type refuses it instead of publishing it."""
        config = JwtAuthConfig(secret=Secret(HS256_SECRET), algorithms=("HS256",))

        assert HS256_SECRET not in repr(config)
        assert dump_config(config)["secret"] == "***"
        with pytest.raises(TypeError):
            msgspec.json.encode(config)
        with pytest.raises(TypeError):
            msgspec.to_builtins(config)

    def test_a_secret_given_as_plain_text_is_refused(self) -> None:
        with pytest.raises(TypeError, match="secret must be Secret"):
            JwtAuthConfig(secret=HS256_SECRET, algorithms=("HS256",))  # type: ignore[arg-type]

    def test_an_unreadable_secret_path_fails_without_naming_the_path(self, tmp_path: Path) -> None:
        """A missing secret file is a ConfigError whose message carries no filesystem detail.

        The path is the one thing an attacker probing config errors would want: it
        names where the signing material lives. ``from None`` also matters — an
        ``OSError`` in a chained traceback would print it anyway.
        """
        config = JwtAuthConfig(
            secret_path=str(tmp_path / "absent.key"),
            algorithms=("HS256",),
            roles_claim="roles",
        )

        with pytest.raises(ConfigError) as caught:
            config.keyring()

        assert "absent.key" not in str(caught.value)
        assert caught.value.__cause__ is None


class TestMissingPyjwtExtra:
    def test_missing_pyjwt_extra_fails_at_startup_with_hint(
        self, monkeypatch: pytest.MonkeyPatch, hmac_config: HmacConfig
    ) -> None:
        """Config present + pyjwt absent aborts startup with a 'loom-kernel[jwt]' hint."""
        config = hmac_config()
        jwt_modules = [name for name in sys.modules if name == "jwt" or name.startswith("jwt.")]
        without_extra(monkeypatch, ["jwt", *jwt_modules], ())
        with pytest.raises(ImportError, match=r"loom-kernel\[jwt\]"):
            JwtAuthMiddleware(ok_app, config=config)


class TestJwtClaimsProjection:
    async def test_the_subject_claim_becomes_the_identity_subject(
        self, hmac_config: HmacConfig, sign: SignToken, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        """``sub`` is the only claim the framework insists on: it is the caller."""
        identity = await JwtAuthenticator(hmac_config()).authenticate(bearer(sign(sub="user-7")))
        assert identity.subject == "user-7"

    async def test_the_mechanism_is_recorded_on_the_identity(
        self, hmac_config: HmacConfig, sign: SignToken, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        """The audit trail must state how the caller was authenticated."""
        identity = await JwtAuthenticator(hmac_config()).authenticate(bearer(sign()))
        assert identity.mechanism == "jwt"

    async def test_the_roles_claim_becomes_the_identity_roles(
        self, hmac_config: HmacConfig, sign: SignToken, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        """Roles are read from the configured claim, never from a fixed name."""
        config = hmac_config(roles_claim=_ROLES_CLAIM)
        identity = await JwtAuthenticator(config).authenticate(
            bearer(sign(**{_ROLES_CLAIM: ["a", "b"]}))
        )
        assert identity.roles == ("a", "b")

    async def test_a_scalar_roles_claim_is_the_one_role_form(
        self, hmac_config: HmacConfig, sign: SignToken, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        """A string claim is the single-role shape of the same contract."""
        config = hmac_config(roles_claim=_ROLES_CLAIM)
        identity = await JwtAuthenticator(config).authenticate(bearer(sign(**{_ROLES_CLAIM: "a"})))
        assert identity.roles == ("a",)

    @pytest.mark.parametrize(
        "value",
        [123, True, {"role": "a"}, ["a", 7], [["a"]], None, []],
        ids=["int", "bool", "mapping", "mixed-list", "nested-list", "null", "empty"],
    )
    async def test_a_malformed_roles_claim_grants_no_role_at_all(
        self,
        value: Any,
        hmac_config: HmacConfig,
        sign: SignToken,
        bearer: Callable[[str], RequestCredentials],
    ) -> None:
        """A broken claim is not a partially authorized caller: it grants nothing."""
        config = hmac_config(roles_claim=_ROLES_CLAIM)
        identity = await JwtAuthenticator(config).authenticate(
            bearer(sign(**{_ROLES_CLAIM: value}))
        )
        assert identity.roles == ()

    async def test_no_configured_roles_claim_yields_no_roles(
        self, hmac_config: HmacConfig, sign: SignToken, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        """Without a declared claim the mechanism binds no role, whatever the token says."""
        identity = await JwtAuthenticator(hmac_config()).authenticate(
            bearer(sign(**{_ROLES_CLAIM: ["a"]}))
        )
        assert identity.roles == ()

    async def test_string_custom_claims_become_identity_attributes(
        self, hmac_config: HmacConfig, sign: SignToken, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        """Business claims travel as attributes so policies never parse a token."""
        identity = await JwtAuthenticator(hmac_config()).authenticate(bearer(sign(email=_EMAIL)))
        assert identity.attribute("email") == _EMAIL

    async def test_registered_claims_never_become_attributes(
        self, hmac_config: HmacConfig, sign: SignToken, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        """``exp``/``iat``/``sub`` describe the token, not the caller."""
        identity = await JwtAuthenticator(hmac_config(audience="loom-api")).authenticate(
            bearer(sign(aud="loom-api"))
        )
        assert set(identity.attributes) == set()

    async def test_the_roles_claim_never_leaks_into_the_attributes(
        self, hmac_config: HmacConfig, sign: SignToken, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        """Roles have their own field; duplicating them invites divergent checks."""
        config = hmac_config(roles_claim=_ROLES_CLAIM)
        identity = await JwtAuthenticator(config).authenticate(bearer(sign(**{_ROLES_CLAIM: "a"})))
        assert _ROLES_CLAIM not in identity.attributes

    async def test_non_string_custom_claims_are_dropped(
        self, hmac_config: HmacConfig, sign: SignToken, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        """Only string-valued claims cross into the identity attributes."""
        identity = await JwtAuthenticator(hmac_config()).authenticate(
            bearer(sign(seats=3, tags=["x"], email="a@b.com"))
        )
        assert set(identity.attributes) == {"email"}

    async def test_a_token_cannot_carry_a_reserved_loom_attribute(
        self, hmac_config: HmacConfig, sign: SignToken, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        """A delegation is loom's to record: ``loom:`` claims never reach the identity."""
        claims = {
            "loom:on_behalf_of": "mallory",
            "attr_loom:on_behalf_of": "mallory",
            "email": _EMAIL,
        }
        identity = await JwtAuthenticator(hmac_config()).authenticate(bearer(sign(**claims)))
        assert set(identity.attributes) == {"email"}

    async def test_provides_roles_reflects_the_configured_claim(
        self, hmac_config: HmacConfig
    ) -> None:
        """Startup gates rely on this flag to refuse role-based endpoints."""
        with_roles = JwtAuthenticator(hmac_config(roles_claim=_ROLES_CLAIM)).provides_roles
        without_roles = JwtAuthenticator(hmac_config()).provides_roles
        assert (with_roles, without_roles) == (True, False)
