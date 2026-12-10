"""Tests for the stateless JWT verifier and its config (spec §3/§7.10)."""

from __future__ import annotations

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
from loom.http.auth.config import JwtAuthConfig, RestAuthConfig
from loom.http.auth.jwt import JwtAuthenticator
from loom.http.auth.keys import JwtAlgorithm
from loom.testing.jwt_auth import TEST_AUDIENCE, JwtTestAuth
from tests.helpers.extras import without_extra
from tests.unit.http.auth.doubles import Bearer, JwtGet
from tests.unit.http.doubles import ROLES_CLAIM, HmacConfig, SecretFile, SignToken

_EMAIL = "ada@example.com"

_REFUSAL_MESSAGE = "Authentication required: missing or invalid credentials."


class TestJwtConfigValidation:
    def test_config_parses_from_the_app_rest_auth_jwt_section(
        self, secret_file: SecretFile
    ) -> None:
        """The YAML section binds with the documented defaults (leeway 0)."""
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
        assert config.leeway_seconds == 0

    @pytest.mark.parametrize(
        ("section", "config_type"),
        [("app.rest.auth", RestAuthConfig), ("app.rest.auth.jwt", JwtAuthConfig)],
        ids=["auth", "jwt"],
    )
    def test_a_removed_exclude_paths_key_is_refused_at_startup(
        self,
        section: str,
        config_type: type[RestAuthConfig | JwtAuthConfig],
        secret_file: SecretFile,
    ) -> None:
        """An old YAML still naming ``exclude_paths`` fails rather than opening nothing."""
        ctx = ConfigContext.from_dict(
            {
                "app": {
                    "rest": {
                        "auth": {
                            "exclude_paths": ["/health"],
                            "jwt": {
                                "secret_path": secret_file(),
                                "algorithms": ["HS256"],
                                "exclude_paths": ["/health"],
                            },
                        }
                    }
                }
            }
        )

        with pytest.raises(ConfigError, match="exclude_paths"):
            ctx.section(section, config_type)

    @pytest.mark.parametrize(
        ("settings", "match"),
        [
            (
                {
                    "public_keys": {"k1": "-----BEGIN PUBLIC KEY-----"},
                    "algorithms": (JwtAlgorithm.HS256,),
                },
                "exactly one of 'secret', 'secret_path' or 'public_keys'",
            ),
            (
                {"algorithms": (JwtAlgorithm.HS256, "none")},
                "'none' JWT algorithm is always forbidden",
            ),
            ({"algorithms": ()}, "exactly one algorithm"),
            (
                {"algorithms": (JwtAlgorithm.RS256,)},
                "'RS256' needs 'public_keys', not 'secret_path'",
            ),
        ],
        ids=["two-key-sources", "none-among-others", "empty-allowlist", "rs-with-a-secret"],
    )
    def test_an_incoherent_secret_path_config_is_refused(
        self, settings: dict[str, Any], match: str, secret_file: SecretFile
    ) -> None:
        with pytest.raises(ConfigError, match=match):
            JwtAuthConfig(secret_path=secret_file(), **settings)

    @pytest.mark.parametrize(
        ("settings", "match"),
        [
            (
                {"algorithms": (JwtAlgorithm.HS256,)},
                "exactly one of 'secret', 'secret_path' or 'public_keys'",
            ),
            (
                {
                    "public_keys": {"k1": "-----BEGIN PUBLIC KEY-----"},
                    "algorithms": (JwtAlgorithm.HS256,),
                },
                "'HS256' needs 'secret', not 'public_keys'",
            ),
        ],
        ids=["no-key-source", "hs-with-public-keys"],
    )
    def test_a_config_without_a_fitting_key_source_is_refused(
        self, settings: dict[str, Any], match: str
    ) -> None:
        with pytest.raises(ConfigError, match=match):
            JwtAuthConfig(**settings)


class TestJwtRequestAuthentication:
    def test_valid_token_passes_and_publishes_the_identity(
        self, hmac_config: HmacConfig, jwt_get: JwtGet, sign: SignToken
    ) -> None:
        """A valid HS256 token reaches the route as an identity, not as raw claims."""
        response = jwt_get(hmac_config(), f"Bearer {sign()}")
        assert (response.status_code, response.json()["subject"]) == (200, "user-1")

    @pytest.mark.parametrize(
        ("verifying", "signing"),
        [
            ({}, {"expires_in": -3600}),
            ({}, {"key": "other-secret"}),
            ({"audience": TEST_AUDIENCE}, {"aud": "other-api"}),
            ({}, {"key": None, "algorithm": "none"}),
        ],
        ids=["expired", "bad-signature", "wrong-audience", "alg-none"],
    )
    def test_a_token_that_fails_verification_returns_401(
        self,
        verifying: dict[str, Any],
        signing: dict[str, Any],
        hmac_config: HmacConfig,
        jwt_get: JwtGet,
        sign: SignToken,
    ) -> None:
        response = jwt_get(hmac_config(**verifying), f"Bearer {sign(**signing)}")

        assert response.status_code == 401

    def test_matching_audience_passes(
        self, hmac_config: HmacConfig, jwt_get: JwtGet, sign: SignToken
    ) -> None:
        """When ``audience`` is configured, a matching ``aud`` claim is accepted."""
        response = jwt_get(hmac_config(audience=TEST_AUDIENCE), f"Bearer {sign(aud=TEST_AUDIENCE)}")
        assert response.status_code == 200

    def test_token_without_subject_returns_401(
        self, hmac_config: HmacConfig, jwt_get: JwtGet, jwt_auth: JwtTestAuth
    ) -> None:
        """A token with no ``sub`` carries no identity to bind or audit: rejected."""
        token = pyjwt.encode({"exp": int(time.time()) + 3600}, jwt_auth.secret, algorithm="HS256")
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
        response = jwt_get(hmac_config(), header_value)
        assert response.status_code == 401

    def test_401_body_uses_the_standard_error_shape(
        self, hmac_config: HmacConfig, jwt_get: JwtGet
    ) -> None:
        """The 401 body carries the framework error keys: code, message, trace_id."""
        response = jwt_get(hmac_config())
        assert {"code", "message", "trace_id"} <= set(response.json()["detail"])

    @pytest.mark.parametrize(
        "signing",
        [{"expires_in": -3600}, {"key": "other-secret"}],
        ids=["expired", "bad-signature"],
    )
    def test_401_message_does_not_leak_the_cryptographic_reason(
        self, signing: dict[str, Any], jwt_get: JwtGet, sign: SignToken, hmac_config: HmacConfig
    ) -> None:
        """Every verification failure shares one generic message (no oracle)."""
        response = jwt_get(hmac_config(), f"Bearer {sign(**signing)}")

        assert response.json()["detail"]["message"] == _REFUSAL_MESSAGE


class TestJwtConfigHidesTheSecret:
    @pytest.mark.parametrize(
        "shown",
        [
            repr,
            lambda config: msgspec.json.encode(config).decode(),
            lambda config: str(msgspec.to_builtins(config)),
        ],
        ids=["repr", "json", "builtins"],
    )
    def test_the_secret_path_form_never_holds_the_secret(
        self, shown: Callable[[JwtAuthConfig], str], hmac_config: HmacConfig, jwt_auth: JwtTestAuth
    ) -> None:
        """The released ``secret_path`` form keeps the value out of the struct entirely."""
        assert jwt_auth.secret not in shown(hmac_config())

    def test_the_loaded_key_holds_the_secret_out_of_its_repr(
        self, hmac_config: HmacConfig, jwt_auth: JwtTestAuth
    ) -> None:
        key = hmac_config().keyring().pick(None)

        assert (getattr(key, "material", None), jwt_auth.secret in repr(key)) == (
            jwt_auth.secret,
            False,
        )

    @pytest.mark.parametrize(
        "shown", [repr, lambda config: str(dump_config(config))], ids=["repr", "dump"]
    )
    def test_a_secret_in_the_config_is_masked(
        self, shown: Callable[[JwtAuthConfig], str], jwt_auth: JwtTestAuth
    ) -> None:
        config = JwtAuthConfig(secret=Secret(jwt_auth.secret), algorithms=(JwtAlgorithm.HS256,))

        assert jwt_auth.secret not in shown(config)

    @pytest.mark.parametrize("encode", [msgspec.json.encode, msgspec.to_builtins])
    def test_an_encoder_that_does_not_know_the_secret_refuses_it(
        self, encode: Callable[[object], object], jwt_auth: JwtTestAuth
    ) -> None:
        config = JwtAuthConfig(secret=Secret(jwt_auth.secret), algorithms=(JwtAlgorithm.HS256,))

        with pytest.raises(TypeError, match="type Secret is unsupported"):
            encode(config)

    def test_a_secret_given_as_plain_text_is_refused(self, jwt_auth: JwtTestAuth) -> None:
        with pytest.raises(TypeError, match="secret must be Secret"):
            JwtAuthConfig(secret=jwt_auth.secret, algorithms=(JwtAlgorithm.HS256,))  # type: ignore[arg-type]

    def test_an_unreadable_secret_path_chains_no_os_error(self, tmp_path: Path) -> None:
        """``from None`` matters: an ``OSError`` in a chained traceback would print the path."""
        config = JwtAuthConfig(
            secret_path=str(tmp_path / "absent.key"), algorithms=(JwtAlgorithm.HS256,)
        )

        with pytest.raises(ConfigError, match="FileNotFoundError") as caught:
            config.keyring()

        assert caught.value.__cause__ is None


class TestMissingPyjwtExtra:
    def test_missing_pyjwt_extra_fails_at_startup_with_hint(
        self, monkeypatch: pytest.MonkeyPatch, hmac_config: HmacConfig
    ) -> None:
        """Config present + pyjwt absent aborts startup with a 'loom-kernel[jwt]' hint."""
        config = hmac_config()
        without_extra(monkeypatch, ["jwt"], ())

        with pytest.raises(ImportError, match=r"loom-kernel\[jwt\]"):
            JwtAuthenticator(config)


class TestJwtClaimsProjection:
    async def test_the_subject_claim_becomes_the_identity_subject(
        self, hmac_config: HmacConfig, sign: SignToken, bearer: Bearer
    ) -> None:
        """``sub`` is the only claim the framework insists on: it is the caller."""
        identity = await JwtAuthenticator(hmac_config()).authenticate(bearer(sign(sub="user-7")))

        assert getattr(identity, "subject", None) == "user-7"

    async def test_the_mechanism_is_recorded_on_the_identity(
        self, hmac_config: HmacConfig, sign: SignToken, bearer: Bearer
    ) -> None:
        """The audit trail must state how the caller was authenticated."""
        identity = await JwtAuthenticator(hmac_config()).authenticate(bearer(sign()))

        assert getattr(identity, "mechanism", None) == "jwt"

    @pytest.mark.parametrize(
        ("value", "roles"),
        [
            (["a", "b"], ("a", "b")),
            ("a", ("a",)),
            (123, ()),
            (True, ()),
            ({"role": "a"}, ()),
            (["a", 7], ()),
            ([["a"]], ()),
            (None, ()),
            ([], ()),
        ],
        ids=[
            "list",
            "scalar",
            "int",
            "bool",
            "mapping",
            "mixed-list",
            "nested-list",
            "null",
            "empty",
        ],
    )
    async def test_the_roles_claim_becomes_the_identity_roles(
        self,
        value: Any,
        roles: tuple[str, ...],
        hmac_config: HmacConfig,
        sign: SignToken,
        bearer: Bearer,
    ) -> None:
        """Roles are read from the configured claim; a broken claim grants nothing at all."""
        authenticator = JwtAuthenticator(hmac_config(roles_claim=ROLES_CLAIM))

        identity = await authenticator.authenticate(bearer(sign(**{ROLES_CLAIM: value})))

        assert getattr(identity, "roles", None) == roles

    async def test_no_configured_roles_claim_yields_no_roles(
        self, hmac_config: HmacConfig, sign: SignToken, bearer: Bearer
    ) -> None:
        """Without a declared claim the mechanism binds no role, whatever the token says."""
        token = sign(**{ROLES_CLAIM: ["a"]})

        identity = await JwtAuthenticator(hmac_config()).authenticate(bearer(token))

        assert getattr(identity, "roles", None) == ()

    @pytest.mark.parametrize(
        ("verifying", "claims", "attributes"),
        [
            ({}, {"email": _EMAIL}, {"email": _EMAIL}),
            ({"audience": TEST_AUDIENCE}, {"aud": TEST_AUDIENCE}, {}),
            ({"roles_claim": ROLES_CLAIM}, {ROLES_CLAIM: "a"}, {}),
            ({}, {"seats": 3, "tags": ["x"], "email": _EMAIL}, {"email": _EMAIL}),
            (
                {},
                {
                    "loom:on_behalf_of": "mallory",
                    "attr_loom:on_behalf_of": "mallory",
                    "email": _EMAIL,
                },
                {"email": _EMAIL},
            ),
        ],
        ids=[
            "string-claim",
            "registered-claims",
            "roles-claim",
            "non-string-claims",
            "loom-claims",
        ],
    )
    async def test_only_string_custom_claims_become_identity_attributes(
        self,
        verifying: dict[str, Any],
        claims: dict[str, Any],
        attributes: dict[str, str],
        hmac_config: HmacConfig,
        sign: SignToken,
        bearer: Bearer,
    ) -> None:
        """Business claims travel as attributes; the token's own, the roles and ``loom:`` never."""
        authenticator = JwtAuthenticator(hmac_config(**verifying))

        identity = await authenticator.authenticate(bearer(sign(**claims)))

        assert dict(getattr(identity, "attributes", {"missing": "identity"})) == attributes

    @pytest.mark.parametrize(
        ("verifying", "provides_roles"),
        [({"roles_claim": ROLES_CLAIM}, True), ({}, False)],
        ids=["with-claim", "without-claim"],
    )
    def test_provides_roles_reflects_the_configured_claim(
        self, verifying: dict[str, Any], provides_roles: bool, hmac_config: HmacConfig
    ) -> None:
        """Startup gates rely on this flag to refuse role-based endpoints."""
        assert JwtAuthenticator(hmac_config(**verifying)).provides_roles is provides_roles
