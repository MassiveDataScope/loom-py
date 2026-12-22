"""Tests for ``JwtIssuer`` and its settings: the signing counterpart of ``JwtAuthenticator``."""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import replace
from datetime import timedelta
from typing import Any

import jwt as pyjwt
import msgspec
import pytest
from cryptography.hazmat.primitives.asymmetric import ec

from loom.core.config.convert import convert_config, dump_config
from loom.core.config.errors import ConfigError
from loom.core.errors import InternalError
from loom.core.identity.issuer import IssuedToken, TokenIssuer
from loom.core.log_names import LogField
from loom.core.model.redaction import Secret
from loom.http.auth._jwt import JwtAuthenticator
from loom.http.auth.config import ATTRIBUTE_CLAIM_PREFIX, JwtAuthConfig, JwtIssuerConfig
from loom.http.auth.issuer import JwtIssuer
from loom.http.auth.keys import JwtAlgorithm, JwtPublicKey
from loom.http.event import HttpEvent
from loom.testing.jwt_auth import TEST_AUDIENCE, TEST_ISSUER, JwtTestAuth
from tests.helpers.loggers import CapturedLog, install_subject_key, user_hash
from tests.unit.http.auth.doubles import (
    ADA,
    BROKEN_PEM,
    KID,
    Bearer,
    IssuerConfig,
    KeyMaterial,
    Verifier,
    unverified_claims,
)
from tests.unit.http.doubles import ROLES_CLAIM

_HS256_KEY = "k" * 32


class _RefusingJwt:
    """A pyjwt double whose signing fails the way a malformed key does."""

    def encode(self, *_: object, **__: object) -> str:
        raise ValueError("key bytes")


class TestForIssuer:
    def test_derives_the_public_key_and_shares_every_matching_value(
        self, issuer_config: IssuerConfig, ed25519: KeyMaterial
    ) -> None:
        config = JwtAuthConfig.for_issuer(issuer_config(ed25519.private_pem, typ="at+jwt"))

        assert (
            config.public_keys,
            config.algorithms,
            config.audience,
            config.issuer,
            config.roles_claim,
            config.accepted_types,
        ) == (
            {KID: JwtPublicKey(alg=JwtAlgorithm.EDDSA, pem=Secret(ed25519.public_pem))},
            (),
            TEST_AUDIENCE,
            TEST_ISSUER,
            ROLES_CLAIM,
            ("at+jwt",),
        )

    @pytest.mark.parametrize(
        ("key", "algorithm"),
        [(KeyMaterial.ed25519().private_pem, JwtAlgorithm.EDDSA), (_HS256_KEY, JwtAlgorithm.HS256)],
        ids=["ed25519", "hs256"],
    )
    async def test_verifies_what_the_issuer_mints(
        self, key: str, algorithm: JwtAlgorithm, issuer_config: IssuerConfig, bearer: Bearer
    ) -> None:
        issuing = issuer_config(key, algorithm, typ="at+jwt")
        verifier = JwtAuthenticator(JwtAuthConfig.for_issuer(issuing))

        recovered = await verifier.authenticate(bearer(JwtIssuer(issuing).issue(ADA).token))

        assert recovered == ADA

    def test_an_asymmetric_issuer_needs_a_kid(
        self, issuer_config: IssuerConfig, ed25519: KeyMaterial
    ) -> None:
        unnamed = issuer_config(ed25519.private_pem, kid=None)

        with pytest.raises(ConfigError, match="needs the issuer 'kid'"):
            JwtAuthConfig.for_issuer(unnamed)

    def test_previous_key_stays_published(
        self, issuer_config: IssuerConfig, ed25519: KeyMaterial
    ) -> None:
        previous = JwtPublicKey(
            alg=JwtAlgorithm.EDDSA, pem=Secret(KeyMaterial.ed25519().public_pem)
        )

        config = JwtAuthConfig.for_issuer(
            issuer_config(ed25519.private_pem, kid="2026-09"), previous_keys={"2026-08": previous}
        )

        assert config.public_keys == {
            "2026-09": JwtPublicKey(alg=JwtAlgorithm.EDDSA, pem=Secret(ed25519.public_pem)),
            "2026-08": previous,
        }

    @pytest.mark.parametrize(
        "shown",
        [repr, lambda config: msgspec.json.encode(dump_config(config)).decode()],
        ids=["repr", "json"],
    )
    def test_private_material_is_not_retained(
        self,
        shown: Callable[[JwtAuthConfig], str],
        issuer_config: IssuerConfig,
        ed25519: KeyMaterial,
    ) -> None:
        config = JwtAuthConfig.for_issuer(issuer_config(ed25519.private_pem))

        assert ed25519.private_pem.splitlines()[1] not in shown(config)

    def test_reusing_the_issuer_kid_is_refused(
        self, issuer_config: IssuerConfig, ed25519: KeyMaterial
    ) -> None:
        previous = {
            KID: JwtPublicKey(alg=JwtAlgorithm.EDDSA, pem=Secret(KeyMaterial.ed25519().public_pem))
        }
        issuer = issuer_config(ed25519.private_pem)

        with pytest.raises(ConfigError, match="reuses the issuer kid"):
            JwtAuthConfig.for_issuer(issuer, previous_keys=previous)

    def test_a_symmetric_issuer_shares_its_secret(
        self, issuer_config: IssuerConfig, jwt_auth: JwtTestAuth
    ) -> None:
        issuer = issuer_config(jwt_auth.secret, JwtAlgorithm.HS256)

        config = JwtAuthConfig.for_issuer(issuer)

        assert (config.secret is issuer.signing_key, config.algorithms) == (True, ("HS256",))

    def test_previous_keys_are_refused_for_a_symmetric_issuer(
        self, issuer_config: IssuerConfig, jwt_auth: JwtTestAuth
    ) -> None:
        previous = {
            "old": JwtPublicKey(
                alg=JwtAlgorithm.EDDSA, pem=Secret(KeyMaterial.ed25519().public_pem)
            )
        }
        issuer = issuer_config(jwt_auth.secret, JwtAlgorithm.HS256)

        with pytest.raises(ConfigError, match="asymmetric issuer only"):
            JwtAuthConfig.for_issuer(issuer, previous_keys=previous)


class TestJwtIssuer:
    def test_the_issuer_satisfies_the_protocol(self, issuer: JwtIssuer) -> None:
        port: TokenIssuer = issuer

        assert callable(port.issue)

    def test_issuing_returns_what_the_token_says(self, issuer: JwtIssuer) -> None:
        """`-> str` would force the login endpoint to decode what it just signed."""
        issued = issuer.issue(ADA)

        claims = unverified_claims(issued.token)
        assert (
            type(issued),
            claims["jti"] == issued.jti,
            claims["exp"] == int(issued.expires_at.timestamp()),
            claims["exp"] - claims["iat"],
        ) == (IssuedToken, True, True, 900)

    def test_a_per_call_ttl_shortens_the_token(self, issuer: JwtIssuer) -> None:
        claims = unverified_claims(issuer.issue(ADA, ttl=timedelta(seconds=60)).token)

        assert claims["exp"] - claims["iat"] == 60

    def test_issuing_is_a_security_event_naming_the_user_hash(
        self, caplog: pytest.LogCaptureFixture, issuer: JwtIssuer
    ) -> None:
        install_subject_key()

        issuer.issue(ADA)

        issued = CapturedLog(caplog).named(HttpEvent.TOKEN_ISSUED)
        assert issued == [{LogField.USER_HASH: user_hash(ADA.subject)}]

    def test_two_tokens_never_share_a_jti(self, issuer: JwtIssuer) -> None:
        first = issuer.issue(ADA)

        second = issuer.issue(ADA)

        assert first.jti != second.jti

    def test_the_issued_token_carries_its_kid_in_the_header(self, issuer: JwtIssuer) -> None:
        issued = issuer.issue(ADA)

        assert pyjwt.get_unverified_header(issued.token)["kid"] == KID

    def test_the_issuer_stamps_the_configured_type(self, issuer_config: IssuerConfig) -> None:
        token = (
            JwtIssuer(issuer_config(_HS256_KEY, JwtAlgorithm.HS256, typ="at+jwt")).issue(ADA).token
        )

        assert pyjwt.get_unverified_header(token)["typ"] == "at+jwt"

    async def test_the_authenticator_recovers_exactly_what_the_issuer_put_in(
        self, issuer: JwtIssuer, verifier: Verifier, ed25519: KeyMaterial, bearer: Bearer
    ) -> None:
        """Without this, the attributes projection can break and nobody notices."""
        token = issuer.issue(ADA).token

        recovered = await verifier({KID: ed25519.public_pem}).authenticate(bearer(token))

        assert recovered == ADA

    def test_a_signing_failure_logs_no_traceback(
        self, caplog: pytest.LogCaptureFixture, issuer: JwtIssuer
    ) -> None:
        """The traceback's frames hold the revealed key: only the error type is logged."""
        unencodable = replace(ADA, roles=(object(),))

        with caplog.at_level(logging.ERROR), pytest.raises(InternalError, match="issuing failed"):
            issuer.issue(unencodable)

        assert CapturedLog(caplog, "loom.http.auth.issuer").entries == [
            (HttpEvent.TOKEN_SIGNING_FAILED, logging.ERROR, {LogField.ERROR_TYPE: "TypeError"}, "")
        ]


class TestIssuerRefusesUnsafeIdentities:
    def test_an_attribute_named_like_a_registered_claim_cannot_overwrite_it(
        self, issuer: JwtIssuer
    ) -> None:
        """The namespace makes rejection unnecessary: it lands as attr_sub, harmless."""
        token = issuer.issue(replace(ADA, attributes={"sub": "someone-else"})).token

        claims = unverified_claims(token)

        assert (claims["sub"], claims[f"{ATTRIBUTE_CLAIM_PREFIX}sub"]) == (
            "ada@example.com",
            "someone-else",
        )

    def test_an_attribute_can_never_become_a_bare_claim(self, issuer: JwtIssuer) -> None:
        """The issuer cannot know the verifier's roles claim, so no attribute may
        land as a top-level name: prefixing makes the injection impossible."""
        claims = unverified_claims(issuer.issue(ADA).token)

        assert ("store" in claims, claims[f"{ATTRIBUTE_CLAIM_PREFIX}store"]) == (False, "madrid")

    @pytest.mark.parametrize(
        ("roles_claim", "roles"),
        [(ROLES_CLAIM, ("role_biz_sales",)), ("other_claim", ())],
        ids=["same-claim", "issuer-without-it"],
    )
    async def test_an_attribute_named_like_the_roles_claim_grants_nothing(
        self,
        roles_claim: str,
        roles: tuple[str, ...],
        issuer_config: IssuerConfig,
        ed25519: KeyMaterial,
        verifier: Verifier,
        bearer: Bearer,
    ) -> None:
        """The escalation this closes: issuer without a roles claim, verifier with one."""
        issuer = JwtIssuer(issuer_config(ed25519.private_pem, roles_claim=roles_claim))
        forged = replace(ADA, roles=("role_biz_sales",), attributes={ROLES_CLAIM: "role_admin"})
        token = issuer.issue(forged).token

        recovered = await verifier({KID: ed25519.public_pem}).authenticate(bearer(token))

        assert getattr(recovered, "roles", None) == roles

    @pytest.mark.parametrize(
        ("change", "error", "match"),
        [
            ({"roles": ()}, InternalError, "empty 'loom_sql_roles'"),
            ({"subject": ""}, ValueError, "no subject"),
            ({"attributes": {"store": ["madrid", "role_admin"]}}, ValueError, "string"),
            ({"attributes": {f"{ATTRIBUTE_CLAIM_PREFIX}store": "madrid"}}, ValueError, "attr_"),
        ],
        ids=["roleless", "anonymous", "non-string-attribute", "prefixed-attribute"],
    )
    def test_an_identity_the_token_cannot_carry_is_refused(
        self, change: dict[str, Any], error: type[Exception], match: str, issuer: JwtIssuer
    ) -> None:
        with pytest.raises(error, match=match):
            issuer.issue(replace(ADA, **change))

    def test_a_per_call_ttl_cannot_outlive_the_configured_one(self, issuer: JwtIssuer) -> None:
        """The configured ttl is the ceiling: no new field needed to bound it."""
        with pytest.raises(ValueError, match="ttl exceeds"):
            issuer.issue(ADA, ttl=timedelta(days=365))


class TestIssuerKeepsTheKeySecret:
    @pytest.mark.parametrize(
        "shown", [repr, lambda config: str(dump_config(config))], ids=["repr", "dump"]
    )
    @pytest.mark.parametrize(
        ("key", "algorithm"),
        [(KeyMaterial.ed25519().private_pem, JwtAlgorithm.EDDSA), (_HS256_KEY, JwtAlgorithm.HS256)],
        ids=["ed25519", "hs256"],
    )
    def test_the_config_never_shows_the_key(
        self,
        key: str,
        algorithm: str,
        shown: Callable[[JwtIssuerConfig], str],
        issuer_config: IssuerConfig,
    ) -> None:
        assert key not in shown(issuer_config(key, algorithm))

    @pytest.mark.parametrize("encode", [msgspec.json.encode, msgspec.to_builtins])
    def test_an_encoder_that_does_not_know_the_key_refuses_it(
        self, encode: Callable[[object], object], issuer_config: IssuerConfig, ed25519: KeyMaterial
    ) -> None:
        config = issuer_config(ed25519.private_pem)

        with pytest.raises(TypeError, match="type Secret is unsupported"):
            encode(config)

    def test_a_signing_key_given_as_plain_text_is_refused(
        self, issuer_config: IssuerConfig, ed25519: KeyMaterial
    ) -> None:
        with pytest.raises(TypeError, match="signing_key must be Secret"):
            issuer_config(ed25519.private_pem, signing_key=ed25519.private_pem)

    def test_the_issuer_holds_its_key_as_a_secret(self, issuer: JwtIssuer) -> None:
        assert "PRIVATE KEY" not in repr(vars(issuer))

    def test_the_signing_key_decodes_from_resolved_text(self, ed25519: KeyMaterial) -> None:
        """Bound from configuration, a placeholder resolves the key into a ``Secret``."""
        settings = {
            "signing_key": ed25519.private_pem,
            "algorithm": "EdDSA",
            "audience": TEST_AUDIENCE,
            "issuer": TEST_ISSUER,
            "roles_claim": ROLES_CLAIM,
        }

        config = convert_config(settings, JwtIssuerConfig, strict=False, environment=None)

        assert config.signing_key == Secret(ed25519.private_pem)


class TestJwtIssuerConfig:
    def test_symmetric_signing_takes_a_shared_secret(
        self, issuer_config: IssuerConfig, jwt_auth: JwtTestAuth
    ) -> None:
        assert issuer_config(jwt_auth.secret, JwtAlgorithm.HS256).algorithm == "HS256"

    @pytest.mark.parametrize(
        ("overrides", "match"),
        [
            ({"algorithm": "none"}, "'none' JWT algorithm is always forbidden"),
            ({"algorithm": "NONE"}, "'none' JWT algorithm is always forbidden"),
            ({"algorithm": " HS256"}, "algorithm"),
            ({"algorithm": "RS257"}, "algorithm"),
            ({"algorithm": "not-an-algorithm"}, "algorithm"),
            ({"algorithm": JwtAlgorithm.HS256}, "not a shared secret; HS256 needs the raw secret"),
            ({"algorithm": JwtAlgorithm.RS256}, r"is a OKP key; none of \['RS256'\]"),
            ({"audience": "  "}, "audience"),
            ({"issuer": "  "}, "issuer"),
            ({"roles_claim": None}, "roles_claim"),
            ({"roles_claim": "sub"}, "registered claim"),
            ({"roles_claim": "exp"}, "registered claim"),
            ({"roles_claim": "aud"}, "registered claim"),
            ({"roles_claim": "jti"}, "registered claim"),
            ({"ttl_seconds": 10**9}, "ttl_seconds"),
            ({"ttl_seconds": 0}, "ttl_seconds"),
            ({"ttl_seconds": -1}, "ttl_seconds"),
            ({"kid": "  "}, "kid"),
        ],
        ids=[
            "none",
            "none-upper",
            "padded-algorithm",
            "unknown-algorithm",
            "not-an-algorithm",
            "private-key-as-secret",
            "key-of-another-type",
            "blank-audience",
            "blank-issuer",
            "no-roles-claim",
            "roles-claim-sub",
            "roles-claim-exp",
            "roles-claim-aud",
            "roles-claim-jti",
            "ttl-above-ceiling",
            "ttl-zero",
            "ttl-negative",
            "blank-kid",
        ],
    )
    def test_a_setting_beside_a_valid_key_is_refused(
        self,
        overrides: dict[str, Any],
        match: str,
        issuer_config: IssuerConfig,
        ed25519: KeyMaterial,
    ) -> None:
        with pytest.raises(ConfigError, match=match):
            issuer_config(ed25519.private_pem, **overrides)

    @pytest.mark.parametrize(
        ("key", "algorithm", "match"),
        [
            (_HS256_KEY, JwtAlgorithm.EDDSA, "EdDSA needs a PEM private key"),
            (KeyMaterial.ed25519().public_pem, JwtAlgorithm.EDDSA, "EdDSA needs a PEM private key"),
            (
                KeyMaterial.ec(ec.SECP384R1()).private_pem,
                JwtAlgorithm.ES256,
                r"is a P-384 key; none of \['ES256'\]",
            ),
            (KeyMaterial.rsa(1024).private_pem, JwtAlgorithm.RS256, "1024-bit RSA"),
            ("short", "HS999", "algorithm"),
        ],
        ids=["shared-secret", "public-key", "curve-of-another-algorithm", "weak-rsa", "alg-first"],
    )
    def test_a_key_that_cannot_sign_with_its_algorithm_is_refused(
        self, key: str, algorithm: str, match: str, issuer_config: IssuerConfig
    ) -> None:
        with pytest.raises(ConfigError, match=match):
            issuer_config(key, algorithm)

    def test_a_key_that_does_not_parse_keeps_no_parser_error(
        self, issuer_config: IssuerConfig
    ) -> None:
        """A malformed PEM fails at construction, not at the first login, with nothing chained."""
        with pytest.raises(ConfigError, match="not an unencrypted PEM private key") as refused:
            issuer_config(BROKEN_PEM)

        assert (refused.value.__cause__, refused.value.__context__) == (None, None)

    def test_a_key_that_cannot_sign_keeps_no_signer_error(
        self, issuer_config: IssuerConfig, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(pyjwt, "encode", _RefusingJwt().encode)
        config = issuer_config(_HS256_KEY, JwtAlgorithm.HS256)

        with pytest.raises(ConfigError, match="cannot sign") as refused:
            JwtIssuer(config)

        assert (refused.value.__cause__, refused.value.__context__) == (None, None)

    def test_a_blank_secret_is_refused(self, issuer_config: IssuerConfig) -> None:
        with pytest.raises(ValueError, match="must not be empty"):
            issuer_config(" " * 40, JwtAlgorithm.HS256)

    def test_the_mandatory_fields_have_no_empty_default(self) -> None:
        with pytest.raises(TypeError, match="Missing required argument 'algorithm'"):
            JwtIssuerConfig(signing_key=Secret(_HS256_KEY))  # type: ignore[call-arg]
