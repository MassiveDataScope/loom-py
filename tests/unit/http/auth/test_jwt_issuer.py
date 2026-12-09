"""Tests for ``JwtIssuer``: the signing counterpart of ``JwtAuthenticator``."""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import replace
from datetime import timedelta

import jwt as pyjwt
import msgspec
import pytest
from cryptography.hazmat.primitives.asymmetric import ec

from loom.core.config.convert import convert_config, dump_config
from loom.core.config.errors import ConfigError
from loom.core.errors import InternalError
from loom.core.identity import Identity
from loom.core.identity.issuer import IssuedToken, TokenIssuer
from loom.core.log_names import LogField
from loom.core.model.redaction import Secret
from loom.http.auth.abc import RequestCredentials
from loom.http.auth.config import (
    ATTRIBUTE_CLAIM_PREFIX,
    JwtAuthConfig,
    JwtIssuerConfig,
    JwtPublicKey,
)
from loom.http.auth.issuer import JwtIssuer
from loom.http.auth.jwt import JwtAuthenticator
from loom.http.event import HttpEvent
from loom.testing import make
from loom.testing.jwt_auth import TEST_AUDIENCE, TEST_ISSUER, JwtTestAuth
from tests.helpers.loggers import CapturedLog, install_subject_key, user_hash
from tests.unit.http.auth.doubles import (
    KID,
    IssuerConfig,
    KeyMaterial,
)
from tests.unit.http.doubles import ROLES_CLAIM

_BROKEN_PEM = "-----BEGIN PRIVATE KEY-----\nnot base64 at all\n-----END PRIVATE KEY-----"


_ADA = make(
    Identity,
    subject="ada@example.com",
    roles=("role_biz_sales", "role_biz_market"),
    attributes={"store": "madrid"},
    mechanism="jwt",
)


class TestForIssuer:
    def test_derives_the_public_key_and_shares_every_matching_value(
        self, issuer_config: IssuerConfig
    ) -> None:
        key = KeyMaterial.ed25519()
        private, public = key.private_pem, key.public_pem
        issuer = issuer_config(private, typ="at+jwt")
        config = JwtAuthConfig.for_issuer(issuer)
        assert config.public_keys == {KID: JwtPublicKey(alg="EdDSA", pem=public)}
        assert config.algorithms == ()
        assert (config.audience, config.issuer, config.roles_claim) == (
            TEST_AUDIENCE,
            TEST_ISSUER,
            ROLES_CLAIM,
        )
        assert config.accepted_types == ("at+jwt",)

    async def test_verifies_what_the_issuer_mints(
        self, issuer_config: IssuerConfig, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        private = KeyMaterial.ed25519().private_pem
        issuing = issuer_config(private, typ="at+jwt")
        issued = JwtIssuer(issuing).issue(_ADA)
        verifier = JwtAuthenticator(JwtAuthConfig.for_issuer(issuing))
        recovered = await verifier.authenticate(bearer(issued.token))
        assert recovered is not None
        assert recovered.subject == "ada@example.com"

    def test_an_asymmetric_issuer_needs_a_kid(self, issuer_config: IssuerConfig) -> None:
        private = KeyMaterial.ed25519().private_pem
        unnamed = issuer_config(private, kid=None)
        with pytest.raises(ConfigError, match="kid"):
            JwtAuthConfig.for_issuer(unnamed)

    def test_previous_key_stays_published(self, issuer_config: IssuerConfig) -> None:
        key = KeyMaterial.ed25519()
        private, public = key.private_pem, key.public_pem
        previous_public = KeyMaterial.ed25519().public_pem
        issuer = issuer_config(private, kid="2026-09")
        previous = JwtPublicKey(alg="EdDSA", pem=previous_public)
        config = JwtAuthConfig.for_issuer(issuer, previous_keys={"2026-08": previous})
        assert config.public_keys == {
            "2026-09": JwtPublicKey(alg="EdDSA", pem=public),
            "2026-08": previous,
        }

    def test_private_material_is_not_retained(self, issuer_config: IssuerConfig) -> None:
        private = KeyMaterial.ed25519().private_pem
        config = JwtAuthConfig.for_issuer(issuer_config(private))
        private_body = private.splitlines()[1]
        assert private_body not in repr(config)
        assert private_body.encode() not in msgspec.json.encode(config)

    def test_an_unparseable_key_keeps_no_parser_error(self) -> None:
        from loom.http.auth.keys import derived_public_key  # noqa: PLC0415

        with pytest.raises(ConfigError, match="not an unencrypted PEM private key") as excinfo:
            derived_public_key(_BROKEN_PEM)
        assert excinfo.value.__cause__ is None
        assert excinfo.value.__context__ is None

    def test_reusing_the_issuer_kid_is_refused(self, issuer_config: IssuerConfig) -> None:
        private = KeyMaterial.ed25519().private_pem
        other_public = KeyMaterial.ed25519().public_pem
        issuer = issuer_config(private)
        previous = {KID: JwtPublicKey(alg="EdDSA", pem=other_public)}
        with pytest.raises(ConfigError, match="reuses the issuer kid"):
            JwtAuthConfig.for_issuer(issuer, previous_keys=previous)

    def test_a_symmetric_issuer_shares_its_secret(
        self, issuer_config: IssuerConfig, jwt_auth: JwtTestAuth
    ) -> None:
        issuer = issuer_config(jwt_auth.secret, algorithm="HS256")
        config = JwtAuthConfig.for_issuer(issuer)
        assert config.secret is issuer.signing_key
        assert config.algorithms == ("HS256",)

    def test_previous_keys_are_refused_for_a_symmetric_issuer(
        self, issuer_config: IssuerConfig, jwt_auth: JwtTestAuth
    ) -> None:
        previous_public = KeyMaterial.ed25519().public_pem
        issuer = issuer_config(jwt_auth.secret, algorithm="HS256")
        previous = {"old": JwtPublicKey(alg="EdDSA", pem=previous_public)}
        with pytest.raises(ConfigError, match="asymmetric issuer only"):
            JwtAuthConfig.for_issuer(issuer, previous_keys=previous)


class TestIssuerContract:
    def test_the_issuer_satisfies_the_protocol(self, issuer_config: IssuerConfig) -> None:
        private = KeyMaterial.ed25519().private_pem

        issuer: TokenIssuer = JwtIssuer(issuer_config(private))

        assert callable(issuer.issue)

    def test_issuing_returns_the_metadata_the_caller_would_otherwise_decode(
        self, issuer_config: IssuerConfig
    ) -> None:
        """`-> str` would force the login endpoint to decode what it just signed."""
        private = KeyMaterial.ed25519().private_pem
        before = time.time()

        issued = JwtIssuer(issuer_config(private)).issue(_ADA)

        assert isinstance(issued, IssuedToken)
        assert issued.token.count(".") == 2
        assert issued.jti
        assert before + 900 <= issued.expires_at.timestamp() <= time.time() + 900

    def test_issuing_is_a_security_event_naming_the_user_hash(
        self, caplog: pytest.LogCaptureFixture, issuer_config: IssuerConfig
    ) -> None:
        install_subject_key()
        private = KeyMaterial.ed25519().private_pem
        identity = _ADA

        JwtIssuer(issuer_config(private)).issue(identity)

        issued = CapturedLog(caplog).named(HttpEvent.TOKEN_ISSUED)
        assert issued == [{LogField.USER_HASH: user_hash(identity.subject)}]

    def test_two_tokens_never_share_a_jti(self, issuer_config: IssuerConfig) -> None:
        private = KeyMaterial.ed25519().private_pem
        issuer = JwtIssuer(issuer_config(private))

        first = issuer.issue(_ADA)
        second = issuer.issue(_ADA)

        assert first.jti != second.jti


class TestIssuerRoundTrip:
    async def test_the_authenticator_recovers_exactly_what_the_issuer_put_in(
        self, issuer_config: IssuerConfig, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        """Without this, the attributes projection can break and nobody notices."""
        key = KeyMaterial.ed25519()
        private, public = key.private_pem, key.public_pem
        issued = JwtIssuer(issuer_config(private)).issue(_ADA)
        authenticator = JwtAuthenticator(
            JwtAuthConfig(
                public_keys={KID: public},
                algorithms=("EdDSA",),
                audience=TEST_AUDIENCE,
                issuer=TEST_ISSUER,
                roles_claim=ROLES_CLAIM,
            )
        )

        recovered = await authenticator.authenticate(bearer(issued.token))

        assert recovered is not None
        assert recovered.subject == "ada@example.com"
        assert recovered.roles == ("role_biz_sales", "role_biz_market")
        assert recovered.attributes["store"] == "madrid"


class TestIssuerHidesKeyMaterial:
    def test_the_config_never_shows_key_material(self, issuer_config: IssuerConfig) -> None:
        """The key is a ``Secret``: a repr and a dump mask it, and an encoder that
        does not know the type refuses it instead of publishing it."""
        private = KeyMaterial.ed25519().private_pem

        config = issuer_config(private)

        assert "PRIVATE KEY" not in repr(config)
        assert dump_config(config)["signing_key"] == "***"
        with pytest.raises(TypeError):
            msgspec.json.encode(config)
        with pytest.raises(TypeError):
            msgspec.to_builtins(config)

    def test_a_signing_key_given_as_plain_text_is_refused(
        self, issuer_config: IssuerConfig
    ) -> None:
        private = KeyMaterial.ed25519().private_pem
        with pytest.raises(TypeError, match="signing_key must be Secret"):
            issuer_config(private, signing_key=private)


class TestIssuerRefusesUnsafeIdentities:
    def test_an_attribute_named_like_a_registered_claim_cannot_overwrite_it(
        self, issuer_config: IssuerConfig
    ) -> None:
        """The namespace makes rejection unnecessary: it lands as attr_sub, harmless."""
        private = KeyMaterial.ed25519().private_pem
        issuer = JwtIssuer(issuer_config(private))

        issued = issuer.issue(replace(_ADA, attributes={"sub": "someone-else"}))
        claims = pyjwt.decode(
            issued.token, options={"verify_signature": False}, audience=TEST_AUDIENCE
        )

        assert claims["sub"] == "ada@example.com"
        assert claims[f"{ATTRIBUTE_CLAIM_PREFIX}sub"] == "someone-else"

    async def test_an_attribute_named_like_the_roles_claim_grants_nothing(
        self, issuer_config: IssuerConfig, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        key = KeyMaterial.ed25519()
        private, public = key.private_pem, key.public_pem
        issued = JwtIssuer(issuer_config(private)).issue(
            replace(
                _ADA, roles=("role_biz_sales",), attributes={ROLES_CLAIM: "role_data_developer"}
            )
        )
        authenticator = JwtAuthenticator(
            JwtAuthConfig(
                public_keys={KID: public},
                algorithms=("EdDSA",),
                audience=TEST_AUDIENCE,
                issuer=TEST_ISSUER,
                roles_claim=ROLES_CLAIM,
            )
        )

        recovered = await authenticator.authenticate(bearer(issued.token))

        assert recovered is not None
        assert recovered.roles == ("role_biz_sales",)

    def test_an_identity_without_roles_is_a_translation_bug_not_a_caller(
        self, issuer_config: IssuerConfig
    ) -> None:
        private = KeyMaterial.ed25519().private_pem
        issuer = JwtIssuer(issuer_config(private))

        roleless = replace(_ADA, roles=())

        with pytest.raises(InternalError, match="roles"):
            issuer.issue(roleless)

    def test_an_anonymous_identity_is_rejected(self, issuer_config: IssuerConfig) -> None:
        private = KeyMaterial.ed25519().private_pem
        issuer = JwtIssuer(issuer_config(private))

        anonymous = replace(_ADA, subject="")

        with pytest.raises(ValueError, match="subject"):
            issuer.issue(anonymous)

    def test_a_per_call_ttl_cannot_outlive_the_configured_one(
        self, issuer_config: IssuerConfig
    ) -> None:
        """The configured ttl is the ceiling: no new field needed to bound it."""
        private = KeyMaterial.ed25519().private_pem
        issuer = JwtIssuer(issuer_config(private, ttl_seconds=900))

        shorter = issuer.issue(_ADA, ttl=timedelta(seconds=60))
        assert shorter.expires_at.timestamp() <= time.time() + 60 + 1

        identity = _ADA
        a_year = timedelta(days=365)

        with pytest.raises(ValueError, match="ttl"):
            issuer.issue(identity, ttl=a_year)


class TestIssuerSigningConfiguration:
    def test_symmetric_signing_takes_a_shared_secret(
        self, issuer_config: IssuerConfig, jwt_auth: JwtTestAuth
    ) -> None:
        config = issuer_config(jwt_auth.secret, algorithm="HS256")

        assert config.algorithm == "HS256"

    @pytest.mark.parametrize("algorithm", ["none", "NONE"])
    def test_the_none_algorithm_is_always_forbidden(
        self, algorithm: str, issuer_config: IssuerConfig
    ) -> None:
        private = KeyMaterial.ed25519().private_pem
        with pytest.raises(ConfigError):
            issuer_config(private, algorithm=algorithm)

    def test_a_private_key_cannot_sign_with_a_symmetric_algorithm(
        self, issuer_config: IssuerConfig
    ) -> None:
        private = KeyMaterial.ed25519().private_pem
        with pytest.raises(ConfigError, match="not a shared secret; HS256 needs the raw secret"):
            issuer_config(private, algorithm="HS256")

    def test_a_shared_secret_cannot_sign_with_an_asymmetric_algorithm(
        self, issuer_config: IssuerConfig, jwt_auth: JwtTestAuth
    ) -> None:
        with pytest.raises(ConfigError, match="EdDSA needs a PEM private key"):
            issuer_config(jwt_auth.secret, algorithm="EdDSA")

    def test_a_public_key_cannot_sign(self, issuer_config: IssuerConfig) -> None:
        public = KeyMaterial.ed25519().public_pem
        with pytest.raises(ConfigError, match="EdDSA needs a PEM private key"):
            issuer_config(public)

    def test_the_signing_key_decodes_from_resolved_text(self) -> None:
        """Bound from configuration, a placeholder resolves the key into a ``Secret``."""
        private = KeyMaterial.ed25519().private_pem
        config = convert_config(
            {
                "signing_key": private,
                "algorithm": "EdDSA",
                "audience": TEST_AUDIENCE,
                "issuer": TEST_ISSUER,
                "roles_claim": ROLES_CLAIM,
            },
            JwtIssuerConfig,
            strict=False,
        )
        assert isinstance(config.signing_key, Secret)
        assert config.signing_key.reveal() == private

    @pytest.mark.parametrize("field", ["audience", "issuer"])
    def test_audience_and_issuer_are_mandatory_when_issuing(
        self, field: str, issuer_config: IssuerConfig
    ) -> None:
        private = KeyMaterial.ed25519().private_pem
        with pytest.raises(ConfigError, match=field):
            issuer_config(private, **{field: "  "})


class TestIssuerKeyRotation:
    async def test_a_token_signed_with_the_previous_key_still_verifies(
        self, issuer_config: IssuerConfig, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        """Rotation without an overlap window cuts every live session."""
        old_key = KeyMaterial.ed25519()
        old_private, old_public = old_key.private_pem, old_key.public_pem
        new_key = KeyMaterial.ed25519()
        new_private, new_public = new_key.private_pem, new_key.public_pem
        old_token = JwtIssuer(issuer_config(old_private, kid="2026-07")).issue(_ADA)
        new_token = JwtIssuer(issuer_config(new_private, kid="2026-08")).issue(_ADA)
        authenticator = JwtAuthenticator(
            JwtAuthConfig(
                public_keys={"2026-07": old_public, "2026-08": new_public},
                algorithms=("EdDSA",),
                audience=TEST_AUDIENCE,
                issuer=TEST_ISSUER,
                roles_claim=ROLES_CLAIM,
            )
        )

        assert await authenticator.authenticate(bearer(old_token.token)) is not None
        assert await authenticator.authenticate(bearer(new_token.token)) is not None

    async def test_a_rotation_can_change_the_key_type(
        self, issuer_config: IssuerConfig, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        """Each key names its algorithm, so RSA and EdDSA keys overlap under two kids."""
        rsa_key = KeyMaterial.rsa()
        rsa_private, rsa_public = rsa_key.private_pem, rsa_key.public_pem
        ed_key = KeyMaterial.ed25519()
        ed_private, ed_public = ed_key.private_pem, ed_key.public_pem
        rsa_token = JwtIssuer(issuer_config(rsa_private, algorithm="RS256", kid="rsa")).issue(_ADA)
        ed_token = JwtIssuer(issuer_config(ed_private, kid="ed")).issue(_ADA)
        authenticator = JwtAuthenticator(
            JwtAuthConfig(
                public_keys={
                    "rsa": JwtPublicKey(alg="RS256", pem=rsa_public),
                    "ed": JwtPublicKey(alg="EdDSA", pem=ed_public),
                },
                audience=TEST_AUDIENCE,
                issuer=TEST_ISSUER,
                roles_claim=ROLES_CLAIM,
            )
        )

        assert await authenticator.authenticate(bearer(rsa_token.token)) is not None
        assert await authenticator.authenticate(bearer(ed_token.token)) is not None

    async def test_a_key_verifies_only_its_own_algorithm(
        self, issuer_config: IssuerConfig, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        """RFC 8725 section 3.1: a PS256 token is refused by a key published for RS256."""
        rsa_key = KeyMaterial.rsa()
        rsa_private, rsa_public = rsa_key.private_pem, rsa_key.public_pem
        ps_token = JwtIssuer(issuer_config(rsa_private, algorithm="PS256", kid="rsa")).issue(_ADA)
        authenticator = JwtAuthenticator(
            JwtAuthConfig(
                public_keys={"rsa": JwtPublicKey(alg="RS256", pem=rsa_public)},
                audience=TEST_AUDIENCE,
                issuer=TEST_ISSUER,
                roles_claim=ROLES_CLAIM,
            )
        )

        assert await authenticator.authenticate(bearer(ps_token.token)) is None

    async def test_an_unknown_kid_is_rejected_without_trying_every_key(
        self, issuer_config: IssuerConfig, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        """Try-all-keys would break the algorithm-to-key-family binding."""
        private = KeyMaterial.ed25519().private_pem
        other_public = KeyMaterial.ed25519().public_pem
        token = JwtIssuer(issuer_config(private, kid="unregistered")).issue(_ADA)
        authenticator = JwtAuthenticator(
            JwtAuthConfig(
                public_keys={"2026-08": other_public},
                algorithms=("EdDSA",),
                audience=TEST_AUDIENCE,
                issuer=TEST_ISSUER,
                roles_claim=ROLES_CLAIM,
            )
        )

        assert await authenticator.authenticate(bearer(token.token)) is None

    def test_the_issued_token_carries_its_kid_in_the_header(
        self, issuer_config: IssuerConfig
    ) -> None:
        private = KeyMaterial.ed25519().private_pem

        issued = JwtIssuer(issuer_config(private)).issue(_ADA)

        assert pyjwt.get_unverified_header(issued.token)["kid"] == KID


class TestIssuerAttributeClaims:
    def test_an_attribute_can_never_become_a_bare_claim(self, issuer_config: IssuerConfig) -> None:
        """The issuer cannot know the verifier's roles claim, so no attribute may
        land as a top-level name: prefixing makes the injection impossible."""
        private = KeyMaterial.ed25519().private_pem
        issued = JwtIssuer(issuer_config(private)).issue(
            replace(_ADA, attributes={"store": "madrid"})
        )

        claims = pyjwt.decode(
            issued.token, options={"verify_signature": False}, audience=TEST_AUDIENCE
        )

        assert "store" not in claims
        assert claims[f"{ATTRIBUTE_CLAIM_PREFIX}store"] == "madrid"

    async def test_a_roles_claim_cannot_be_forged_through_attributes(
        self, issuer_config: IssuerConfig, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        """The escalation this closes: issuer without a roles claim, verifier with one."""
        key = KeyMaterial.ed25519()
        private, public = key.private_pem, key.public_pem
        issuer = JwtIssuer(issuer_config(private, roles_claim="other_claim"))
        issued = issuer.issue(replace(_ADA, attributes={ROLES_CLAIM: "role_data_developer"}))
        authenticator = JwtAuthenticator(
            JwtAuthConfig(
                public_keys={KID: public},
                algorithms=("EdDSA",),
                audience=TEST_AUDIENCE,
                issuer=TEST_ISSUER,
                roles_claim=ROLES_CLAIM,
            )
        )

        recovered = await authenticator.authenticate(bearer(issued.token))

        assert recovered is not None
        assert recovered.roles == ()

    def test_a_non_string_attribute_is_refused(self, issuer_config: IssuerConfig) -> None:
        """A list value would encode as an arbitrary set of roles."""
        private = KeyMaterial.ed25519().private_pem
        issuer = JwtIssuer(issuer_config(private))

        listed = replace(_ADA, attributes={"store": ["madrid", "role_data_developer"]})

        with pytest.raises(ValueError, match="string"):
            issuer.issue(listed)

    def test_an_already_prefixed_attribute_is_refused(self, issuer_config: IssuerConfig) -> None:
        private = KeyMaterial.ed25519().private_pem
        issuer = JwtIssuer(issuer_config(private))

        prefixed = replace(_ADA, attributes={f"{ATTRIBUTE_CLAIM_PREFIX}store": "madrid"})

        with pytest.raises(ValueError, match=ATTRIBUTE_CLAIM_PREFIX):
            issuer.issue(prefixed)


class TestIssuerSymmetricSecret:
    def test_a_symmetric_secret_is_shown_by_no_serializer(
        self, issuer_config: IssuerConfig, jwt_auth: JwtTestAuth
    ) -> None:
        config = issuer_config(jwt_auth.secret, algorithm="HS256")

        assert jwt_auth.secret not in repr(config)
        assert dump_config(config)["signing_key"] == "***"
        assert config.signing_key.reveal() == jwt_auth.secret


class TestIssuerStartupChecks:
    def test_a_roles_claim_is_mandatory_for_the_issuer(self, issuer_config: IssuerConfig) -> None:
        private = KeyMaterial.ed25519().private_pem
        with pytest.raises(ConfigError, match="roles_claim"):
            issuer_config(private, roles_claim=None)

    @pytest.mark.parametrize("algorithm", [" HS256", "RS257", "not-an-algorithm"])
    def test_an_unsupported_algorithm_fails_at_startup(
        self, algorithm: str, issuer_config: IssuerConfig
    ) -> None:
        private = KeyMaterial.ed25519().private_pem
        with pytest.raises(ConfigError, match="algorithm"):
            issuer_config(private, algorithm=algorithm)

    def test_a_lifetime_above_the_ceiling_is_refused(self, issuer_config: IssuerConfig) -> None:
        private = KeyMaterial.ed25519().private_pem
        with pytest.raises(ConfigError, match="ttl_seconds"):
            issuer_config(private, ttl_seconds=10**9)

    def test_a_blank_kid_is_refused(self, issuer_config: IssuerConfig) -> None:
        private = KeyMaterial.ed25519().private_pem
        with pytest.raises(ConfigError, match="kid"):
            issuer_config(private, kid="  ")

    async def test_mutating_the_config_cannot_widen_what_the_authenticator_accepts(
        self, issuer_config: IssuerConfig, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        """The allowlist is copied on construction: frozen stops rebinding, not mutation."""
        key = KeyMaterial.ed25519()
        private, public = key.private_pem, key.public_pem
        foreign_public = KeyMaterial.ed25519().public_pem
        config = JwtAuthConfig(
            public_keys={KID: public},
            algorithms=("EdDSA",),
            audience=TEST_AUDIENCE,
            issuer=TEST_ISSUER,
            roles_claim=ROLES_CLAIM,
        )
        authenticator = JwtAuthenticator(config)
        foreign = JwtIssuer(issuer_config(private, kid="injected")).issue(_ADA)

        config.public_keys["injected"] = foreign_public

        assert await authenticator.authenticate(bearer(foreign.token)) is None

    def test_the_verification_config_stays_serializable(self) -> None:
        """A config a dump cannot encode breaks every diagnostic that reports it."""
        public = KeyMaterial.ed25519().public_pem
        config = JwtAuthConfig(
            public_keys={KID: public},
            algorithms=("EdDSA",),
            audience=TEST_AUDIENCE,
            issuer=TEST_ISSUER,
        )

        assert msgspec.json.encode(config)
        assert msgspec.to_builtins(config)


class TestIssuerConstructionFailures:
    @pytest.mark.parametrize("ttl_seconds", [0, -1])
    def test_a_non_positive_lifetime_is_refused(
        self, ttl_seconds: int, issuer_config: IssuerConfig
    ) -> None:
        private = KeyMaterial.ed25519().private_pem
        with pytest.raises(ConfigError, match="ttl_seconds"):
            issuer_config(private, ttl_seconds=ttl_seconds)

    @pytest.mark.parametrize("claim", ["sub", "exp", "aud", "jti"])
    def test_a_roles_claim_that_shadows_a_registered_claim_is_refused(
        self, claim: str, issuer_config: IssuerConfig
    ) -> None:
        """Insertion order would silently drop the roles and raise nothing."""
        private = KeyMaterial.ed25519().private_pem
        with pytest.raises(ConfigError, match="registered claim"):
            issuer_config(private, roles_claim=claim)

    async def test_a_token_without_a_kid_is_rejected_when_several_keys_exist(
        self, issuer_config: IssuerConfig, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        key = KeyMaterial.ed25519()
        private, public = key.private_pem, key.public_pem
        other_public = KeyMaterial.ed25519().public_pem
        issued = JwtIssuer(issuer_config(private, kid=None)).issue(_ADA)
        authenticator = JwtAuthenticator(
            JwtAuthConfig(
                public_keys={"2026-07": other_public, "2026-08": public},
                algorithms=("EdDSA",),
                audience=TEST_AUDIENCE,
                issuer=TEST_ISSUER,
                roles_claim=ROLES_CLAIM,
            )
        )

        assert await authenticator.authenticate(bearer(issued.token)) is None

    def test_a_malformed_key_fails_at_construction_not_at_the_first_login(
        self, issuer_config: IssuerConfig
    ) -> None:
        """Reading the key is not parsing it, and the difference is user-visible.

        A malformed PEM raises a plain ``ValueError`` from ``cryptography`` -- not a
        ``PyJWTError`` -- so before the construction-time probe it escaped the signing
        handler and reached the caller as the ``ValueError`` the port documents as
        "this identity cannot be represented". A broken deployment then looked like a
        bad login, and only on the first one.
        """
        with pytest.raises(ConfigError, match="not an unencrypted PEM private key"):
            issuer_config(_BROKEN_PEM)

    def test_the_construction_probe_reports_an_algorithm_the_key_cannot_serve(
        self, issuer_config: IssuerConfig
    ) -> None:
        """A valid key with the wrong algorithm is the likelier operator mistake.

        The issuer applies the verifiers' fit rule, so it is refused with the
        configuration rather than minting tokens no verifier would accept.
        """
        private = KeyMaterial.ed25519().private_pem

        with pytest.raises(ConfigError, match=r"is a OKP key; none of \['RS256'\]"):
            issuer_config(private, algorithm="RS256")


class TestIssuedType:
    async def test_the_issuer_stamps_the_type_the_verifier_requires(
        self, bearer: Callable[[str], RequestCredentials], issuer_config: IssuerConfig
    ) -> None:
        config = issuer_config("k" * 32, "HS256", typ="at+jwt")
        issuer = JwtIssuer(config)
        verifier = JwtAuthenticator(JwtAuthConfig.for_issuer(config))
        token = issuer.issue(_ADA).token

        assert pyjwt.get_unverified_header(token)["typ"] == "at+jwt"
        identity = await verifier.authenticate(bearer(token))
        assert identity is not None
        assert identity.subject == "ada@example.com"


class TestIssuerFields:
    def test_a_blank_secret_is_refused(self, issuer_config: IssuerConfig) -> None:
        with pytest.raises(ValueError, match="must not be empty"):
            issuer_config(" " * 40, "HS256")

    def test_the_mandatory_fields_have_no_empty_default(self) -> None:
        key = Secret("k" * 32)
        with pytest.raises(TypeError):
            JwtIssuerConfig(signing_key=key)  # type: ignore[call-arg]

    def test_an_unknown_algorithm_is_named_before_the_key(
        self, issuer_config: IssuerConfig
    ) -> None:
        with pytest.raises(ConfigError, match="algorithm"):
            issuer_config("short", "HS999")


class TestSigningProbeKeepsNothing:
    def test_a_key_that_does_not_parse_keeps_no_parser_error(
        self, issuer_config: IssuerConfig
    ) -> None:
        broken = "-----BEGIN PRIVATE KEY-----\nnot base64 at all\n-----END PRIVATE KEY-----"
        with pytest.raises(ConfigError, match="not an unencrypted PEM private key") as refused:
            issuer_config(broken, "EdDSA")

        assert refused.value.__cause__ is None
        assert refused.value.__context__ is None


class TestIssuerKeyFit:
    """The issuer applies the verifiers' type, curve and size rule to its key."""

    def test_a_curve_that_does_not_match_its_algorithm_is_refused(
        self, issuer_config: IssuerConfig
    ) -> None:
        p384 = KeyMaterial.ec(ec.SECP384R1()).private_pem
        with pytest.raises(ConfigError, match=r"is a P-384 key; none of \['ES256'\]"):
            issuer_config(p384, "ES256")

    def test_a_weak_rsa_key_is_refused(self, issuer_config: IssuerConfig) -> None:
        weak = KeyMaterial.rsa(1024).private_pem
        with pytest.raises(ConfigError, match="1024-bit RSA"):
            issuer_config(weak, "RS256")

    def test_the_issuer_holds_its_key_as_a_secret(self, issuer_config: IssuerConfig) -> None:

        private = KeyMaterial.rsa().private_pem
        issuer = JwtIssuer(issuer_config(private, "RS256"))
        assert private not in repr(vars(issuer))

    def test_a_short_issuer_key_is_refused(self, issuer_config: IssuerConfig) -> None:
        with pytest.raises(ConfigError, match="1024-bit RSA"):
            issuer_config(KeyMaterial.rsa(1024).private_pem, "RS256")


class TestIssuingFailureLog:
    def test_a_signing_failure_logs_no_traceback(
        self,
        caplog: pytest.LogCaptureFixture,
        monkeypatch: pytest.MonkeyPatch,
        issuer_config: IssuerConfig,
    ) -> None:
        """The traceback's frames hold the revealed key: only the error type is logged."""

        issuer = JwtIssuer(issuer_config("s" * 32, "HS256"))

        def broken(*_: object, **__: object) -> str:
            raise ValueError("backend detail")

        monkeypatch.setattr(issuer._jwt, "encode", broken)
        with caplog.at_level("ERROR"), pytest.raises(RuntimeError):
            issuer.issue(_ADA)

        record = next(r for r in caplog.records if r.msg == HttpEvent.TOKEN_SIGNING_FAILED)
        assert record.exc_info is None
        assert getattr(record, LogField.ERROR_TYPE) == "ValueError"
        assert "backend detail" not in caplog.text
