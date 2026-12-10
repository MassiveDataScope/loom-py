"""``JwtAuthConfig`` and ``JwtAuthenticator`` hardening (spec 010, ISO/IEC 27001:2022).

An HMAC key shorter than its hash is refused everywhere (RFC 7518 §3.2 MUST);
the clock-skew leeway is bounded; an explicit token type can be required; each
key verifies only its own algorithm; and no key material reaches a repr, a log
or an error message.
"""

from __future__ import annotations

import base64
import json
import logging
from collections.abc import Callable
from pathlib import Path

import jwt as pyjwt
import msgspec
import pytest
from cryptography.hazmat.primitives.asymmetric import ec

from loom.core.config.convert import convert_config
from loom.core.config.errors import ConfigError
from loom.core.log_names import LogField
from loom.core.model.redaction import Secret
from loom.http.auth.abc import RequestCredentials
from loom.http.auth.config import JwtAuthConfig, JwtPublicKey
from loom.http.auth.errors import InvalidCredentials
from loom.http.auth.jwt import JwtAuthenticator
from loom.http.auth.keys import JwtAlgorithm, JwtKeyMaterial
from loom.http.event import HttpEvent
from loom.testing import make
from tests.helpers.extras import without_extra
from tests.helpers.loggers import CapturedLog
from tests.unit.http.auth.doubles import (
    KID,
    Bearer,
    FailingCodec,
    IssuerConfig,
    KeyMaterial,
    Verifier,
)
from tests.unit.http.doubles import HmacConfig, SignToken

_ROTATED = KeyMaterial.ed25519()
_CURRENT = KeyMaterial.ed25519()
_RSA = KeyMaterial.rsa()
_P384 = KeyMaterial.ec(ec.SECP384R1())
_WEAK_RSA = KeyMaterial.rsa(1024)


class TestHmacKeyStrength:
    @pytest.mark.parametrize(
        ("algorithm", "minimum"),
        [(JwtAlgorithm.HS256, 32), (JwtAlgorithm.HS384, 48), (JwtAlgorithm.HS512, 64)],
    )
    def test_a_verifier_key_shorter_than_its_hash_is_refused(
        self, algorithm: JwtAlgorithm, minimum: int, hmac_config: HmacConfig
    ) -> None:
        config = hmac_config("k" * (minimum - 1), algorithms=(algorithm,))

        with pytest.raises(ConfigError, match=f"at least {minimum} bytes"):
            JwtAuthenticator(config)

    @pytest.mark.parametrize(
        ("algorithm", "minimum"),
        [(JwtAlgorithm.HS256, 32), (JwtAlgorithm.HS384, 48), (JwtAlgorithm.HS512, 64)],
    )
    def test_an_issuer_key_shorter_than_its_hash_is_refused(
        self, algorithm: JwtAlgorithm, minimum: int, issuer_config: IssuerConfig
    ) -> None:
        with pytest.raises(ConfigError, match=f"at least {minimum} bytes"):
            issuer_config("k" * (minimum - 1), algorithm)

    def test_a_verifier_key_of_the_hash_size_is_accepted(self, hmac_config: HmacConfig) -> None:
        assert JwtAuthenticator(hmac_config("k" * 32)).name == "jwt"

    def test_a_secret_signs_with_exactly_one_algorithm(self, hmac_config: HmacConfig) -> None:
        with pytest.raises(ConfigError, match="exactly one algorithm"):
            hmac_config("k" * 64, algorithms=(JwtAlgorithm.HS256, JwtAlgorithm.HS512))

    def test_a_trailing_line_break_does_not_count_toward_the_size(
        self, hmac_config: HmacConfig
    ) -> None:
        config = hmac_config(b"k" * 31 + b"\n")

        with pytest.raises(ConfigError, match="at least 32 bytes"):
            JwtAuthenticator(config)

    def test_a_verifier_secret_is_judged_when_the_config_is_built(self) -> None:
        with pytest.raises(ConfigError, match="at least 32 bytes"):
            JwtAuthConfig(secret=Secret("k" * 31), algorithms=(JwtAlgorithm.HS256,))

    def test_the_refusal_never_echoes_the_key(self, hmac_config: HmacConfig) -> None:
        config = hmac_config("short-secret-value")

        with pytest.raises(ConfigError) as refused:
            JwtAuthenticator(config)

        assert "short-secret-value" not in str(refused.value)

    def test_a_random_base64_secret_is_still_a_secret(self) -> None:
        secret = Secret(base64.b64encode(b"\x8f\x01\xd2" * 16).decode())

        keys = JwtAuthConfig(secret=secret, algorithms=(JwtAlgorithm.HS256,)).keyring()

        assert getattr(keys.pick(None), "algorithms", None) == ("HS256",)


class TestKeyMaterialIsNeverASharedSecret:
    """Whoever holds a published key could sign HS tokens with it (RFC 8725 §2.1)."""

    @pytest.mark.parametrize(
        "material",
        [
            "-----BEGIN PUBLIC KEY-----\n" + "A" * 64 + "\n-----END PUBLIC KEY-----",
            "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl x",
            "ecdsa-sha2-nistp256 AAAAE2VjZHNhLXNoYTItbmlzdHAyNTYAAAAIbmlzdHAyNTYAAABBBP x",
            '{"kty": "RSA", "n": "0vx7agoebGcQSuuPiLJXZptN9nndrQmbX", "e": "AQAB"}',
            _RSA.der_base64(),
            KeyMaterial.ec(ec.SECP256R1()).der_base64(),
            _CURRENT.der_base64(),
            _CURRENT.der_base64(urlsafe=True),
            _CURRENT.encrypted_der_base64(b"passphrase"),
        ],
        ids=[
            "pem",
            "openssh-ed25519",
            "openssh-ecdsa",
            "jwk",
            "der-rsa",
            "der-ec",
            "der-ed25519",
            "der-base64url-unpadded",
            "der-encrypted-private",
        ],
    )
    def test_key_material_is_refused_as_a_secret(self, material: str) -> None:
        with pytest.raises(ConfigError, match="not a shared secret; HS256 needs the raw secret"):
            JwtAuthConfig(secret=Secret(material), algorithms=(JwtAlgorithm.HS256,))


class TestLeeway:
    def test_a_leeway_above_five_minutes_is_refused(self, hmac_config: HmacConfig) -> None:
        with pytest.raises(ConfigError, match="leeway_seconds"):
            hmac_config(leeway_seconds=301)

    def test_a_leeway_of_five_minutes_is_accepted(self, hmac_config: HmacConfig) -> None:
        assert hmac_config(leeway_seconds=300).leeway_seconds == 300


class TestNothingPresented:
    @pytest.mark.parametrize(
        "headers",
        [
            pytest.param({}, id="no-header"),
            pytest.param({"authorization": "Basic YTpi"}, id="other-scheme"),
            pytest.param({"authorization": "Bearer "}, id="empty-token"),
        ],
    )
    async def test_a_request_without_a_bearer_token_presents_nothing(
        self, headers: dict[str, str], hmac_config: HmacConfig
    ) -> None:
        """Only a ``Bearer`` token is a JWT credential: anything else is ``None``, not refused."""
        credentials = make(RequestCredentials, headers=headers, path="/")

        assert await JwtAuthenticator(hmac_config()).authenticate(credentials) is None


class TestRefusedToken:
    async def test_a_signed_token_naming_no_subject_is_refused(
        self, hmac_config: HmacConfig, sign: SignToken, bearer: Bearer
    ) -> None:
        """A valid signature over an empty ``sub`` is a refused credential, never ``None``."""
        with pytest.raises(InvalidCredentials):
            await JwtAuthenticator(hmac_config()).authenticate(bearer(sign(sub="")))


class TestTokenType:
    @pytest.mark.parametrize("typ", ["at+jwt", "AT+JWT", "application/at+jwt"])
    async def test_a_listed_type_is_accepted(
        self, typ: str, hmac_config: HmacConfig, sign: SignToken, bearer: Bearer
    ) -> None:
        authenticator = JwtAuthenticator(hmac_config(accepted_types=("at+jwt",)))

        identity = await authenticator.authenticate(bearer(sign(headers={"typ": typ})))

        assert identity is not None

    @pytest.mark.parametrize("typ", ["JWT", None])
    async def test_another_or_missing_type_is_refused(
        self, typ: str | None, hmac_config: HmacConfig, sign: SignToken, bearer: Bearer
    ) -> None:
        authenticator = JwtAuthenticator(hmac_config(accepted_types=("at+jwt",)))

        with pytest.raises(InvalidCredentials):
            await authenticator.authenticate(bearer(sign(headers={"typ": typ})))

    @pytest.mark.parametrize("typ", ["JWT", None])
    def test_the_refused_token_names_the_type_it_was_signed_with(
        self, typ: str | None, sign: SignToken
    ) -> None:
        assert pyjwt.get_unverified_header(sign(headers={"typ": typ})).get("typ") == typ

    async def test_no_listed_type_accepts_any(
        self, hmac_config: HmacConfig, sign: SignToken, bearer: Bearer
    ) -> None:
        authenticator = JwtAuthenticator(hmac_config())

        identity = await authenticator.authenticate(bearer(sign(headers={"typ": None})))

        assert identity is not None

    def test_a_blank_listed_type_is_refused(self, hmac_config: HmacConfig) -> None:
        with pytest.raises(ConfigError, match="accepted_types"):
            hmac_config(accepted_types=(" ",))


class TestKeyMaterialStaysOut:
    """No configuration object may carry or print key material."""

    def test_the_loaded_secret_never_appears_in_a_repr(self, hmac_config: HmacConfig) -> None:
        config = hmac_config("S" * 31 + "Z")

        assert "S" * 31 not in repr(config.keyring())

    def test_key_text_never_appears_in_the_material_repr(self) -> None:
        material = JwtKeyMaterial(_CURRENT.private_pem, setting="the JWT issuer signing key")

        assert repr(material) == "JwtKeyMaterial(setting='the JWT issuer signing key')"

    @pytest.mark.parametrize(
        ("text", "refuse"),
        [
            ("short-secret-value", lambda key: key.require_hmac_strength(JwtAlgorithm.HS256)),
            (_CURRENT.der_base64(), lambda key: key.require_hmac_strength(JwtAlgorithm.HS256)),
            ("not-a-key-at-all", lambda key: key.verifying_key((JwtAlgorithm.EDDSA,))),
            (_CURRENT.private_pem, lambda key: key.verifying_key((JwtAlgorithm.EDDSA,))),
            (_WEAK_RSA.public_pem, lambda key: key.verifying_key((JwtAlgorithm.RS256,))),
            (_CURRENT.public_pem, lambda key: key.require_signs_with(JwtAlgorithm.EDDSA)),
        ],
        ids=[
            "short-secret",
            "key-as-secret",
            "unparsed",
            "private-half",
            "weak-rsa",
            "not-private",
        ],
    )
    def test_a_refusal_names_the_setting_never_the_key_text(
        self, text: str, refuse: Callable[[JwtKeyMaterial], object]
    ) -> None:
        with pytest.raises(ConfigError) as refused:
            refuse(JwtKeyMaterial(text, setting="the key under test"))

        message = str(refused.value)
        assert ("the key under test" in message, text in message) == (True, False)

    def test_a_private_key_is_refused_in_public_keys(self) -> None:
        private = "-----BEGIN PRIVATE KEY-----\nMC4CAQAwBQYDK2VwBCIEI\n-----END PRIVATE KEY-----"

        with pytest.raises(ConfigError, match="'k1' holds a private key"):
            JwtAuthConfig(public_keys={"k1": private}, algorithms=(JwtAlgorithm.EDDSA,))

    def test_a_public_key_object_never_holds_private_material(self) -> None:
        with pytest.raises(ConfigError, match="A JWT public key holds a private key"):
            JwtPublicKey(alg=JwtAlgorithm.EDDSA, pem=_CURRENT.private_pem)

    async def test_an_unverifiable_token_logs_its_error_type_only(
        self, jwt_log: CapturedLog, sign: SignToken, verifier: Verifier, bearer: Bearer
    ) -> None:
        """Fail closed, logging the error type only: a traceback would hold the key."""
        expired = sign(_CURRENT.private_key, "EdDSA", expires_in=-3600)

        with pytest.raises(InvalidCredentials):
            await verifier({KID: _CURRENT.public_pem}).authenticate(bearer(expired))

        assert jwt_log.entries == [
            (
                HttpEvent.TOKEN_INVALID,
                logging.DEBUG,
                {LogField.ERROR_TYPE: "jwt.exceptions.ExpiredSignatureError"},
                "",
            )
        ]

    async def test_a_codec_failure_refuses_and_logs_its_type_only(
        self, jwt_log: CapturedLog, hmac_config: HmacConfig, sign: SignToken, bearer: Bearer
    ) -> None:
        """An error outside pyjwt's family still refuses, and its text reaches no log."""
        authenticator = JwtAuthenticator(
            hmac_config(), codec=FailingCodec(RuntimeError("backend detail"))
        )

        with pytest.raises(InvalidCredentials):
            await authenticator.authenticate(bearer(sign()))

        assert jwt_log.entries == [
            (HttpEvent.TOKEN_INVALID, logging.DEBUG, {LogField.ERROR_TYPE: "RuntimeError"}, "")
        ]


class TestRsaKeySize:
    """RFC 7518 §3.3: an RSA key below 2048 bits is refused on every form it may take."""

    @pytest.mark.parametrize(
        ("public_keys", "algorithms"),
        [
            ({"k1": _WEAK_RSA.public_pem}, (JwtAlgorithm.RS256,)),
            ({"k1": JwtPublicKey(alg=JwtAlgorithm.RS256, pem=_WEAK_RSA.public_pem)}, ()),
            ({"k1": _WEAK_RSA.openssh()}, (JwtAlgorithm.RS256,)),
            ({"k1": JwtPublicKey(alg=JwtAlgorithm.RS256, pem=_WEAK_RSA.openssh())}, ()),
        ],
        ids=["pem", "typed-pem", "openssh", "typed-openssh"],
    )
    def test_a_short_published_key_is_refused(
        self, public_keys: dict[str, str | JwtPublicKey], algorithms: tuple[JwtAlgorithm, ...]
    ) -> None:
        with pytest.raises(ConfigError, match="1024-bit RSA"):
            JwtAuthConfig(public_keys=public_keys, algorithms=algorithms)

    @pytest.mark.parametrize("text", [_RSA.public_pem, _RSA.openssh()], ids=["pem", "openssh"])
    def test_a_2048_bit_key_loads(self, text: str) -> None:
        """The released verifier accepted OpenSSH lines through PyJWT; they still load."""
        keys = JwtAuthConfig(public_keys={"k1": text}, algorithms=(JwtAlgorithm.RS256,)).keyring()

        assert getattr(keys.pick("k1"), "algorithms", None) == ("RS256",)


class TestPublicKeyFit:
    """A key that cannot verify with its algorithm fails at startup, not per request."""

    @pytest.mark.parametrize(
        ("public_keys", "algorithms", "match"),
        [
            (
                {"k1": JwtPublicKey(alg=JwtAlgorithm.RS256, pem=_CURRENT.public_pem)},
                (),
                r"is a OKP key; none of \['RS256'\]",
            ),
            (
                {"k1": _CURRENT.public_pem},
                (JwtAlgorithm.RS256,),
                r"is a OKP key; none of \['RS256'\]",
            ),
            (
                {"k1": JwtPublicKey(alg=JwtAlgorithm.ES256, pem=_P384.public_pem)},
                (),
                r"is a P-384 key; none of \['ES256'\]",
            ),
        ],
        ids=["typed-of-another-type", "text-fitting-no-algorithm", "curve-of-another-algorithm"],
    )
    def test_a_key_that_fits_no_algorithm_is_refused(
        self,
        public_keys: dict[str, str | JwtPublicKey],
        algorithms: tuple[JwtAlgorithm, ...],
        match: str,
    ) -> None:
        with pytest.raises(ConfigError, match=match):
            JwtAuthConfig(public_keys=public_keys, algorithms=algorithms)

    def test_a_curve_verifies_its_own_algorithm(self) -> None:
        config = JwtAuthConfig(
            public_keys={"k1": JwtPublicKey(alg=JwtAlgorithm.ES384, pem=_P384.public_pem)}
        )

        assert getattr(config.keyring().pick("k1"), "algorithms", None) == ("ES384",)

    def test_a_pem_text_key_keeps_only_the_algorithms_of_its_type(self) -> None:
        """The released form shares one list: an RSA key never takes EdDSA, nor the reverse."""
        config = JwtAuthConfig(
            public_keys={"rsa": _RSA.public_pem, "ed": _CURRENT.public_pem},
            algorithms=(JwtAlgorithm.RS256, JwtAlgorithm.PS256, JwtAlgorithm.EDDSA),
        )

        keys = config.keyring()

        assert (
            getattr(keys.pick("rsa"), "algorithms", None),
            getattr(keys.pick("ed"), "algorithms", None),
        ) == (("RS256", "PS256"), ("EdDSA",))

    def test_the_keyring_holds_the_keys_as_checked(self) -> None:
        """Validation runs when the keyring is built, so a dict changed after
        construction cannot slip a weak key past the RSA floor."""
        config = JwtAuthConfig(
            public_keys={"k1": _RSA.public_pem}, algorithms=(JwtAlgorithm.RS256,)
        )
        config.public_keys["k1"] = _WEAK_RSA.public_pem

        with pytest.raises(ConfigError, match="1024-bit RSA"):
            JwtAuthenticator(config)

    def test_a_malformed_pem_is_refused_without_keeping_the_parser_error(self) -> None:
        broken = "-----BEGIN PUBLIC KEY-----\nnot base64\n-----END PUBLIC KEY-----"
        entry = JwtPublicKey(alg=JwtAlgorithm.EDDSA, pem=broken)

        with pytest.raises(ConfigError, match="is not a PEM or OpenSSH public key") as refused:
            JwtAuthConfig(public_keys={"k1": entry})

        assert (refused.value.__cause__, refused.value.__context__) == (None, None)


class TestPublicKeyForms:
    def test_the_two_forms_never_mix(self) -> None:
        typed = JwtPublicKey(alg=JwtAlgorithm.EDDSA, pem=_CURRENT.public_pem)

        with pytest.raises(ConfigError, match="not both"):
            JwtAuthConfig(
                public_keys={"a": _CURRENT.public_pem, "b": typed}, algorithms=(JwtAlgorithm.EDDSA,)
            )

    def test_algorithms_beside_typed_keys_is_refused(self) -> None:
        typed = JwtPublicKey(alg=JwtAlgorithm.EDDSA, pem=_CURRENT.public_pem)

        with pytest.raises(ConfigError, match="remove it"):
            JwtAuthConfig(public_keys={"a": typed}, algorithms=(JwtAlgorithm.EDDSA,))

    @pytest.mark.parametrize(
        "public_keys",
        [{"  ": _CURRENT.public_pem}, {"k1": "  "}],
        ids=["blank-key-id", "blank-material"],
    )
    def test_an_entry_needs_a_key_id_and_material(
        self, public_keys: dict[str, str | JwtPublicKey]
    ) -> None:
        with pytest.raises(ConfigError, match="need a key id and material"):
            JwtAuthConfig(public_keys=public_keys, algorithms=(JwtAlgorithm.EDDSA,))

    def test_pem_text_keys_need_algorithms(self) -> None:
        with pytest.raises(ConfigError, match="non-empty 'algorithms'"):
            JwtAuthConfig(public_keys={"a": _CURRENT.public_pem})

    def test_a_public_key_never_takes_a_symmetric_algorithm(self) -> None:
        with pytest.raises(ConfigError, match="needs a 'secret'"):
            JwtPublicKey(alg=JwtAlgorithm.HS256, pem=_CURRENT.public_pem)

    def test_the_typed_form_decodes_from_yaml_values(self) -> None:
        settings = {"public_keys": {"a": {"alg": "EdDSA", "pem": _CURRENT.public_pem}}}

        config = convert_config(settings, JwtAuthConfig, strict=True)

        assert config.public_keys == {
            "a": JwtPublicKey(alg=JwtAlgorithm.EDDSA, pem=_CURRENT.public_pem)
        }

    def test_a_fido_sk_key_is_refused(self) -> None:
        """An ``sk-`` key signs another message format: it could never verify a JWT."""
        fido = "sk-ssh-ed25519@openssh.com AAAAGnNrLXNzaC1lZDI1NTE5QG9wZW5zc2guY29t x"

        with pytest.raises(ConfigError, match="is not a PEM or OpenSSH public key"):
            JwtAuthConfig(public_keys={"k": fido}, algorithms=(JwtAlgorithm.EDDSA,))

    async def test_a_comment_naming_a_private_key_is_still_a_public_key(
        self, sign: SignToken, bearer: Bearer
    ) -> None:
        """The released verifier accepted it: only a PEM private header is refused."""
        config = JwtAuthConfig(
            public_keys={"k": _CURRENT.openssh("PRIVATE KEY")}, algorithms=(JwtAlgorithm.EDDSA,)
        )
        token = sign(_CURRENT.private_key, "EdDSA", headers={"kid": "k"}, sub="u")

        identity = await JwtAuthenticator(config).authenticate(bearer(token))

        assert getattr(identity, "subject", None) == "u"

    async def test_leading_whitespace_verifies_what_startup_checked(
        self, sign: SignToken, bearer: Bearer
    ) -> None:
        """The checked key object verifies, so padding cannot split check and use."""
        config = JwtAuthConfig(
            public_keys={"k": "\n  " + _CURRENT.openssh()}, algorithms=(JwtAlgorithm.EDDSA,)
        )
        token = sign(_CURRENT.private_key, "EdDSA", headers={"kid": "k"})

        assert await JwtAuthenticator(config).authenticate(bearer(token)) is not None


class TestJwtAuthenticatorKeySelection:
    @pytest.mark.parametrize("kid", ["2026-07", "2026-08"], ids=["previous", "current"])
    async def test_a_token_of_either_key_of_a_rotation_verifies(
        self, kid: str, sign: SignToken, verifier: Verifier, bearer: Bearer
    ) -> None:
        """Rotation without an overlap window cuts every live session."""
        signer = {"2026-07": _ROTATED, "2026-08": _CURRENT}[kid]
        token = sign(signer.private_key, "EdDSA", headers={"kid": kid})

        authenticator = verifier({"2026-07": _ROTATED.public_pem, "2026-08": _CURRENT.public_pem})

        assert await authenticator.authenticate(bearer(token)) is not None

    @pytest.mark.parametrize(
        ("key", "algorithm", "kid"),
        [(_RSA, JwtAlgorithm.RS256, "rsa"), (_CURRENT, JwtAlgorithm.EDDSA, "ed")],
        ids=["rsa", "ed25519"],
    )
    async def test_a_rotation_can_change_the_key_type(
        self,
        key: KeyMaterial,
        algorithm: JwtAlgorithm,
        kid: str,
        sign: SignToken,
        verifier: Verifier,
        bearer: Bearer,
    ) -> None:
        """Each key names its algorithm, so RSA and EdDSA keys overlap under two kids."""
        authenticator = verifier(
            {
                "rsa": JwtPublicKey(alg=JwtAlgorithm.RS256, pem=_RSA.public_pem),
                "ed": JwtPublicKey(alg=JwtAlgorithm.EDDSA, pem=_CURRENT.public_pem),
            },
            (),
        )

        token = sign(key.private_key, algorithm, headers={"kid": kid})

        assert await authenticator.authenticate(bearer(token)) is not None

    async def test_a_key_verifies_only_its_own_algorithm(
        self, sign: SignToken, verifier: Verifier, bearer: Bearer
    ) -> None:
        """RFC 8725 section 3.1: a PS256 token is refused by a key published for RS256."""
        authenticator = verifier(
            {"rsa": JwtPublicKey(alg=JwtAlgorithm.RS256, pem=_RSA.public_pem)}, ()
        )

        token = sign(_RSA.private_key, "PS256", headers={"kid": "rsa"})

        with pytest.raises(InvalidCredentials):
            await authenticator.authenticate(bearer(token))

    @pytest.mark.parametrize(
        ("headers", "public_keys"),
        [
            ({"kid": "unregistered"}, {"2026-08": _ROTATED.public_pem}),
            ({}, {"2026-07": _ROTATED.public_pem, "2026-08": _CURRENT.public_pem}),
        ],
        ids=["unknown-kid", "no-kid-among-several-keys"],
    )
    async def test_no_key_is_tried_that_the_token_does_not_select(
        self,
        headers: dict[str, str],
        public_keys: dict[str, str],
        sign: SignToken,
        verifier: Verifier,
        bearer: Bearer,
    ) -> None:
        """Try-all-keys would break the algorithm-to-key-family binding."""
        token = sign(_CURRENT.private_key, "EdDSA", headers=headers)

        with pytest.raises(InvalidCredentials):
            await verifier(public_keys).authenticate(bearer(token))

    @pytest.mark.parametrize("kid", [1, ["a"], {"k": "a"}])
    async def test_a_kid_that_is_not_a_string_matches_nothing(
        self, kid: object, sign: SignToken, verifier: Verifier, bearer: Bearer
    ) -> None:
        authenticator = verifier(
            {"1": JwtPublicKey(alg=JwtAlgorithm.EDDSA, pem=_CURRENT.public_pem)}, ()
        )
        _, payload, signature = sign(_CURRENT.private_key, "EdDSA").split(".")
        header = json.dumps({"alg": "EdDSA", "typ": "JWT", "kid": kid}).encode()
        forged = base64.urlsafe_b64encode(header).rstrip(b"=").decode()

        with pytest.raises(InvalidCredentials):
            await authenticator.authenticate(bearer(f"{forged}.{payload}.{signature}"))

    async def test_mutating_the_config_cannot_widen_what_the_authenticator_accepts(
        self, sign: SignToken, bearer: Bearer
    ) -> None:
        """The allowlist is copied on construction: frozen stops rebinding, not mutation."""
        config = JwtAuthConfig(
            public_keys={KID: _CURRENT.public_pem}, algorithms=(JwtAlgorithm.EDDSA,)
        )
        authenticator = JwtAuthenticator(config)
        config.public_keys["injected"] = _ROTATED.public_pem

        token = sign(_ROTATED.private_key, "EdDSA", headers={"kid": "injected"})

        with pytest.raises(InvalidCredentials):
            await authenticator.authenticate(bearer(token))

    @pytest.mark.parametrize("encode", [msgspec.json.encode, msgspec.to_builtins])
    def test_the_verification_config_stays_serializable(
        self, encode: Callable[[object], object]
    ) -> None:
        """A config a dump cannot encode breaks every diagnostic that reports it."""
        config = JwtAuthConfig(
            public_keys={KID: _CURRENT.public_pem}, algorithms=(JwtAlgorithm.EDDSA,)
        )

        assert encode(config)


class TestReadErrorsKeepNothing:
    """``from None`` hides a cause but keeps ``__context__``: the bytes must not travel."""

    def test_an_undecodable_secret_file_keeps_no_context(self, hmac_config: HmacConfig) -> None:
        config = hmac_config(b"\xff\xfe-binary-secret-of-many-bytes-long-enough")

        with pytest.raises(ConfigError, match="Could not read") as refused:
            JwtAuthenticator(config)

        assert (refused.value.__cause__, refused.value.__context__) == (None, None)


class TestSecretPathErrors:
    """The released contract: a ConfigError naming ``secret_path``, never the path."""

    def test_a_blank_file_is_a_config_error(self, tmp_path: Path) -> None:
        blank = tmp_path / "blank"
        blank.write_text("\n")
        config = JwtAuthConfig(secret_path=str(blank), algorithms=(JwtAlgorithm.HS256,))

        with pytest.raises(ConfigError, match="'secret_path' is blank"):
            config.keyring()

    def test_an_unreadable_file_names_the_setting_not_the_path(self, tmp_path: Path) -> None:
        config = JwtAuthConfig(
            secret_path=str(tmp_path / "absent.key"), algorithms=(JwtAlgorithm.HS256,)
        )

        with pytest.raises(ConfigError) as refused:
            config.keyring()

        assert str(refused.value) == "Could not read JWT auth 'secret_path': FileNotFoundError"

    def test_a_cloud_uri_without_its_extra_names_what_to_install(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        without_extra(monkeypatch, ["fsspec"], ())
        config = JwtAuthConfig(secret_path="s3://keys/jwt", algorithms=(JwtAlgorithm.HS256,))

        with pytest.raises(ConfigError, match=r"loom-kernel\[config\]"):
            config.keyring()
