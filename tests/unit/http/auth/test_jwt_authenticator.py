"""``JwtAuthConfig`` and ``JwtAuthenticator`` hardening (spec 010, ISO/IEC 27001:2022).

An HMAC key shorter than its hash is refused everywhere (RFC 7518 §3.2 MUST);
the clock-skew leeway is bounded; an explicit token type can be required; and a
deployed API must name the audience and issuer its tokens are minted for.
"""

from __future__ import annotations

import base64
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import jwt as pyjwt
import pytest
from cryptography.hazmat.primitives.asymmetric import ec

from loom.core.config.convert import convert_config
from loom.core.config.errors import ConfigError
from loom.core.model.redaction import Secret
from loom.http.auth.abc import RequestCredentials
from loom.http.auth.config import JwtAuthConfig, JwtPublicKey
from loom.http.auth.jwt import JwtAuthenticator
from tests.unit.http.auth.doubles import IssuerConfig, KeyMaterial
from tests.unit.http.doubles import SecretFile, SignToken


class TestHmacKeyStrength:
    @pytest.mark.parametrize(
        ("algorithm", "minimum"), [("HS256", 32), ("HS384", 48), ("HS512", 64)]
    )
    def test_a_verifier_key_shorter_than_its_hash_is_refused(
        self, algorithm: str, minimum: int, secret_file: SecretFile
    ) -> None:
        config = JwtAuthConfig(
            secret_path=secret_file("k" * (minimum - 1)), algorithms=(algorithm,)
        )

        with pytest.raises(ConfigError, match=f"at least {minimum} bytes"):
            JwtAuthenticator(config)

    def test_a_verifier_key_of_the_hash_size_is_accepted(self, secret_file: SecretFile) -> None:
        config = JwtAuthConfig(secret_path=secret_file("k" * 32), algorithms=("HS256",))

        assert JwtAuthenticator(config).name == "jwt"

    def test_a_secret_signs_with_exactly_one_algorithm(self, secret_file: SecretFile) -> None:
        path = secret_file("k" * 64)
        with pytest.raises(ConfigError, match="exactly one algorithm"):
            JwtAuthConfig(secret_path=path, algorithms=("HS256", "HS512"))

    def test_a_trailing_line_break_does_not_count_toward_the_size(
        self, secret_file: SecretFile
    ) -> None:
        config = JwtAuthConfig(secret_path=secret_file(b"k" * 31 + b"\n"), algorithms=("HS256",))

        with pytest.raises(ConfigError, match="at least 32 bytes"):
            JwtAuthenticator(config)

    @pytest.mark.parametrize(("algorithm", "minimum"), [("HS384", 48), ("HS512", 64)])
    def test_the_issuer_minimum_follows_its_algorithm(
        self, algorithm: str, minimum: int, issuer_config: IssuerConfig
    ) -> None:
        with pytest.raises(ConfigError, match=f"at least {minimum} bytes"):
            issuer_config("k" * (minimum - 1), algorithm)

    def test_a_verifier_secret_is_judged_when_the_config_is_built(self) -> None:
        short = Secret("k" * 31)
        with pytest.raises(ConfigError, match="at least 32 bytes"):
            JwtAuthConfig(secret=short, algorithms=("HS256",))

    def test_a_pem_key_is_never_a_shared_secret(self) -> None:
        """Algorithm confusion: an HS secret that is a public key lets its holders sign."""
        pem = Secret("-----BEGIN PUBLIC KEY-----\n" + "A" * 64 + "\n-----END PUBLIC KEY-----")
        with pytest.raises(ConfigError, match="not a shared secret"):
            JwtAuthConfig(secret=pem, algorithms=("HS256",))

    def test_the_refusal_never_echoes_the_key(self, secret_file: SecretFile) -> None:
        config = JwtAuthConfig(secret_path=secret_file("short-secret-value"), algorithms=("HS256",))

        with pytest.raises(ConfigError) as refused:
            JwtAuthenticator(config)

        assert "short-secret-value" not in str(refused.value)

    def test_an_issuer_key_shorter_than_its_hash_is_refused(
        self, issuer_config: IssuerConfig
    ) -> None:
        with pytest.raises(ConfigError, match="at least 32 bytes"):
            issuer_config("k" * 31, "HS256")


class TestLeeway:
    def test_a_leeway_above_five_minutes_is_refused(self, secret_file: SecretFile) -> None:
        path = secret_file("k" * 32)
        with pytest.raises(ConfigError, match="leeway_seconds"):
            JwtAuthConfig(secret_path=path, algorithms=("HS256",), leeway_seconds=301)

    def test_a_leeway_of_five_minutes_is_accepted(self, secret_file: SecretFile) -> None:
        config = JwtAuthConfig(
            secret_path=secret_file("k" * 32), algorithms=("HS256",), leeway_seconds=300
        )

        assert config.leeway_seconds == 300


class TestTokenType:
    @pytest.mark.parametrize("typ", ["at+jwt", "AT+JWT", "application/at+jwt"])
    async def test_a_listed_type_is_accepted(
        self,
        typ: str,
        secret_file: SecretFile,
        sign: SignToken,
        bearer: Callable[[str], RequestCredentials],
    ) -> None:
        config = JwtAuthConfig(
            secret_path=secret_file("k" * 32), algorithms=("HS256",), accepted_types=("at+jwt",)
        )

        identity = await JwtAuthenticator(config).authenticate(
            bearer(sign("k" * 32, headers={"typ": typ}))
        )

        assert identity is not None

    @pytest.mark.parametrize("typ", ["JWT", None])
    async def test_another_or_missing_type_is_refused(
        self,
        typ: str | None,
        secret_file: SecretFile,
        sign: SignToken,
        bearer: Callable[[str], RequestCredentials],
    ) -> None:
        config = JwtAuthConfig(
            secret_path=secret_file("k" * 32), algorithms=("HS256",), accepted_types=("at+jwt",)
        )
        authenticator = JwtAuthenticator(config)
        token = sign("k" * 32, headers={"typ": typ})

        assert pyjwt.get_unverified_header(token).get("typ") == typ
        assert await authenticator.authenticate(bearer(token)) is None

    async def test_no_listed_type_accepts_any(
        self, secret_file: SecretFile, sign: SignToken, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        config = JwtAuthConfig(secret_path=secret_file("k" * 32), algorithms=("HS256",))

        token = sign("k" * 32, headers={"typ": None})
        assert await JwtAuthenticator(config).authenticate(bearer(token))

    def test_a_blank_listed_type_is_refused(self, secret_file: SecretFile) -> None:
        path = secret_file("k" * 32)
        with pytest.raises(ConfigError, match="accepted_types"):
            JwtAuthConfig(secret_path=path, algorithms=("HS256",), accepted_types=(" ",))


class TestKeyMaterialStaysOut:
    """No configuration object may carry or print key material."""

    def test_the_loaded_secret_never_appears_in_a_repr(self, secret_file: SecretFile) -> None:
        config = JwtAuthConfig(secret_path=secret_file("S" * 31 + "Z"), algorithms=("HS256",))

        assert "S" * 31 not in repr(config.keyring())

    def test_a_private_key_is_refused_in_public_keys(self) -> None:
        private = "-----BEGIN PRIVATE KEY-----\nMC4CAQAwBQYDK2VwBCIEI\n-----END PRIVATE KEY-----"
        with pytest.raises(ConfigError, match="private key"):
            JwtAuthConfig(public_keys={"k1": private}, algorithms=("EdDSA",))


class TestRsaKeySize:
    """RFC 7518 §3.3: an RSA key below 2048 bits is refused on both sides."""

    def test_a_short_published_key_is_refused(self) -> None:
        public = KeyMaterial.rsa(1024).public_pem

        with pytest.raises(ConfigError, match="1024-bit RSA"):
            JwtAuthConfig(public_keys={"k1": public}, algorithms=("RS256",))

    def test_a_short_typed_published_key_is_refused(self) -> None:
        weak = JwtPublicKey(alg="RS256", pem=KeyMaterial.rsa(1024).public_pem)
        with pytest.raises(ConfigError, match="1024-bit RSA"):
            JwtAuthConfig(public_keys={"k1": weak})

    def test_a_2048_bit_key_is_accepted(self) -> None:
        JwtAuthConfig(public_keys={"k1": KeyMaterial.rsa().public_pem}, algorithms=("RS256",))


class TestPublicKeyFit:
    """A key that cannot verify with its algorithm fails at startup, not per request."""

    def test_a_key_of_another_type_than_its_alg_is_refused(self) -> None:
        mismatched = JwtPublicKey(alg="RS256", pem=KeyMaterial.ed25519().public_pem)
        with pytest.raises(ConfigError, match=r"is a OKP key; none of \['RS256'\]"):
            JwtAuthConfig(public_keys={"k1": mismatched})

    def test_a_pem_text_key_keeps_only_the_algorithms_of_its_type(self) -> None:
        """The released form shares one list: an RSA key never takes EdDSA, nor the reverse."""
        rsa_public = KeyMaterial.rsa().public_pem
        config = JwtAuthConfig(
            public_keys={"rsa": rsa_public, "ed": KeyMaterial.ed25519().public_pem},
            algorithms=("RS256", "PS256", "EdDSA"),
        )

        keys = config.keyring()
        assert keys.pick("rsa").algorithms == ("RS256", "PS256")  # type: ignore[union-attr]
        assert keys.pick("ed").algorithms == ("EdDSA",)  # type: ignore[union-attr]

    def test_a_pem_text_key_that_fits_no_algorithm_is_refused(self) -> None:
        ed25519 = KeyMaterial.ed25519().public_pem
        with pytest.raises(ConfigError, match="is a OKP key; none of"):
            JwtAuthConfig(public_keys={"k1": ed25519}, algorithms=("RS256",))

    def test_the_keyring_holds_the_keys_as_checked(self) -> None:
        """Validation runs when the keyring is built, so a dict changed after
        construction cannot slip a weak key past the RSA floor."""
        config = JwtAuthConfig(
            public_keys={"k1": KeyMaterial.rsa().public_pem}, algorithms=("RS256",)
        )
        config.public_keys["k1"] = KeyMaterial.rsa(1024).public_pem

        with pytest.raises(ConfigError, match="1024-bit RSA"):
            JwtAuthenticator(config)

    def test_a_curve_must_match_its_algorithm(self) -> None:
        p384 = KeyMaterial.ec(ec.SECP384R1()).public_pem
        wrong_curve = JwtPublicKey(alg="ES256", pem=p384)
        with pytest.raises(ConfigError, match=r"is a P-384 key; none of \['ES256'\]"):
            JwtAuthConfig(public_keys={"k1": wrong_curve})
        JwtAuthConfig(public_keys={"k1": JwtPublicKey(alg="ES384", pem=p384)})

    def test_a_malformed_pem_is_refused_without_keeping_the_parser_error(self) -> None:
        broken = "-----BEGIN PUBLIC KEY-----\nnot base64\n-----END PUBLIC KEY-----"
        entry = JwtPublicKey(alg="EdDSA", pem=broken)
        with pytest.raises(ConfigError, match="is not a PEM or OpenSSH public key") as refused:
            JwtAuthConfig(public_keys={"k1": entry})

        assert refused.value.__cause__ is None
        assert refused.value.__context__ is None


class TestReadErrorsKeepNothing:
    """``from None`` hides a cause but keeps ``__context__``: the bytes must not travel."""

    def test_an_undecodable_secret_file_keeps_no_context(self, secret_file: SecretFile) -> None:
        config = JwtAuthConfig(
            secret_path=secret_file(b"\xff\xfe-binary-secret-of-many-bytes-long-enough"),
            algorithms=("HS256",),
        )

        with pytest.raises(ConfigError, match="Could not read") as refused:
            JwtAuthenticator(config)

        assert refused.value.__cause__ is None
        assert refused.value.__context__ is None


class TestPublicKeyForms:
    def test_the_two_forms_never_mix(self) -> None:
        public = KeyMaterial.ed25519().public_pem
        typed = JwtPublicKey(alg="EdDSA", pem=public)
        with pytest.raises(ConfigError, match="not both"):
            JwtAuthConfig(
                public_keys={"a": public, "b": typed},
                algorithms=("EdDSA",),
            )

    def test_algorithms_beside_typed_keys_is_refused(self) -> None:
        public = KeyMaterial.ed25519().public_pem
        typed = JwtPublicKey(alg="EdDSA", pem=public)
        with pytest.raises(ConfigError, match="remove it"):
            JwtAuthConfig(public_keys={"a": typed}, algorithms=("EdDSA",))

    def test_pem_text_keys_need_algorithms(self) -> None:
        public = KeyMaterial.ed25519().public_pem
        with pytest.raises(ConfigError, match="non-empty 'algorithms'"):
            JwtAuthConfig(public_keys={"a": public})

    def test_a_public_key_never_takes_a_symmetric_algorithm(self) -> None:
        public = KeyMaterial.ed25519().public_pem
        with pytest.raises(ConfigError, match="needs a 'secret'"):
            JwtPublicKey(alg="HS256", pem=public)

    def test_a_public_key_object_never_holds_private_material(self) -> None:
        private = KeyMaterial.ed25519().private_pem
        with pytest.raises(ConfigError, match="holds a private key"):
            JwtPublicKey(alg="EdDSA", pem=private)

    def test_the_typed_form_decodes_from_yaml_values(self) -> None:

        public = KeyMaterial.ed25519().public_pem
        config = convert_config(
            {"public_keys": {"a": {"alg": "EdDSA", "pem": public}}}, JwtAuthConfig, strict=True
        )
        assert config.public_keys == {"a": JwtPublicKey(alg="EdDSA", pem=public)}

    def test_an_openssh_rsa_key_cannot_slip_under_the_size_floor(self) -> None:
        """An OpenSSH key is parsed like a PEM one, so the 2048-bit floor holds."""
        ssh = KeyMaterial.rsa(1024).openssh()
        typed = JwtPublicKey(alg="RS256", pem=ssh)
        with pytest.raises(ConfigError, match="1024-bit RSA"):
            JwtAuthConfig(public_keys={"a": typed})
        with pytest.raises(ConfigError, match="1024-bit RSA"):
            JwtAuthConfig(public_keys={"a": ssh}, algorithms=("RS256",))

    def test_a_released_openssh_public_key_still_loads(self) -> None:
        """The released verifier accepted OpenSSH lines through PyJWT; they still load."""
        keys = JwtAuthConfig(
            public_keys={"a": KeyMaterial.rsa().openssh()}, algorithms=("RS256",)
        ).keyring()
        assert keys.pick("a").algorithms == ("RS256",)  # type: ignore[union-attr]

    @pytest.mark.parametrize("kid", [1, ["a"], {"k": "a"}])
    async def test_a_kid_that_is_not_a_string_matches_nothing(
        self, kid: object, sign: SignToken, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        material = KeyMaterial.ed25519()
        authenticator = JwtAuthenticator(
            JwtAuthConfig(public_keys={"1": JwtPublicKey(alg="EdDSA", pem=material.public_pem)})
        )
        signed = sign(material.private_key, "EdDSA")
        _, payload, signature = signed.split(".")
        header = json.dumps({"alg": "EdDSA", "typ": "JWT", "kid": kid}).encode()
        forged = base64.urlsafe_b64encode(header).rstrip(b"=").decode()

        assert await authenticator.authenticate(bearer(f"{forged}.{payload}.{signature}")) is None


class TestKeyMaterialIsNeverASharedSecret:
    """Whoever holds a published key could sign HS tokens with it (RFC 8725 §2.1)."""

    @pytest.mark.parametrize(
        "material",
        [
            "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl x",
            "ecdsa-sha2-nistp256 AAAAE2VjZHNhLXNoYTItbmlzdHAyNTYAAAAIbmlzdHAyNTYAAABBBP x",
            '{"kty": "RSA", "n": "0vx7agoebGcQSuuPiLJXZptN9nndrQmbX", "e": "AQAB"}',
        ],
    )
    def test_an_openssh_key_or_a_jwk_is_refused(self, material: str) -> None:
        secret = Secret(material)
        with pytest.raises(ConfigError, match="not a shared secret; HS256"):
            JwtAuthConfig(secret=secret, algorithms=("HS256",))


class TestOpenSshPublicKeys:
    async def test_a_comment_naming_a_private_key_is_still_a_public_key(
        self, sign: SignToken, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        """The released verifier accepted it: only a PEM private header is refused."""
        material = KeyMaterial.ed25519()
        config = JwtAuthConfig(
            public_keys={"k": material.openssh("PRIVATE KEY")}, algorithms=("EdDSA",)
        )
        token = sign(material.private_key, "EdDSA", headers={"kid": "k"}, sub="u")
        identity = await JwtAuthenticator(config).authenticate(bearer(token))
        assert identity is not None
        assert identity.subject == "u"

    async def test_leading_whitespace_verifies_what_startup_checked(
        self, sign: SignToken, bearer: Callable[[str], RequestCredentials]
    ) -> None:
        """The checked key object verifies, so padding cannot split check and use."""
        material = KeyMaterial.ed25519()
        config = JwtAuthConfig(
            public_keys={"k": "\n  " + material.openssh()}, algorithms=("EdDSA",)
        )
        token = sign(material.private_key, "EdDSA", headers={"kid": "k"})
        assert await JwtAuthenticator(config).authenticate(bearer(token)) is not None

    def test_a_fido_sk_key_is_refused(self) -> None:
        """An ``sk-`` key signs another message format: it could never verify a JWT."""
        fido = "sk-ssh-ed25519@openssh.com AAAAGnNrLXNzaC1lZDI1NTE5QG9wZW5zc2guY29t x"
        with pytest.raises(ConfigError, match="is not a PEM or OpenSSH public key"):
            JwtAuthConfig(public_keys={"k": fido}, algorithms=("EdDSA",))


class TestDerKeyIsNeverASharedSecret:
    """A provider's bare base64 public key would let anyone mint HS tokens."""

    def test_rsa_ec_and_ed25519_public_keys_are_refused(self) -> None:
        for material in (
            KeyMaterial.rsa(),
            KeyMaterial.ec(ec.SECP256R1()),
            KeyMaterial.ed25519(),
        ):
            secret = Secret(material.der_base64())
            with pytest.raises(ConfigError, match="not a shared secret"):
                JwtAuthConfig(secret=secret, algorithms=("HS256",))

    def test_a_random_base64_secret_is_still_a_secret(self) -> None:
        import secrets  # noqa: PLC0415

        secret = base64.b64encode(secrets.token_bytes(48)).decode()
        JwtAuthConfig(secret=Secret(secret), algorithms=("HS256",))


class TestOtherDerEncodingsAreRefused:
    def test_base64url_der_without_padding_is_refused(self) -> None:
        secret = Secret(KeyMaterial.ed25519().der_base64(urlsafe=True))
        with pytest.raises(ConfigError, match="not a shared secret"):
            JwtAuthConfig(secret=secret, algorithms=("HS256",))

    def test_an_encrypted_der_private_key_is_refused(self) -> None:
        secret = Secret(KeyMaterial.ed25519().encrypted_der_base64(b"passphrase"))
        with pytest.raises(ConfigError, match="not a shared secret"):
            JwtAuthConfig(secret=secret, algorithms=("HS256",))


class TestSecretPathErrors:
    """The released contract: a ConfigError naming ``secret_path``, never the path."""

    def test_a_blank_file_is_a_config_error(self, tmp_path: Path) -> None:
        blank = tmp_path / "blank"
        blank.write_text("\n")
        config = JwtAuthConfig(secret_path=str(blank), algorithms=("HS256",))
        with pytest.raises(ConfigError, match="'secret_path' is blank"):
            config.keyring()

    def test_an_unreadable_file_names_the_setting_not_the_path(self, tmp_path: Path) -> None:
        missing = str(tmp_path / "absent.key")
        config = JwtAuthConfig(secret_path=missing, algorithms=("HS256",))
        with pytest.raises(ConfigError, match="'secret_path': FileNotFoundError") as refused:
            config.keyring()
        assert missing not in str(refused.value)

    def test_a_cloud_uri_without_its_extra_names_what_to_install(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import loom.core.config.file as file_module  # noqa: PLC0415

        def missing_fsspec(_: str) -> str:
            raise ModuleNotFoundError("No module named 'fsspec'")

        monkeypatch.setattr(file_module, "read_text", missing_fsspec)
        config = JwtAuthConfig(secret_path="s3://keys/jwt", algorithms=("HS256",))
        with pytest.raises(ConfigError, match=r"loom-kernel\[config\]"):
            config.keyring()


class TestUnexpectedBackendError:
    async def test_an_unexpected_backend_error_refuses_the_token(
        self,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        sign: SignToken,
        bearer: Callable[[str], RequestCredentials],
    ) -> None:
        """Fail closed, logging the error type only: the traceback would hold the key."""
        authenticator = JwtAuthenticator(
            JwtAuthConfig(secret=Secret("k" * 32), algorithms=("HS256",))
        )
        token = sign("k" * 32)

        def broken(*_: object, **__: object) -> dict[str, Any]:
            raise RuntimeError("backend detail")

        monkeypatch.setattr(authenticator._jwt, "decode", broken)
        with caplog.at_level("DEBUG"):
            assert await authenticator.authenticate(bearer(token)) is None
        assert all(r.exc_info is None for r in caplog.records)
        assert "backend detail" not in caplog.text
