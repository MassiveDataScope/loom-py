"""JWT keys: the supported algorithms and the rules every key must meet.

The one place each rule lives, shared by the verifier and the issuer so a
hardening applied to one cannot miss the other: the algorithm is supported and
of the key's family, an HMAC secret is at least its hash, an RSA key at least
2048 bits, a PEM key is never a shared secret, and a public key never carries
private material. The keyring here is what a verifier picks a token's key from.
"""

from __future__ import annotations

import base64
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from types import ModuleType
from typing import Any, Final, Protocol

from loom.core.config.errors import ConfigError
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Secret

_FORBIDDEN_ALGORITHM = "none"


class JwtAlgorithm(StrEnum):
    """An algorithm this framework signs and verifies with; ``none`` is never one."""

    EDDSA = "EdDSA"
    ES256 = "ES256"
    ES384 = "ES384"
    ES512 = "ES512"
    HS256 = "HS256"
    HS384 = "HS384"
    HS512 = "HS512"
    PS256 = "PS256"
    PS384 = "PS384"
    PS512 = "PS512"
    RS256 = "RS256"
    RS384 = "RS384"
    RS512 = "RS512"

    def __repr__(self) -> str:
        """The value, as configured: a config repr reads the same decoded or built in code."""
        return repr(self.value)

    @classmethod
    def from_setting(cls, value: str, *, setting: str) -> JwtAlgorithm:
        """The algorithm *value* names, refusing ``none`` and anything unsupported at startup.

        The type already refuses them when the settings are decoded; this covers
        the settings built in code, which a struct does not type-check.

        Raises:
            ConfigError: When *value* is ``none`` in any case, or not a member.
        """
        if value.lower() == _FORBIDDEN_ALGORITHM:
            raise ConfigError("The 'none' JWT algorithm is always forbidden.")
        if value not in SUPPORTED_ALGORITHMS:
            raise ConfigError(
                f"{setting} {value!r} is not supported. "
                f"Choose one of: {', '.join(sorted(SUPPORTED_ALGORITHMS))}."
            )
        return cls(value)

    @classmethod
    def for_shared_secret(cls, algorithms: tuple[str, ...], *, case: str) -> JwtAlgorithm:
        """The single HS algorithm a shared secret is used with (RFC 8725 §3.1).

        Raises:
            ConfigError: When *algorithms* is not exactly one HS algorithm.
        """
        if len(algorithms) != 1:
            raise ConfigError(f"JWT auth {case} signs with exactly one algorithm.")
        algorithm = cls(algorithms[0])
        algorithm.require_family(symmetric=True, case=case, instead="'public_keys'")
        return algorithm

    @classmethod
    def require_asymmetric(cls, algorithms: tuple[str, ...], *, case: str) -> None:
        """Refuse an HS algorithm for public keys.

        Raises:
            ConfigError: When one of *algorithms* is symmetric.
        """
        for algorithm in algorithms:
            cls(algorithm).require_family(symmetric=False, case=case, instead="'secret'")

    @property
    def is_symmetric(self) -> bool:
        """Whether this algorithm uses a shared secret: the HMAC table is the one list."""
        return self in _HMAC_MINIMUM_BYTES

    def require_family(self, *, symmetric: bool, case: str, instead: str) -> None:
        """Refuse this algorithm for a key of the other family; every key case shares the rule."""
        if self.is_symmetric != symmetric:
            raise ConfigError(f"JWT algorithm {self.value!r} needs {instead}, not {case}.")


SUPPORTED_ALGORITHMS: frozenset[str] = frozenset(algorithm.value for algorithm in JwtAlgorithm)
"""The values of :class:`JwtAlgorithm`, checked at startup rather than on the
first request: a typo like ``" HS256"`` would otherwise fail per-call."""

_HMAC_MINIMUM_BYTES: Final = {
    JwtAlgorithm.HS256: 32,
    JwtAlgorithm.HS384: 48,
    JwtAlgorithm.HS512: 64,
}
"""Smallest HMAC key per algorithm: the size of its hash, a MUST of RFC 7518 §3.2."""

_PEM_MARKER: Final = "-----BEGIN "
"""What every PEM key starts with: never the material of a shared secret."""

_PRIVATE_PEM: Final = re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----")
"""The header of a PEM private key, matched as a header: the words alone may
sit in an OpenSSH public key's free-text comment."""

_MIN_RSA_BITS: Final = 2048
"""Smallest RSA modulus accepted for signing or verifying: a MUST of RFC 7518 §3.3."""


@dataclass(frozen=True, slots=True)
class Key:
    """Key material and the only algorithms it verifies (RFC 8725 §3.1).

    ``material`` is the shared secret for HS*, or the public key already parsed
    and checked when it was loaded: the JWT library verifies with that object and never
    parses the text a second time, so what was checked is what verifies.
    """

    material: Any = field(repr=False)
    algorithms: tuple[str, ...]

    @classmethod
    def from_jwk(cls, jwk: Mapping[str, Any], algorithms: tuple[str, ...]) -> Key:
        """The key *jwk* publishes, with those of *algorithms* its ``alg`` allows.

        Raises:
            ConfigError: When it is not a public key for verifying signatures,
                fits none of *algorithms*, or is a weak RSA key.
        """
        setting = f"The published key {jwk.get('kid')!r}"
        operations = jwk.get("key_ops", ("verify",))
        try:
            parsed = load_pyjwt().PyJWK.from_dict(jwk).key
        except Exception:  # noqa: BLE001
            parsed = None
        is_public = hasattr(parsed, "public_bytes")
        if not is_public or jwk.get("use", "sig") != "sig" or "verify" not in operations:
            raise ConfigError(f"{setting} is not a public key for verifying signatures.")
        allowed = tuple(name for name in algorithms if name == jwk.get("alg", name))
        return JwtKeyMaterial(_public_pem(parsed), setting=setting).verifying_key(allowed)


class Keyring(Protocol):
    """The loaded keys of a verifier, picking the one that checks a token."""

    async def pick(self, key_id: str | None, /) -> Key | None:
        """The key for a token with this ``kid``, or ``None`` when none applies."""
        ...


@dataclass(frozen=True, slots=True)
class FixedKey:
    """One shared secret: every token is checked with it, whatever its ``kid``."""

    key: Key

    async def pick(self, _key_id: str | None, /) -> Key | None:
        return self.key


@dataclass(frozen=True, slots=True)
class KeySet:
    """Keys by ``kid``.

    Selection is explicit and never exhaustive: trying every key in turn would
    decouple each algorithm from its key, which is what makes algorithm
    confusion structurally impossible here.
    """

    keys: Mapping[str, Key]

    async def pick(self, key_id: str | None, /) -> Key | None:
        if key_id is not None:
            return self.keys.get(key_id) if isinstance(key_id, str) else None
        return next(iter(self.keys.values())) if len(self.keys) == 1 else None


class JwtPublicKey(LoomFrozenStruct, frozen=True, forbid_unknown_fields=True):
    """A public key and the one algorithm it verifies (RFC 8725 §3.1).

    The token cannot choose the algorithm: it is the key's. Rotating to
    another key type is one more entry under another ``kid``.

    Attributes:
        alg: The asymmetric algorithm this key verifies.
        pem: The PEM public key, written inline or read by its name under
            ``secrets`` with ``${secrets:<name>}``.
    """

    alg: JwtAlgorithm
    pem: Secret[str]

    def __post_init__(self) -> None:
        algorithm = JwtAlgorithm.from_setting(self.alg, setting="JWT public key 'alg'")
        algorithm.require_family(symmetric=False, case="a public key", instead="a 'secret'")
        JwtKeyMaterial(self.pem.reveal(), setting="A JWT public key").require_public_only()


@dataclass(frozen=True, slots=True)
class JwtKeyMaterial:
    """Key text from configuration, judged under the setting a refusal names instead.

    Every rule on key text lives here, shared by the verifier and the issuer.
    A refusal names the setting, the key type or the size, never the text, and
    the text stays out of the repr. Parser errors are dropped, never chained
    nor kept as context. An instance lives only while a rule runs and is never
    stored or encoded; ``repr=False`` hides the text from reprs and nothing more.

    Attributes:
        text: The key as configured: a shared secret, or PEM or OpenSSH text.
        setting: What a refusal names, such as ``JWT auth 'secret'``.
    """

    text: str = field(repr=False)
    setting: str

    @classmethod
    def from_public_keys_entry(cls, key_id: str, text: str) -> JwtKeyMaterial:
        """The material of one ``public_keys`` entry, named by its key id.

        Raises:
            ConfigError: When the key id or the text is blank.
        """
        if not key_id.strip() or not text.strip():
            raise ConfigError("JWT auth 'public_keys' entries need a key id and material.")
        return cls(text, setting=f"JWT auth 'public_keys' entry {key_id!r}")

    @classmethod
    def from_signing_key(cls, signing_key: Secret[str]) -> JwtKeyMaterial:
        """The material of an issuer's signing key."""
        return cls(signing_key.reveal(), setting="the JWT issuer signing key")

    def require_public_only(self) -> None:
        """Refuse text that holds a PEM private key: only the public half is published."""
        if _PRIVATE_PEM.search(self.text):
            raise ConfigError(f"{self.setting} holds a private key; publish only its public half.")

    def verifying_key(self, algorithms: tuple[str, ...]) -> Key:
        """The key with only those of *algorithms* it can verify with, checked at startup.

        A PEM-text entry shares one ``algorithms`` list with keys of other types,
        so each keeps the algorithms of its own type, never another's; a
        ``{alg, pem}`` entry brings exactly one. A key that fits none, or does not
        parse, would only fail on the first request: every valid token refused.

        Raises:
            ConfigError: When the text holds a private key, does not parse as a
                public key, fits none of *algorithms*, or is a weak RSA key.
        """
        self.require_public_only()
        parsed = self._public_key()
        return Key(parsed, self._fitting(parsed, algorithms))

    def require_hmac_strength(self, algorithm: JwtAlgorithm) -> None:
        """Refuse an HMAC key that is blank, a key, or shorter than its algorithm's hash.

        RFC 7518 §3.2 makes the hash size a MUST, so the rule holds in every
        environment. A trailing line break does not count: the key is used
        byte for byte, so the file must carry the full length without it.

        Raises:
            ConfigError: When the key is blank, a PEM, OpenSSH, DER or JWK key,
                or shorter than *algorithm*'s hash.
        """
        minimum = _HMAC_MINIMUM_BYTES[algorithm]
        if not self.text.strip():
            raise ConfigError(f"{self.setting} is blank.")
        if self._is_key():
            raise ConfigError(
                f"{self.setting} is a key (PEM, OpenSSH, DER or JWK), not a shared secret; "
                f"{algorithm} needs the raw secret."
            )
        if len(self.text.rstrip("\r\n").encode("utf-8")) < minimum:
            raise ConfigError(
                f"{self.setting} must be at least {minimum} bytes for {algorithm} "
                "(RFC 7518 section 3.2)."
            )

    def require_signs_with(self, algorithm: JwtAlgorithm) -> None:
        """Refuse a key that cannot sign with *algorithm*: a weak secret or private key.

        Raises:
            ConfigError: When a shared secret is too weak, or an asymmetric
                algorithm gets no strong PEM private key of its type.
        """
        if algorithm.is_symmetric:
            self.require_hmac_strength(algorithm)
            return
        if not _PRIVATE_PEM.search(self.text):
            raise ConfigError(f"{algorithm} needs a PEM private key as {self.setting}.")
        self._fitting(self._private_key().public_key(), (algorithm,))

    def derived_public_key(self) -> str:
        """The PEM public half of this private key; only it leaves this method.

        Raises:
            ConfigError: When the key cannot be parsed.
        """
        return _public_pem(self._private_key().public_key())

    def _fitting(self, key: Any, algorithms: tuple[str, ...]) -> tuple[str, ...]:
        """Those of *algorithms* that verify with this kind of key; an RSA one must be strong."""
        kind = _key_kind(key)
        fitting = tuple(alg for alg in algorithms if _ALGORITHM_KEY_KIND[alg] == kind)
        if not fitting:
            raise ConfigError(
                f"{self.setting} is a {kind} key; none of {list(algorithms)} verifies with it."
            )
        if kind == "RSA":
            self._require_rsa_bits(key.key_size)
        return fitting

    def _public_key(self) -> Any:
        """The parsed PEM or OpenSSH public key."""
        from cryptography.hazmat.primitives import serialization  # noqa: PLC0415

        text = self.text.strip()
        load = (
            serialization.load_ssh_public_key
            if text.startswith(_SSH_PUBLIC_PREFIXES)
            else serialization.load_pem_public_key
        )
        parsed = _attempt(load, text.encode())
        if parsed is None:
            raise ConfigError(f"{self.setting} is not a PEM or OpenSSH public key.")
        return parsed

    def _private_key(self) -> Any:
        """The parsed, unencrypted PEM private key."""
        from cryptography.hazmat.primitives import serialization  # noqa: PLC0415

        parsed = _attempt(
            lambda pem: serialization.load_pem_private_key(pem, password=None), self.text.encode()
        )
        if parsed is None:
            raise ConfigError(f"{self.setting} is not an unencrypted PEM private key.")
        return parsed

    def _require_rsa_bits(self, bits: int) -> None:
        """Refuse an RSA key below 2048 bits (RFC 7518 §3.3), naming the size, never the key."""
        if bits < _MIN_RSA_BITS:
            raise ConfigError(
                f"{self.setting} is a {bits}-bit RSA key; at least {_MIN_RSA_BITS} bits "
                "are required (RFC 7518 section 3.3)."
            )

    def _is_key(self) -> bool:
        """A PEM block, an OpenSSH key line, a JWK or a base64 DER key: never a shared secret."""
        text = self.text.strip()
        return (
            _PEM_MARKER in text
            or text.startswith(_SSH_PREFIXES)
            or (text.startswith("{") and '"kty"' in text)
            or self._is_der_key()
        )

    def _is_der_key(self) -> bool:
        """Whether the text is a key or certificate in bare base64 DER.

        Identity providers publish public keys this way, with no PEM header
        (Keycloak's realm ``public_key``). A random base64 secret decodes to bytes
        no DER parser accepts, so it is never mistaken for one.
        """
        der = _base64_bytes("".join(self.text.split()))
        if der is None:
            return False

        from cryptography import x509  # noqa: PLC0415
        from cryptography.hazmat.primitives import serialization  # noqa: PLC0415

        loaders = (
            serialization.load_der_public_key,
            _load_der_private,
            x509.load_der_x509_certificate,
        )
        return any(_attempt(load, der) is not None for load in loaders)


_ALGORITHM_KEY_KIND: Final[Mapping[str, str]] = {
    **dict.fromkeys(
        (
            JwtAlgorithm.RS256,
            JwtAlgorithm.RS384,
            JwtAlgorithm.RS512,
            JwtAlgorithm.PS256,
            JwtAlgorithm.PS384,
            JwtAlgorithm.PS512,
        ),
        "RSA",
    ),
    JwtAlgorithm.ES256: "P-256",
    JwtAlgorithm.ES384: "P-384",
    JwtAlgorithm.ES512: "P-521",
    JwtAlgorithm.EDDSA: "OKP",
}
"""The key each asymmetric algorithm verifies with (RFC 7518 §3, RFC 8037)."""

_CURVE_KIND: Final = {"secp256r1": "P-256", "secp384r1": "P-384", "secp521r1": "P-521"}

_SSH_PUBLIC_PREFIXES: Final = ("ssh-", "ecdsa-sha2-")
"""OpenSSH public key lines a JWT can verify with, accepted next to PEM as the
released verifier did. FIDO ``sk-`` keys sign another message format and never
verify a JWT, so they are not among them."""

_SSH_PREFIXES: Final = (*_SSH_PUBLIC_PREFIXES, "sk-")
"""Every OpenSSH key line: none of them is ever a shared secret."""

_URLSAFE_BASE64: Final = re.compile(r"[A-Za-z0-9_-]+={0,2}")


def _attempt(load: Any, data: bytes) -> Any | None:
    """What *load* parses from *data*, or ``None`` when it refuses it.

    The one place a parser error is swallowed: it is never chained nor kept as
    context, since parser messages and ``UnicodeDecodeError.object`` can carry
    key material. Callers raise their own error, outside any handler.
    """
    from cryptography.exceptions import UnsupportedAlgorithm  # noqa: PLC0415

    try:
        return load(data)
    except (ValueError, TypeError, UnsupportedAlgorithm):
        return None


def _key_kind(key: Any) -> str:
    """``RSA``, the curve of an EC key, ``OKP`` for Ed25519/Ed448, or the type name."""
    from cryptography.hazmat.primitives.asymmetric import ec, ed448, ed25519, rsa  # noqa: PLC0415

    if isinstance(key, rsa.RSAPublicKey):
        return "RSA"
    if isinstance(key, ec.EllipticCurvePublicKey):
        return _CURVE_KIND.get(key.curve.name, key.curve.name)
    if isinstance(key, (ed25519.Ed25519PublicKey, ed448.Ed448PublicKey)):
        return "OKP"
    return type(key).__name__


def _base64_bytes(text: str) -> bytes | None:
    """*text* decoded as standard or URL-safe base64, padded or not, else ``None``."""
    padded = text + "=" * (-len(text) % 4)
    try:
        return base64.b64decode(padded, validate=True)
    except ValueError:
        pass
    if not _URLSAFE_BASE64.fullmatch(padded):
        return None
    return base64.urlsafe_b64decode(padded)


def _load_der_private(der: bytes) -> object:
    """A DER private key; an encrypted one counts as a key, not as random bytes."""
    from cryptography.hazmat.primitives import serialization  # noqa: PLC0415

    try:
        return serialization.load_der_private_key(der, password=None)
    except TypeError:
        return der


_PYJWT_HINT: Final = (
    "JWT authentication requires the optional dependency 'pyjwt'. "
    "Install it with: pip install 'loom-kernel[jwt]'"
)


def _public_pem(public_key: Any) -> str:
    """The PEM text of a parsed public key."""
    from cryptography.hazmat.primitives import serialization  # noqa: PLC0415

    pem: bytes = public_key.public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    return pem.decode()


def load_pyjwt() -> ModuleType:
    """Import and return :mod:`jwt`, failing fast with an actionable hint.

    The import is local on purpose: ``pyjwt`` is an optional extra, and
    resolving it at authenticator construction turns a missing dependency into
    a startup error instead of a broken API at first request.

    Returns:
        The imported ``jwt`` module.

    Raises:
        ImportError: If ``pyjwt`` is not installed.
    """
    try:
        import jwt
    except ImportError as exc:
        raise ImportError(_PYJWT_HINT) from exc
    return jwt


__all__ = ["JwtAlgorithm", "JwtPublicKey"]
