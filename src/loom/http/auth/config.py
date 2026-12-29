"""Configuration for the native stateless JWT authentication middleware.

Where a key comes from is the configurator's business: ``${secrets:<name>}``
reads one declared under ``secrets`` (an SSM parameter, a Secrets Manager
secret or a ``file``), and a secret
lands in a :class:`~loom.core.model.redaction.Secret` that no repr, log or dump
shows. These settings only judge the key they are given: its algorithm, its
family and its strength.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, ClassVar, Final
from urllib.parse import urlsplit

from loom.core.config.errors import ConfigError
from loom.core.errors import InvalidValue
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Secret
from loom.http.auth._jwks import RemoteKeySet
from loom.http.auth.keys import (
    FixedKey,
    JwtAlgorithm,
    JwtKeyMaterial,
    JwtPublicKey,
    Key,
    Keyring,
    KeySet,
)

MAX_LEEWAY_SECONDS: Final = 300
"""Largest clock-skew tolerance a verifier accepts: RFC 7519 §4.1.4 asks for a
small leeway, and a larger one quietly extends every token's lifetime."""

MAX_ISSUER_TTL_SECONDS = 3600
"""Ceiling for a minted token: signing is reading, so a long-lived token is a
standing grant that stateless verification cannot revoke."""

DEFAULT_SUBJECT_CLAIM: Final = "sub"
"""The claim naming the caller unless the settings name another one."""

RESERVED_CLAIMS: frozenset[str] = frozenset({"iss", "sub", "aud", "exp", "nbf", "iat", "jti"})

ATTRIBUTE_CLAIM_PREFIX = "attr_"
"""Namespace every issued attribute travels under.

The issuer cannot know how a verifier is configured, so an attribute emitted
under its own name could be read as that verifier's roles claim — privilege
escalation from a value the caller controls. Prefixing removes the possibility
instead of trying to detect it. Reading strips the prefix, and unprefixed custom
claims keep working, so tokens minted elsewhere are unaffected.
"""


def _require_not_blank(
    owner: str, *, required_claims: Mapping[str, str] | None = None, **values: str | None
) -> None:
    """Refuse an optional setting that is set but blank, naming the first one."""
    claims = {f"required_claims.{name}": text for name, text in (required_claims or {}).items()}
    for name, value in {**values, **claims}.items():
        if value is not None and not value.strip():
            raise ConfigError(f"{owner} {name!r} must not be blank when set.")


@dataclass(frozen=True, slots=True)
class _SharedSecret:
    """A symmetric key already in memory, used with exactly one HS algorithm."""

    secret: Secret[str]

    def check(self, algorithms: tuple[str, ...]) -> None:
        algorithm = JwtAlgorithm.for_shared_secret(algorithms, case="'secret'")
        JwtKeyMaterial(self.secret.reveal(), setting="JWT auth 'secret'").require_hmac_strength(
            algorithm
        )

    def load(self, algorithms: tuple[str, ...]) -> Keyring:
        self.check(algorithms)
        return FixedKey(Key(self.secret.reveal(), algorithms))


@dataclass(frozen=True, slots=True)
class _PublicKeys:
    """Public keys by ``kid``: each one with its own algorithm, or all with ``algorithms``.

    A :class:`JwtPublicKey` names its algorithm, so ``algorithms`` would be a
    second place saying it and is refused. A bare PEM, the released form,
    takes the algorithms of ``algorithms`` that fit its type. The two never
    mix: one rule per configuration. Loading validates, so the keyring holds
    the keys as they were checked, whatever happened to the dict before.
    """

    keys: Mapping[str, str | JwtPublicKey]

    def check(self, algorithms: tuple[str, ...]) -> None:
        self.load(algorithms)

    def load(self, algorithms: tuple[str, ...]) -> KeySet:
        self._require_one_form(algorithms)
        JwtAlgorithm.require_asymmetric(algorithms, case="'public_keys'")
        return KeySet({kid: self._key(kid, algorithms) for kid in self.keys})

    def _require_one_form(self, algorithms: tuple[str, ...]) -> None:
        """Exactly one place names the algorithms: each ``{alg, pem}`` entry, or the shared list."""
        if self._is_typed():
            if algorithms:
                raise ConfigError(
                    "JWT auth 'algorithms' is set by each 'public_keys' entry's 'alg'; remove it."
                )
        elif not algorithms:
            raise ConfigError("JWT auth requires a non-empty 'algorithms' allowlist.")

    def _is_typed(self) -> bool:
        """Whether every entry is a ``JwtPublicKey``, refusing a mix of the two forms."""
        forms = {isinstance(entry, JwtPublicKey) for entry in self.keys.values()}
        if len(forms) > 1:
            raise ConfigError(
                "JWT auth 'public_keys' entries are all '{alg, pem}' or all PEM text, not both."
            )
        return forms == {True}

    def _key(self, key_id: str, algorithms: tuple[str, ...]) -> Key:
        """The checked key of entry *key_id*: its own algorithm, or those of *algorithms*."""
        entry = self.keys[key_id]
        text, accepted = (
            (entry.pem.reveal(), (entry.alg,))
            if isinstance(entry, JwtPublicKey)
            else (entry, algorithms)
        )
        return JwtKeyMaterial.from_public_keys_entry(key_id, text).verifying_key(accepted)


@dataclass(frozen=True, slots=True)
class _PublishedKeys:
    """The keys an identity provider publishes at *url*, read when a token needs them."""

    url: str

    def check(self, algorithms: tuple[str, ...]) -> None:
        if not self._is_plain_https():
            raise ConfigError("JWT auth 'jwks_url' must be an https URL without credentials.")
        if not algorithms:
            raise ConfigError("JWT auth requires a non-empty 'algorithms' allowlist.")
        JwtAlgorithm.require_asymmetric(algorithms, case="'jwks_url'")

    def load(self, algorithms: tuple[str, ...]) -> Keyring:
        return RemoteKeySet(self.url, algorithms)

    def _is_plain_https(self) -> bool:
        try:
            parts = urlsplit(self.url)
            has_host = bool(parts.hostname) and parts.port != 0
        except ValueError:
            return False
        return parts.scheme == "https" and has_host and "@" not in parts.netloc


class TokenProvider(StrEnum):
    """An identity provider whose access tokens loom knows how to recognise."""

    COGNITO = "cognito"

    @property
    def algorithms(self) -> tuple[JwtAlgorithm, ...]:
        """What it signs its tokens with."""
        return (JwtAlgorithm.RS256,)

    def jwks_url(self, issuer: str) -> str:
        """Where the pool named *issuer* publishes its keys."""
        return f"{issuer}/.well-known/jwks.json"

    def access_claims(self, client: str) -> dict[str, str]:
        """What marks an access token of *client*, which carries no ``aud`` by default."""
        return {"token_use": "access", "client_id": client}


class _TokenRules(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Whose tokens a service accepts and what it reads in them, whoever verifies them."""

    provider: TokenProvider | None = None
    client: str | None = None
    audience: str | None = None
    required_claims: dict[str, str] = {}
    subject_claim: str = DEFAULT_SUBJECT_CLAIM
    roles_claim: str | None = None

    @property
    def expected_claims(self) -> dict[str, str]:
        """The claims a token must carry with exactly this text."""
        if self.provider is None or self.client is None:
            return self.required_claims
        return {**self.required_claims, **self.provider.access_claims(self.client)}

    @property
    def names_recipient(self) -> bool:
        """Whether a token minted for another application is refused."""
        return self.audience is not None or self.client is not None

    def _validate_rules(self, owner: str, issuer: str | None) -> None:
        _require_not_blank(
            owner,
            required_claims=self.required_claims,
            subject_claim=self.subject_claim,
            roles_claim=self.roles_claim,
            audience=self.audience,
            client=self.client,
            issuer=issuer,
        )
        if (self.provider is None) != (self.client is None):
            raise ConfigError(f"{owner} 'provider' and 'client' must be set together.")
        if any(self.expected_claims[name] != text for name, text in self.required_claims.items()):
            raise ConfigError(f"{owner} 'required_claims' contradicts what 'provider' requires.")


class JwtAuthConfig(_TokenRules, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Validated settings of the built-in JWT verifier.

    Binds from the ``app.rest.auth.jwt`` config section.  Validation runs on
    construction (fail-fast): exactly one key source, each algorithm fit for
    its key.

    Attributes:
        provider: The identity provider that signs the tokens, such as
            ``cognito``. It settles the keys, the algorithm and the claims
            that mark an access token, from ``issuer`` and ``client``.
        client: The app client whose access tokens are accepted, with ``provider``.
        secret: The shared secret for symmetric algorithms (HS*), resolved by
            a placeholder such as ``${secrets:<name>}``. A
            :class:`~loom.core.model.redaction.Secret`, so no repr, log or dump
            shows it. Takes exactly one algorithm in ``algorithms``.
        public_keys: Public keys for asymmetric algorithms (RS*/PS*/ES*/EdDSA),
            keyed by the ``kid`` that selects them. Each entry is a
            :class:`JwtPublicKey` naming its own algorithm, or, in the released
            form, PEM or OpenSSH text that takes those of ``algorithms``
            fitting its key type.
        jwks_url: The ``https`` URL where the identity provider publishes its
            public keys. They are read on the first token, kept in memory and
            read again when they are old or a token names a new ``kid``.
        algorithms: Accepted algorithms for ``secret``, ``jwks_url`` and PEM
            text entries. Refused with :class:`JwtPublicKey` entries, which name
            their own.  The ``none`` algorithm is always forbidden.
        audience: Expected ``aud`` claim.  Validated when set; a deployed API
            must set it or ``client`` (deploy check ``loom.rest.E002``).
        issuer: Expected ``iss`` claim.  Validated when set; a deployed API
            must set it (deploy check ``loom.rest.E003``).
        leeway_seconds: Clock-skew tolerance applied to time-based claims, at
            most :data:`MAX_LEEWAY_SECONDS`.
        accepted_types: Accepted values of the token's ``typ`` header, compared
            case-insensitively and without an ``application/`` prefix; empty
            accepts any. Set ``("at+jwt",)`` for an RFC 9068 access-token IdP,
            so an ID token cannot pass as an access token.
        required_claims: Claims the token must carry with exactly this text,
            for example ``{"token_use": "access"}`` for a provider that marks
            its access tokens with a claim.
        subject_claim: Name of the verified claim that becomes the identity's
            subject. A token without it is refused.
        roles_claim: Name of the verified claim carrying the roles the caller
            is authorized to use.  Consumed by the SQL endpoint: the effective
            roles are the claim values intersected with the connection
            allowlist, and the request body can only narrow that set.

    Raises:
        ConfigError: If key sources, algorithms, leeway, or the roles claim
            name are invalid.

    Example YAML::

        app:
          rest:
            auth:
              jwt:
                public_keys:
                  "2026-08": {alg: EdDSA, pem: "${secrets:jwt_2026_08}"}
                audience: my-api
                issuer: my-gateway
                roles_claim: loom_sql_roles
    """

    secret: Secret[str] | None = None
    public_keys: dict[str, str | JwtPublicKey] = {}
    jwks_url: str | None = None
    algorithms: tuple[JwtAlgorithm, ...] = ()
    issuer: str | None = None
    leeway_seconds: int = 0
    accepted_types: tuple[str, ...] = ()

    def __repr__(self) -> str:
        return (
            f"JwtAuthConfig(provider={self.provider!r},"
            f" client={self.client!r},"
            f" secret={self.secret!r},"
            f" public_keys={sorted(self.public_keys)!r},"
            f" jwks_url={self.jwks_url!r},"
            f" algorithms={self.algorithms!r},"
            f" audience={self.audience!r},"
            f" issuer={self.issuer!r},"
            f" leeway_seconds={self.leeway_seconds!r},"
            f" accepted_types={self.accepted_types!r},"
            f" required_claims={self.required_claims!r},"
            f" subject_claim={self.subject_claim!r},"
            f" roles_claim={self.roles_claim!r})"
        )

    @classmethod
    def for_issuer(
        cls,
        issuer: JwtIssuerConfig,
        *,
        previous_keys: Mapping[str, JwtPublicKey] | None = None,
        leeway_seconds: int = 0,
    ) -> JwtAuthConfig:
        """Build the verifier of the tokens *issuer* mints.

        For the service that both issues and verifies. Every value that must
        match comes from *issuer*, so the two cannot drift: the algorithm,
        audience, issuer, roles claim and ``typ``, and the key. An asymmetric
        key publishes only its derived public half under ``issuer.kid``; a
        symmetric one is the same secret.

        Args:
            issuer: Settings of the issuer whose tokens are verified.
            previous_keys: Public keys of earlier ``kid`` values, kept published
                for one rotation window, each with its own algorithm. Reusing
                ``issuer.kid`` is refused: the derived key cannot be overridden.
            leeway_seconds: Clock-skew tolerance, at most :data:`MAX_LEEWAY_SECONDS`.

        Returns:
            A validated ``JwtAuthConfig``.

        Raises:
            ConfigError: When an asymmetric issuer has no ``kid``, previous keys
                come with a symmetric one, ``previous_keys`` reuses the ``kid``,
                or the signing key cannot be parsed. Parser errors are dropped,
                never chained or kept as context.
        """
        return cls(
            **issuer.verifier_keys(previous_keys or {}),
            audience=issuer.audience,
            issuer=issuer.issuer,
            roles_claim=issuer.roles_claim,
            accepted_types=(issuer.typ,) if issuer.typ else (),
            leeway_seconds=leeway_seconds,
        )

    @property
    def _key_source(self) -> _SharedSecret | _PublicKeys | _PublishedKeys:
        """The configured key, as the object that knows how to check and load it."""
        if self.secret is not None:
            return _SharedSecret(self.secret)
        if self.provider is not None and self.issuer is not None:
            return _PublishedKeys(self.provider.jwks_url(self.issuer))
        if self.jwks_url is not None:
            return _PublishedKeys(self.jwks_url)
        return _PublicKeys(self.public_keys)

    @property
    def _signing_algorithms(self) -> tuple[JwtAlgorithm, ...]:
        return self.algorithms if self.provider is None else self.provider.algorithms

    def __post_init__(self) -> None:
        self._validate_keys()
        if not 0 <= self.leeway_seconds <= MAX_LEEWAY_SECONDS:
            raise ConfigError(f"JWT auth 'leeway_seconds' must be in 0..{MAX_LEEWAY_SECONDS}.")
        if any(not kind.strip() for kind in self.accepted_types):
            raise ConfigError("JWT auth 'accepted_types' entries must not be blank.")
        self._validate_rules("JWT auth", self.issuer)

    def _validate_keys(self) -> None:
        """One key source and supported algorithms, each fit for that key."""
        sources = (self.secret, self.public_keys or None, self.jwks_url, self.provider)
        if sum(source is not None for source in sources) != 1:
            raise ConfigError(
                "JWT auth requires exactly one of 'secret', 'public_keys', 'jwks_url' "
                "or 'provider'."
            )
        if self.provider is not None and (self.algorithms or self.issuer is None):
            raise ConfigError("JWT auth 'provider' requires 'issuer' and settles 'algorithms'.")
        for algorithm in self.algorithms:
            JwtAlgorithm.from_setting(algorithm, setting="JWT auth 'algorithms' entry")
        self._key_source.check(self._signing_algorithms)

    def keyring(self) -> Keyring:
        """Load the keys a verifier checks tokens with, once, when it is built.

        A rotated secret therefore takes a restart, as any resolved value does.

        Raises:
            ConfigError: When a key cannot be parsed or is shorter than its
                algorithm's hash.
        """
        return self._key_source.load(self._signing_algorithms)


class JwtIssuerConfig(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Validated settings for :class:`~loom.http.auth.issuer.JwtIssuer`.

    Separate from :class:`JwtAuthConfig` on purpose, and not a few extra fields
    on it: a service that only verifies must have no configuration path through
    which signing material can land in its process.  The fields diverge anyway —
    one algorithm instead of an allowlist, ``audience`` and ``issuer`` mandatory
    rather than optional, a lifetime the verifier has no use for.

    Attributes:
        signing_key: The key, as a :class:`~loom.core.model.redaction.Secret`
            that no repr, log or dump shows: a PEM private key for RS*, PS*,
            ES* and EdDSA, a secret of at least the hash size for HS*. Bound
            from configuration, a placeholder resolves it, for example
            ``${secrets:jwt}`` with ``secrets.jwt: {file: /run/secrets/jwt.pem}``.
            A shared secret means every service that verifies can also mint.
        algorithm: The single algorithm tokens are signed with. Issuing chooses
            one; only verification negotiates an allowlist.
        audience: ``aud`` stamped on every token. Mandatory: a token without an
            audience is valid at any service that shares the key.
        issuer: ``iss`` stamped on every token. Mandatory.
        roles_claim: Claim carrying the caller roles. Mandatory, and never a
            registered claim: an issuer that does not own that name lets an
            attribute impersonate it. An identity without roles is refused.
        ttl_seconds: Lifetime of a minted token, in ``1..MAX_ISSUER_TTL_SECONDS``,
            and the ceiling for any per-call override.
        kid: Key identifier stamped on the token header, so a verifier can
            select the right key during a rotation overlap.
        typ: ``typ`` header stamped on every token, for example
            ``at+jwt`` (RFC 9068 §2.1) so a verifier with ``accepted_types``
            accepts them. ``None`` leaves PyJWT's default ``JWT``.

    Raises:
        TypeError: If the signing key is not a ``Secret``.
        ConfigError: If the signing key does not fit the algorithm, or the
            algorithm, audience, issuer, roles claim or lifetime are invalid.

    Example::

        config = JwtIssuerConfig(
            signing_key=Secret(Path("/run/secrets/jwt.pem").read_text()),
            algorithm=JwtAlgorithm.EDDSA,
            audience="my-api",
            issuer="my-gateway",
            roles_claim="loom_sql_roles",
            kid="2026-08",
        )
    """

    signing_key: Secret[str]
    algorithm: JwtAlgorithm
    audience: str
    issuer: str
    roles_claim: str
    ttl_seconds: int = 900
    kid: str | None = None
    typ: str | None = None

    def __post_init__(self) -> None:
        algorithm = JwtAlgorithm.from_setting(self.algorithm, setting="JWT issuer 'algorithm'")
        JwtKeyMaterial.from_signing_key(self.signing_key).require_signs_with(algorithm)
        self._validate_claims()

    def verifier_keys(self, previous: Mapping[str, JwtPublicKey]) -> dict[str, Any]:
        """The key settings of the verifier of these tokens: the secret, or the public half.

        Args:
            previous: Public keys of earlier ``kid`` values, kept published.

        Raises:
            ConfigError: When *previous* comes with a symmetric key, an
                asymmetric issuer has no ``kid``, or *previous* reuses it.
        """
        algorithm = JwtAlgorithm(self.algorithm)
        if algorithm.is_symmetric:
            if previous:
                raise ConfigError("previous_keys apply to an asymmetric issuer only.")
            return {"secret": self.signing_key, "algorithms": (self.algorithm,)}
        if self.kid is None:
            raise ConfigError("for_issuer needs the issuer 'kid' to publish its public key.")
        if self.kid in previous:
            raise ConfigError(
                f"previous_keys reuses the issuer kid {self.kid!r}; "
                "the derived key cannot be overridden."
            )
        derived_pem = JwtKeyMaterial.from_signing_key(self.signing_key).derived_public_key()
        return {
            "public_keys": {
                self.kid: JwtPublicKey(alg=algorithm, pem=Secret(derived_pem)),
                **previous,
            }
        }

    def _require_usable_roles_claim(self) -> None:
        if not self.roles_claim or not self.roles_claim.strip():
            raise ConfigError("JWT issuer requires a non-blank 'roles_claim'.")
        if self.roles_claim in RESERVED_CLAIMS:
            raise ConfigError(
                f"JWT issuer 'roles_claim' {self.roles_claim!r} is a registered claim: "
                "the token would carry no roles and raise nothing."
            )

    def _validate_claims(self) -> None:
        if not self.audience.strip() or not self.issuer.strip():
            raise ConfigError("JWT issuer requires a non-blank 'audience' and 'issuer'.")
        self._require_usable_roles_claim()
        _require_not_blank("JWT issuer", kid=self.kid, typ=self.typ)
        if not 0 < self.ttl_seconds <= MAX_ISSUER_TTL_SECONDS:
            raise ConfigError(f"JWT issuer 'ttl_seconds' must be in 1..{MAX_ISSUER_TTL_SECONDS}.")


class ApiGatewayAuthConfig(_TokenRules, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Settings of a service whose tokens an API Gateway JWT authorizer verifies.

    Binds from the ``app.rest.auth.api_gateway`` config section. Only the
    Lambda runtime serves it.

    Attributes:
        provider: The identity provider that signs the tokens, such as
            ``cognito``, which settles the claims that mark an access token.
        client: The app client whose access tokens are accepted, with ``provider``.
        issuer: The ``iss`` the authorizer accepts, compared again here.
        audience: The ``aud`` the authorizer accepts, compared again here when
            set. Required without ``client``.
        required_claims: Claims the token must carry with exactly this text,
            as in :class:`JwtAuthConfig`.
        subject_claim: Name of the claim that becomes the identity's subject.
            A caller without it is refused.
        roles_claim: Name of the claim carrying the caller's role. The gateway
            passes every claim as text, so it holds one role, never a list.

    Raises:
        ConfigError: If a setting is blank, or neither ``audience`` nor
            ``client`` is set.

    Example YAML::

        app:
          rest:
            auth:
              api_gateway:
                issuer: https://idp.example.com
                audience: my-api
                subject_claim: person_id
                roles_claim: role
    """

    issuer: str

    def __post_init__(self) -> None:
        self._validate_rules("API Gateway auth", self.issuer)
        if not self.names_recipient:
            raise ConfigError("API Gateway auth requires 'audience', or 'provider' and 'client'.")


class RestAuthConfig(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """The ``app.rest.auth`` section: at most one authentication mechanism.

    Attributes:
        jwt: The built-in JWT verifier's settings.
        api_gateway: The settings for claims an API Gateway authorizer verified.
        custom: Whether to use the Authenticator bound by an installer.
    """

    SELECTOR_CONFLICT: ClassVar[str] = (
        "more than one of 'jwt', 'api_gateway' and 'custom: true' is configured."
    )
    SELECTOR_HINT: ClassVar[str] = (
        "Exactly one authentication mechanism may be active: keep only one."
    )

    jwt: JwtAuthConfig | None = None
    api_gateway: ApiGatewayAuthConfig | None = None
    custom: bool = False

    def __post_init__(self) -> None:
        """Refuse a section that selects more than one authentication mechanism."""
        if [self.jwt is not None, self.api_gateway is not None, self.custom].count(True) > 1:
            raise InvalidValue(f"{self.SELECTOR_CONFLICT} {self.SELECTOR_HINT}")


__all__ = ["ApiGatewayAuthConfig", "JwtAuthConfig", "JwtIssuerConfig", "TokenProvider"]
