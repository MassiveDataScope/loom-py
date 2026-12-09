"""Configuration for the native stateless JWT authentication middleware.

Where a key comes from is the configurator's business: a placeholder such as
``${file:...}``, ``${secrets:...}`` or ``${ssm:...}`` resolves it, and a secret
lands in a :class:`~loom.core.model.redaction.Secret` that no repr, log or dump
shows. These settings only judge the key they are given: its algorithm, its
family and its strength.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Final

from loom.core.config.errors import ConfigError
from loom.core.config.file import read_file
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Secret
from loom.http.auth.abc import Authenticator
from loom.http.auth.keys import (
    SUPPORTED_ALGORITHMS,
    FixedKey,
    JwtAlgorithm,
    JwtKeyMaterial,
    JwtPublicKey,
    Key,
    Keyring,
    KeySet,
)

DEFAULT_EXCLUDE_PATHS: tuple[str, ...] = (
    "/docs",
    "/redoc",
    "/openapi.json",
    "/metrics",
    "/health",
)
"""Paths served without authentication unless the application says otherwise."""

MAX_LEEWAY_SECONDS: Final = 300
"""Largest clock-skew tolerance a verifier accepts: RFC 7519 §4.1.4 asks for a
small leeway, and a larger one quietly extends every token's lifetime."""

MAX_ISSUER_TTL_SECONDS = 3600
"""Ceiling for a minted token: signing is reading, so a long-lived token is a
standing grant that stateless verification cannot revoke."""

RESERVED_CLAIMS: frozenset[str] = frozenset({"iss", "sub", "aud", "exp", "nbf", "iat", "jti"})

ATTRIBUTE_CLAIM_PREFIX = "attr_"
"""Namespace every issued attribute travels under.

The issuer cannot know how a verifier is configured, so an attribute emitted
under its own name could be read as that verifier's roles claim — privilege
escalation from a value the caller controls. Prefixing removes the possibility
instead of trying to detect it. Reading strips the prefix, and unprefixed custom
claims keep working, so tokens minted elsewhere are unaffected.
"""


def _require_not_blank(owner: str, **values: str | None) -> None:
    """Refuse an optional setting that is set but blank, naming the first one."""
    for name, value in values.items():
        if value is not None and not value.strip():
            raise ConfigError(f"{owner} {name!r} must not be blank when set.")


def _require_usable_roles_claim(roles_claim: str) -> None:
    """Reject a roles claim that is blank or shadows a registered claim."""
    if not roles_claim or not roles_claim.strip():
        raise ConfigError("JWT issuer requires a non-blank 'roles_claim'.")
    if roles_claim in RESERVED_CLAIMS:
        raise ConfigError(
            f"JWT issuer 'roles_claim' {roles_claim!r} is a registered claim: "
            "the token would carry no roles and raise nothing."
        )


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
class _SecretFile:
    """The released form: a symmetric key read from *path* when the verifier is built."""

    path: str

    def check(self, algorithms: tuple[str, ...]) -> None:
        JwtAlgorithm.for_shared_secret(algorithms, case="'secret_path'")

    def load(self, algorithms: tuple[str, ...]) -> Keyring:
        self.check(algorithms)
        material = read_file(self.path, setting="JWT auth 'secret_path'")
        if not material.strip():
            raise ConfigError("JWT auth 'secret_path' is blank.")
        return _SharedSecret(Secret(material)).load(algorithms)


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
        for algorithm in algorithms:
            JwtAlgorithm(algorithm).require_family(
                symmetric=False, case="'public_keys'", instead="'secret'"
            )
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
            (entry.pem, (entry.alg,)) if isinstance(entry, JwtPublicKey) else (entry, algorithms)
        )
        return JwtKeyMaterial.from_public_keys_entry(key_id, text).verifying_key(accepted)


class JwtAuthConfig(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Validated settings for :class:`~loom.http.auth.middleware.JwtAuthMiddleware`.

    Binds from the ``app.rest.auth.jwt`` config section.  Validation runs on
    construction (fail-fast): exactly one key source, each algorithm fit for
    its key. The one exception is a ``secret_path`` file, read and checked
    when the verifier is built, as the released form always did.

    Attributes:
        secret: The shared secret for symmetric algorithms (HS*), resolved by
            a placeholder such as ``${file:...}`` or ``${secrets:...}``. A
            :class:`~loom.core.model.redaction.Secret`, so no repr, log or dump
            shows it. Takes exactly one algorithm in ``algorithms``.
        secret_path: Local path or cloud URI of the shared secret, read as
            ``${file:...}`` reads it when the verifier is built: the released
            form of ``secret``.
        public_keys: Public keys for asymmetric algorithms (RS*/PS*/ES*/EdDSA),
            keyed by the ``kid`` that selects them. Each entry is a
            :class:`JwtPublicKey` naming its own algorithm, or, in the released
            form, PEM or OpenSSH text that takes those of ``algorithms``
            fitting its key type.
        algorithms: Accepted algorithms for ``secret``, ``secret_path`` and PEM
            text entries. Refused with :class:`JwtPublicKey` entries, which name
            their own.  The ``none`` algorithm is always forbidden.
        audience: Expected ``aud`` claim.  Validated when set; a deployed API
            must set it (deploy check ``loom.rest.E002``).
        issuer: Expected ``iss`` claim.  Validated when set; a deployed API
            must set it (deploy check ``loom.rest.E003``).
        leeway_seconds: Clock-skew tolerance applied to time-based claims, at
            most :data:`MAX_LEEWAY_SECONDS`.
        accepted_types: Accepted values of the token's ``typ`` header, compared
            case-insensitively and without an ``application/`` prefix; empty
            accepts any. Set ``("at+jwt",)`` for an RFC 9068 access-token IdP,
            so an ID token cannot pass as an access token.
        exclude_paths: Exact request paths that bypass authentication.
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
                  "2026-08": {alg: EdDSA, pem: "${ssm:/myapp/jwt/2026-08}"}
                audience: my-api
                issuer: my-gateway
                roles_claim: loom_sql_roles
    """

    secret: Secret[str] | None = None
    secret_path: str | None = None
    public_keys: dict[str, str | JwtPublicKey] = {}
    algorithms: tuple[JwtAlgorithm, ...] = ()
    audience: str | None = None
    issuer: str | None = None
    leeway_seconds: int = 0
    accepted_types: tuple[str, ...] = ()
    exclude_paths: tuple[str, ...] = DEFAULT_EXCLUDE_PATHS
    roles_claim: str | None = None

    def __repr__(self) -> str:
        return (
            f"JwtAuthConfig(secret={self.secret!r},"
            f" secret_path={self.secret_path!r},"
            f" public_keys={sorted(self.public_keys)!r},"
            f" algorithms={self.algorithms!r},"
            f" audience={self.audience!r},"
            f" issuer={self.issuer!r},"
            f" leeway_seconds={self.leeway_seconds!r},"
            f" accepted_types={self.accepted_types!r},"
            f" exclude_paths={self.exclude_paths!r},"
            f" roles_claim={self.roles_claim!r})"
        )

    @classmethod
    def for_issuer(
        cls,
        issuer: JwtIssuerConfig,
        *,
        previous_keys: Mapping[str, JwtPublicKey] | None = None,
        leeway_seconds: int = 0,
        exclude_paths: tuple[str, ...] = DEFAULT_EXCLUDE_PATHS,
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
            exclude_paths: Exact request paths that bypass authentication.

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
            exclude_paths=exclude_paths,
        )

    @property
    def _key_source(self) -> _SharedSecret | _SecretFile | _PublicKeys:
        """The configured key, as the object that knows how to check and load it."""
        if self.secret is not None:
            return _SharedSecret(self.secret)
        if self.secret_path is not None:
            return _SecretFile(self.secret_path)
        return _PublicKeys(self.public_keys)

    def __post_init__(self) -> None:
        self._validate_keys()
        if not 0 <= self.leeway_seconds <= MAX_LEEWAY_SECONDS:
            raise ConfigError(f"JWT auth 'leeway_seconds' must be in 0..{MAX_LEEWAY_SECONDS}.")
        if any(not kind.strip() for kind in self.accepted_types):
            raise ConfigError("JWT auth 'accepted_types' entries must not be blank.")
        _require_not_blank(
            "JWT auth", roles_claim=self.roles_claim, audience=self.audience, issuer=self.issuer
        )

    def _validate_keys(self) -> None:
        """One key source and supported algorithms, each fit for that key."""
        given = (self.secret is not None, self.secret_path is not None, bool(self.public_keys))
        if sum(given) != 1:
            raise ConfigError(
                "JWT auth requires exactly one of 'secret', 'secret_path' or 'public_keys'."
            )
        for algorithm in self.algorithms:
            JwtAlgorithm.from_setting(algorithm, setting="JWT auth 'algorithms' entry")
        self._key_source.check(self.algorithms)

    def keyring(self) -> Keyring:
        """Load the keys a verifier checks tokens with, once, when it is built.

        A rotated secret therefore takes a restart, as any resolved value does.

        Raises:
            ConfigError: When the ``secret_path`` file cannot be read or holds a
                key shorter than its algorithm's hash.
        """
        return self._key_source.load(self.algorithms)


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
            ``${file:/run/secrets/jwt.pem}`` or ``${secrets:/myapp/jwt}``.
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
        return {"public_keys": {self.kid: JwtPublicKey(alg=algorithm, pem=derived_pem), **previous}}

    def _validate_claims(self) -> None:
        if not self.audience.strip() or not self.issuer.strip():
            raise ConfigError("JWT issuer requires a non-blank 'audience' and 'issuer'.")
        _require_usable_roles_claim(self.roles_claim)
        _require_not_blank("JWT issuer", kid=self.kid, typ=self.typ)
        if not 0 < self.ttl_seconds <= MAX_ISSUER_TTL_SECONDS:
            raise ConfigError(f"JWT issuer 'ttl_seconds' must be in 1..{MAX_ISSUER_TTL_SECONDS}.")


class RestAuthConfig(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """The ``app.rest.auth`` section: a JWT verifier, a custom authenticator, or neither.

    Attributes:
        jwt: The built-in JWT verifier's settings.
        custom: Whether the authenticator is supplied in code, to ``create_app``.
        exclude_paths: Exact request paths served without authentication.
    """

    jwt: JwtAuthConfig | None = None
    custom: bool = False
    exclude_paths: tuple[str, ...] = DEFAULT_EXCLUDE_PATHS

    def require_declared_mechanism(self, authenticator: Authenticator | None) -> None:
        """Refuse a mechanism this section does not name, or names twice.

        The section names the mechanism, so ``loom check --deploy`` sees what
        ``create_app`` builds: ``jwt`` for the built-in one, ``custom: true``
        for *authenticator*.

        Args:
            authenticator: Mechanism supplied by the composition root, if any.

        Raises:
            ConfigError: When ``custom: true`` and ``jwt`` are both declared, or
                when *authenticator* and ``custom: true`` do not come together.
        """
        if self.custom and self.jwt is not None:
            raise ConfigError(
                "'app.rest.auth.custom: true' and 'app.rest.auth.jwt' are both configured. "
                "Exactly one authentication mechanism may be active: drop one of them."
            )
        if authenticator is not None and not self.custom:
            raise ConfigError(
                "create_app received an 'authenticator' but 'app.rest.auth.custom' is not "
                "true. Set 'app.rest.auth.custom: true' so the configuration says "
                "authentication is supplied in code, and drop any 'app.rest.auth.jwt'."
            )
        if self.custom and authenticator is None:
            raise ConfigError(
                "'app.rest.auth.custom' is true but create_app received no 'authenticator': "
                "pass create_app(authenticator=...) or drop 'custom: true'."
            )


__all__ = [
    "DEFAULT_EXCLUDE_PATHS",
    "MAX_ISSUER_TTL_SECONDS",
    "MAX_LEEWAY_SECONDS",
    "RESERVED_CLAIMS",
    "SUPPORTED_ALGORITHMS",
    "JwtAlgorithm",
    "JwtAuthConfig",
    "JwtIssuerConfig",
    "JwtPublicKey",
    "RestAuthConfig",
]
