"""Deploy checks of the REST layer.

``loom.rest.E001``: the API authenticates no caller. The configuration names
the mechanism: ``app.rest.auth.jwt`` for the built-in one, or
``app.rest.auth.custom: true`` for an ``authenticator`` the composition root
passes in code (``create_app`` refuses either without the other). The
``auth`` of an http function of ``lambda.functions``, under its ``trigger``,
replaces ``app.rest.auth`` for that function, so it must name a mechanism too.

``loom.rest.W001``: the API publishes its documentation or OpenAPI schema,
which maps every route, parameter and field. The three URLs are on by
default; an explicit ``null`` switches each off.

``loom.rest.E002`` and ``loom.rest.E003``: a built-in ``jwt`` section names
no ``audience`` or no ``issuer``. Without them a token the same key signed for
another service is accepted here (RFC 8725 §3.8-3.9; ISO/IEC 27001:2022 A.8.5).
Each ``auth`` that ``E001`` reads is judged.

``loom.rest.E004``: an ``auth`` section selects both mechanisms.

All read the keys as written and resolve no placeholder, so
``loom check --deploy`` runs them in CI without the application's secrets. A
value given by a placeholder is judged as written: ``jwt`` must be a literal
mapping and ``custom`` the literal ``true``, since a placeholder may resolve
to null; a placeholder URL counts as published.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from loom.core.checks import CheckSet, Finding
from loom.core.config.keys import ConfigSection
from loom.http.auth.config import RestAuthConfig

if TYPE_CHECKING:
    from loom.core.config.context import ConfigContext

CHECKS: Final = CheckSet()
"""Checks of ``app.rest``, run when the process serves HTTP or declares that section."""

_AREA: Final = "loom.rest"

AUTHENTICATION_CHECK: Final = f"{_AREA}.E001"
"""Id of the check refusing a deployed API that authenticates no caller."""

SCHEMA_CHECK: Final = f"{_AREA}.W001"
"""Id of the check warning that a deployed API publishes its schema."""

AUDIENCE_CHECK: Final = f"{_AREA}.E002"
"""Id of the check refusing a deployed jwt section that names no audience."""

ISSUER_CHECK: Final = f"{_AREA}.E003"
"""Id of the check refusing a deployed jwt section that names no issuer."""

SELECTOR_CONFLICT_CHECK: Final = f"{_AREA}.E004"
"""Id of the check refusing two mechanisms selected in the same auth section."""

_AUTH_KEY = "app.rest.auth"
_SCHEMA_KEYS = ("docs_url", "redoc_url", "openapi_url")


@CHECKS.register(AUTHENTICATION_CHECK)
def _authentication_configured(config: ConfigContext) -> Finding | None:
    unauthenticated = [
        auth.key for auth in _AuthSection.declared_in(config) if not auth.authenticates
    ]
    if not unauthenticated:
        return None
    return Finding(
        message=(
            "the API authenticates no caller: neither jwt nor 'custom: true' is set in "
            f"{', '.join(unauthenticated)}."
        ),
        hint=(
            f"configure {_AUTH_KEY}.jwt, or set '{_AUTH_KEY}.custom: true' and pass "
            f"create_app(authenticator=...); list {AUTHENTICATION_CHECK} under "
            "checks.silenced only when a gateway in front authenticates every request."
        ),
    )


@dataclass(frozen=True, slots=True)
class _AuthSection:
    """One ``auth`` mapping as written, read once so each check asks only its question."""

    key: str
    jwt: Mapping[str, Any] | None
    custom: bool

    @classmethod
    def read(cls, key: str, written: object) -> _AuthSection:
        auth = written if isinstance(written, dict) else {}
        jwt = auth.get("jwt")
        return cls(key, jwt if isinstance(jwt, dict) else None, auth.get("custom") is True)

    @property
    def authenticates(self) -> bool:
        return self.jwt is not None or self.custom

    @classmethod
    def declared_in(cls, config: ConfigContext) -> list[_AuthSection]:
        """Read the app and function auth sections without resolving placeholders.

        Each function's ``trigger.auth`` is read from its own mapping, so a
        function name holding a dot is judged like any other; its dotted key
        only names the section in findings.
        """
        functions = config.raw(f"{ConfigSection.LAMBDA}.functions", {})
        declared = functions.items() if isinstance(functions, dict) else ()
        written = [
            (f"{ConfigSection.LAMBDA}.functions.{name}.trigger.auth", cls._trigger_auth(function))
            for name, function in declared
        ]
        return [
            cls.read(_AUTH_KEY, config.raw(_AUTH_KEY)),
            *(cls.read(key, auth) for key, auth in written if auth is not None),
        ]

    @staticmethod
    def _trigger_auth(function: object) -> object:
        trigger = function.get("trigger") if isinstance(function, dict) else None
        return trigger.get("auth") if isinstance(trigger, dict) else None

    @property
    def selects_both(self) -> bool:
        """Whether the written section selects JWT and a custom authenticator."""
        return self.jwt is not None and self.custom

    def names(self, setting: str) -> bool:
        """Whether the built-in ``jwt`` section names *setting*; true without one."""
        if self.jwt is None:
            return True
        value = self.jwt.get(setting)
        return isinstance(value, str) and bool(value.strip())

    @classmethod
    def missing_claim(cls, config: ConfigContext, setting: str, claim: str) -> Finding | None:
        """Refuse each built-in ``jwt`` section that does not name *setting*.

        A placeholder counts as named: the check runs in CI without the secrets.
        """
        unnamed = [f"{auth.key}.jwt" for auth in cls.declared_in(config) if not auth.names(setting)]
        if not unnamed:
            return None
        return Finding(
            message=(
                f"the API accepts a token minted for any {claim}: {', '.join(unnamed)} "
                f"{'names' if len(unnamed) == 1 else 'name'} no '{setting}'."
            ),
            hint=(
                f"set '{setting}' to the value the identity provider writes in the '{claim}' claim."
            ),
        )


@CHECKS.register(SCHEMA_CHECK)
def _schema_published(config: ConfigContext) -> Finding | None:
    rest = config.raw("app.rest", {})
    written = rest if isinstance(rest, dict) else {}
    published = [f"app.rest.{key}" for key in _SCHEMA_KEYS if written.get(key, key) is not None]
    if not published:
        return None
    return Finding(
        message=f"the API publishes its schema through {', '.join(published)}.",
        hint="set each of them to null in the deployed configuration.",
    )


@CHECKS.register(AUDIENCE_CHECK)
def _jwt_audience_named(config: ConfigContext) -> Finding | None:
    return _AuthSection.missing_claim(config, "audience", "aud")


@CHECKS.register(ISSUER_CHECK)
def _jwt_issuer_named(config: ConfigContext) -> Finding | None:
    return _AuthSection.missing_claim(config, "issuer", "iss")


@CHECKS.register(SELECTOR_CONFLICT_CHECK)
def _auth_selectors_exclusive(config: ConfigContext) -> Finding | None:
    conflicting = [auth.key for auth in _AuthSection.declared_in(config) if auth.selects_both]
    if not conflicting:
        return None
    return Finding(
        message=f"{', '.join(conflicting)}: {RestAuthConfig.SELECTOR_CONFLICT}",
        hint=RestAuthConfig.SELECTOR_HINT,
    )
