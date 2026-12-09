"""Authentication wiring for the FastAPI composition root."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from starlette.applications import Starlette

from loom.core.checks import silenced_checks
from loom.core.config.errors import ConfigError
from loom.http.auth.abc import Authenticator
from loom.http.auth.config import DEFAULT_EXCLUDE_PATHS, JwtAuthConfig, RestAuthConfig
from loom.http.auth.jwt import JwtAuthenticator
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.rest.checks import AUDIENCE_CHECK, ISSUER_CHECK

if TYPE_CHECKING:
    from loom.core.config.context import ConfigContext
    from loom.core.environment import Environment


@dataclass(frozen=True)
class ResolvedAuth:
    """Authentication resolved once for one HTTP application.

    Args:
        authenticator: Mechanism authenticating callers, or ``None`` when the
            application configures none.
        exclude_paths: Paths served without authentication.
        jwt_config: JWT settings when the built-in mechanism is the one in use.
    """

    authenticator: Authenticator | None
    exclude_paths: tuple[str, ...]
    jwt_config: JwtAuthConfig | None

    def require_authenticator(self, subject: str) -> Authenticator:
        """Return the mechanism that verifies the callers of ``subject``.

        Args:
            subject: What is being gated, formatted for the message, for
                example ``"SQL connection 'analytics'"``.

        Raises:
            ConfigError: When the application configures no authentication.
        """
        if self.authenticator is not None:
            return self.authenticator
        raise ConfigError(
            f"{subject}: the endpoint requires a verified caller but the "
            "application configures no authentication. Add the 'app.rest.auth.jwt' section "
            "or pass create_app(authenticator=...)."
        )

    def require_jwt_audience(self, subject: str) -> None:
        """Refuse a JWT verifier without a validated ``aud`` for ``subject``.

        Args:
            subject: What is being gated, formatted for the message, for
                example ``"SQL connection 'analytics'"`` or ``"Agent 'analyst'"``.

        Raises:
            ConfigError: When the JWT mechanism is in use and sets no audience.
        """
        if self.jwt_config is None or self.jwt_config.audience is not None:
            return
        raise ConfigError(
            f"{subject}: the endpoint requires a verified caller but "
            "'app.rest.auth.jwt.audience' is not set. Without a validated 'aud' any "
            "token signed by the same key — including tokens minted for another "
            "service — would be accepted as that verified caller, with whatever "
            "claims it carries."
        )

    def refuse_excluded(self, subject: str, path: str) -> None:
        """Refuse serving ``path`` while it is excluded from authentication.

        Raises:
            ConfigError: When ``path`` is one of the excluded paths.
        """
        if path not in self.exclude_paths:
            return
        raise ConfigError(
            f"{subject}: the endpoint path {path!r} is listed in the "
            "authentication 'exclude_paths', which would serve it without "
            "authentication. Remove it from the exclusion list."
        )


def _resolve_authentication(
    auth_cfg: RestAuthConfig,
    authenticator: Authenticator | None,
    default_auth_exclusions: tuple[str, ...],
) -> ResolvedAuth:
    """Pick the single authentication mechanism of the application.

    Args:
        auth_cfg: Parsed ``app.rest.auth`` section.
        authenticator: Mechanism supplied by the composition root, if any.
        default_auth_exclusions: Docs, schema, metrics and health paths the
            application serves, excluded when ``exclude_paths`` keeps its default.

    The configuration names the mechanism, so ``loom check --deploy`` sees
    what ``create_app`` builds: ``app.rest.auth.jwt`` for the built-in one,
    ``app.rest.auth.custom: true`` for *authenticator*.

    Raises:
        ConfigError: When ``custom: true`` and ``jwt`` are both declared, or
            when *authenticator* and ``custom: true`` do not come together.
    """
    jwt_cfg = auth_cfg.jwt
    _require_declared_mechanism(auth_cfg, authenticator)
    if authenticator is not None:
        return ResolvedAuth(
            authenticator=authenticator,
            exclude_paths=_effective_exclusions(auth_cfg.exclude_paths, default_auth_exclusions),
            jwt_config=None,
        )
    if jwt_cfg is not None:
        return ResolvedAuth(
            authenticator=JwtAuthenticator(jwt_cfg),
            exclude_paths=_effective_exclusions(jwt_cfg.exclude_paths, default_auth_exclusions),
            jwt_config=jwt_cfg,
        )
    return ResolvedAuth(authenticator=None, exclude_paths=(), jwt_config=None)


def _require_declared_mechanism(
    auth_cfg: RestAuthConfig, authenticator: Authenticator | None
) -> None:
    """Refuse a mechanism the configuration does not name, or names twice."""
    if auth_cfg.custom and auth_cfg.jwt is not None:
        raise ConfigError(
            "'app.rest.auth.custom: true' and 'app.rest.auth.jwt' are both configured. "
            "Exactly one authentication mechanism may be active: drop one of them."
        )
    if authenticator is not None and not auth_cfg.custom:
        raise ConfigError(
            "create_app received an 'authenticator' but 'app.rest.auth.custom' is not "
            "true. Set 'app.rest.auth.custom: true' so the configuration says "
            "authentication is supplied in code, and drop any 'app.rest.auth.jwt'."
        )
    if auth_cfg.custom and authenticator is None:
        raise ConfigError(
            "'app.rest.auth.custom' is true but create_app received no 'authenticator': "
            "pass create_app(authenticator=...) or drop 'custom: true'."
        )


def _effective_exclusions(
    configured: tuple[str, ...],
    default_auth_exclusions: tuple[str, ...],
) -> tuple[str, ...]:
    """Resolve which paths are served without authentication.

    Left at its default, the exclusion list follows the paths the application
    actually publishes: a hardcoded ``/docs`` excludes nothing when the operator
    moved Swagger elsewhere, while still opening a hole if a route captures it.
    An explicit list is honoured as written.
    """
    if configured != DEFAULT_EXCLUDE_PATHS:
        return tuple(dict.fromkeys(configured))
    return default_auth_exclusions


def _mount_authentication(app: Starlette, auth: ResolvedAuth) -> None:
    """Mount :class:`AuthenticationMiddleware` when a mechanism is configured.

    Mounted before the optional middlewares so ``TraceIdMiddleware`` wraps it
    and 401 bodies carry a trace id. A missing ``pyjwt`` extra surfaces at app
    startup as an ``ImportError`` with an install hint (fail-closed).
    """
    if auth.authenticator is None:
        return
    app.add_middleware(
        AuthenticationMiddleware,
        authenticator=auth.authenticator,
        exclude_paths=auth.exclude_paths,
    )


def _require_deployed_jwt_claims(
    ctx: ConfigContext, environment: Environment, jwt_cfg: JwtAuthConfig | None
) -> None:
    """Refuse a deployed JWT verifier whose resolved ``aud`` or ``iss`` is unset.

    ``loom.rest.E002`` and ``loom.rest.E003`` judge the configuration as
    written, so a placeholder such as ``${oc.env:AUD,null}`` passes them and
    resolves to ``None`` at startup, which would switch the claim check off.
    This judges the resolved value with the same rule: deployed environments
    only, and a check listed under ``checks.silenced`` stays silenced. The
    environment is the one the deploy checks used, never re-read from the
    process, so an app composed with an explicit ``environment`` is judged as
    that environment.

    Raises:
        ConfigError: When the environment is deployed and a required claim
            resolved to nothing.
    """
    if jwt_cfg is None or not environment.is_deployed:
        return
    silenced = silenced_checks(ctx)
    for check, name, value in (
        (AUDIENCE_CHECK, "audience", jwt_cfg.audience),
        (ISSUER_CHECK, "issuer", jwt_cfg.issuer),
    ):
        if value is None and check not in silenced:
            raise ConfigError(
                f"{check}: 'jwt.{name}' resolved to nothing in a deployed environment; "
                f"set it, or list {check} under checks.silenced."
            )
