"""Authentication wiring for the FastAPI composition root."""

from __future__ import annotations

import inspect
from collections.abc import Collection, Iterable, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Self, cast

from fastapi import routing
from starlette.applications import Starlette
from starlette.routing import BaseRoute, Route

from loom.core.config.errors import ConfigError
from loom.core.config.keys import ConfigSection
from loom.core.di.graph import KeyNode
from loom.core.di.scope import Scope
from loom.core.errors import InvalidValue
from loom.http.auth._api_gateway import ApiGatewayAuthenticator
from loom.http.auth._jwt import JwtAuthenticator
from loom.http.auth.abc import Authenticator
from loom.http.auth.config import JwtAuthConfig, RestAuthConfig
from loom.http.auth.middleware import AuthenticationMiddleware, RequestCaller
from loom.rest.checks import AUDIENCE_CHECK, CUSTOM_ROUTE_CHECK, ISSUER_CHECK

if TYPE_CHECKING:
    from loom.core.checks import CheckRun
    from loom.core.di.container import LoomContainer


@dataclass(frozen=True, slots=True)
class ResolvedAuth:
    """Authentication resolved once for one HTTP application.

    Args:
        authenticator: A conforming mechanism authenticating callers, or ``None``
            when the application configures none.
        jwt_config: JWT settings when the built-in mechanism is the one in use.
        auth_section: Configuration path for a function's override, when present.

    Raises:
        ConfigError: When the mechanism's ``www_authenticate`` challenge is invalid.
    """

    authenticator: Authenticator | None
    jwt_config: JwtAuthConfig | None
    auth_section: str | None = field(default=None, kw_only=True)
    www_authenticate: str | None = field(init=False, default=None)

    def __post_init__(self) -> None:
        """Validate and capture the mechanism's challenge when resolving it."""
        authenticator = self.authenticator
        if authenticator is None:
            return
        try:
            challenge = AuthenticationMiddleware.checked_challenge(authenticator.www_authenticate)
        except InvalidValue as exc:
            raise ConfigError(str(exc)) from exc
        object.__setattr__(self, "www_authenticate", challenge)

    @classmethod
    def unauthenticated(cls) -> ResolvedAuth:
        """The resolution of an application that declares no authentication mechanism."""
        return cls(authenticator=None, jwt_config=None)

    @classmethod
    def from_config(
        cls, auth_cfg: RestAuthConfig, container: LoomContainer, *, auth_section: str | None = None
    ) -> ResolvedAuth:
        """Pick the built-in mechanism, the bound Authenticator, or none as configured.

        Args:
            auth_cfg: The selectors declared for the HTTP application.
            container: The sealed container holding installer bindings.
            auth_section: Configuration path for a function's override, when present.

        Raises:
            ConfigError: A custom binding is absent, is scoped per execution,
                or fails the Authenticator contract, including its challenge.
        """
        jwt_cfg = auth_cfg.jwt
        if jwt_cfg is not None:
            authenticator: Authenticator | None = JwtAuthenticator(jwt_cfg)
        elif auth_cfg.api_gateway is not None:
            authenticator = ApiGatewayAuthenticator(auth_cfg.api_gateway)
        elif auth_cfg.custom:
            authenticator = cls._bound_in(container)
        else:
            authenticator = None
        return cls(authenticator=authenticator, jwt_config=jwt_cfg, auth_section=auth_section)

    @staticmethod
    def _bound_in(container: LoomContainer) -> Authenticator:
        """Resolve the installed mechanism and require an asynchronous authenticate method."""
        scope = container.graph.scope(KeyNode(Authenticator))
        if scope is None:
            raise ConfigError(
                "'auth.custom' is true but no installer binds Authenticator: bind it in an "
                "installer of a package listed in app.packages, or drop 'custom: true'."
            )
        if scope is not Scope.APPLICATION:
            raise ConfigError(
                "Authenticator is bound per execution, but one instance serves the whole "
                "application: bind it with register_instance, or "
                "register(..., scope=Scope.APPLICATION)."
            )
        bound: Authenticator = container.resolve(Authenticator)
        members = ("name", "provides_roles", "www_authenticate")
        if not (
            all(inspect.getattr_static(bound, member, None) is not None for member in members)
            and inspect.iscoroutinefunction(inspect.getattr_static(bound, "authenticate", None))
        ):
            raise ConfigError(
                f"the bound Authenticator, a {type(bound).__qualname__}, needs name, "
                "provides_roles, www_authenticate and 'async def authenticate'."
            )
        return bound

    @property
    def authenticates(self) -> bool:
        """Whether the application verifies its callers: only then does a private route refuse."""
        return self.authenticator is not None

    def mount(self, app: Starlette) -> None:
        """Mount :class:`AuthenticationMiddleware` when a mechanism is configured.

        Mounted before the optional middlewares so ``TraceIdMiddleware`` wraps it
        and 401 bodies carry a trace id. A missing ``pyjwt`` extra surfaces at app
        startup as an ``ImportError`` with an install hint (fail-closed).
        """
        if self.authenticator is not None:
            app.add_middleware(
                AuthenticationMiddleware,
                authenticator=self.authenticator,
                www_authenticate=self.www_authenticate,
            )

    def lock_paths(self, app: Starlette, paths: Collection[str], *, is_public: bool) -> None:
        """Lock the routes of *app* at *paths*, so each verifies its caller before it answers.

        For the surfaces loom mounts with no handler of its own to put the
        lock in: health, metrics and documentation. Nothing changes for a
        public surface or in an application that authenticates no one.

        Args:
            app: The application the routes are mounted on.
            paths: The route templates of the surface.
            is_public: The surface's own ``public`` setting.

        Raises:
            ConfigError: When a path names no route of *app*, which would
                leave it unlocked.
        """
        if is_public or not self.authenticates:
            return
        locked: set[str] = set()
        for route in app.router.routes:
            if isinstance(route, Route) and route.path in paths:
                route.app = RequestCaller.locked_app(route.app, route.path)
                locked.add(route.path)
        unmatched = sorted(set(paths) - locked)
        if unmatched:
            raise ConfigError(f"No route to lock at {', '.join(unmatched)}.")

    def require_deployed_claims(self, checks: CheckRun) -> None:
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
        jwt_cfg = self.jwt_config
        if jwt_cfg is None:
            return
        for check, name, value in (
            (AUDIENCE_CHECK, "audience", jwt_cfg.audience or jwt_cfg.client),
            (ISSUER_CHECK, "issuer", jwt_cfg.issuer),
        ):
            if checks.enforces(check) and value is None:
                raise ConfigError(
                    f"{check}: 'jwt.{name}' resolved to nothing in a deployed environment; "
                    f"set it, or list {check} under checks.silenced."
                )

    def require_verified_callers(self, subject: str) -> Authenticator:
        """Return the mechanism that verifies the callers of ``subject``, refusing a weak one.

        Args:
            subject: What is being gated, formatted for the message, for
                example ``"SQL connection 'analytics'"`` or ``"Agent 'analyst'"``.

        Raises:
            ConfigError: When the effective auth section selects no mechanism,
                or when the JWT mechanism is in use and names neither an
                audience nor a client: without one any token signed by the same key
                would be accepted as that verified caller.
        """
        section = self.auth_section or ConfigSection.APP_REST_AUTH
        if not self.authenticates:
            raise ConfigError(
                f"{subject}: the endpoint requires a verified caller but '{section}' "
                f"selects no authentication mechanism. Add the '{section}.jwt' section "
                f"or set '{section}.custom: true' and bind an Authenticator in an installer."
            )
        if self.jwt_config is not None and not self.jwt_config.names_recipient:
            raise ConfigError(
                f"{subject}: the endpoint requires a verified caller but "
                f"'{section}.jwt.audience' is not set. Without a validated 'aud' any "
                "token signed by the same key — including tokens minted for another "
                "service — would be accepted as that verified caller, with whatever "
                "claims it carries."
            )
        return cast(Authenticator, self.authenticator)


@dataclass(frozen=True, slots=True)
class CustomRoutes:
    """Tells the routes added by hand to one application from the ones loom mounted.

    Args:
        mounted: The routes loom mounted, compared by identity.
        declared: The paths ``app.rest.custom_routes`` lists.
    """

    mounted: tuple[BaseRoute, ...]
    declared: frozenset[str]

    @classmethod
    def after_mount(cls, app: Starlette, declared: Collection[str]) -> Self:
        """Take every route *app* has now as loom's; any later one is added by hand."""
        return cls(mounted=tuple(app.router.routes), declared=frozenset(declared))

    def undeclared(self, app: Starlette) -> tuple[str, ...]:
        """Return the sorted paths added by hand to *app* that the configuration does not list."""
        own = {id(route) for route in self.mounted}
        added = [route for route in app.router.routes if id(route) not in own]
        paths = {self._path(route) for route in self._expanded(added)}
        return tuple(sorted(paths - self.declared))

    def require_declared(self, app: Starlette) -> None:
        """Refuse an application holding a route added by hand and not declared.

        Raises:
            ConfigError: When a path added by hand is missing from
                ``app.rest.custom_routes``.
        """
        paths = self.undeclared(app)
        if paths:
            raise ConfigError(
                f"{CUSTOM_ROUTE_CHECK}: loom does not lock the routes added by hand at "
                f"{', '.join(paths)}, so they answer without credentials unless their handler "
                "asks for the caller. Lock each private one with RequestCaller.identity_for, "
                "then list every path under app.rest.custom_routes."
            )

    @staticmethod
    def _expanded(routes: Sequence[BaseRoute]) -> Iterable[object]:
        """Replace each included router by its routes, under the prefix it was included with.

        A FastAPI without ``iter_route_contexts`` copies them into the
        application as it includes the router, so they are already here.
        """
        expand = getattr(routing, "iter_route_contexts", None)
        return routes if expand is None else expand(routes)

    @staticmethod
    def _path(route: object) -> str:
        return str(getattr(route, "path", None) or getattr(route, "host", None) or "/")
