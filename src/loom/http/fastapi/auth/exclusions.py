"""The requests one HTTP application serves without credentials.

Authentication excludes paths by exact string, but Starlette routes by
*template*: a route declared as ``/{tenant}`` matches ``/metrics`` just as
happily as ``/acme``.  An operator excluding ``/metrics`` would therefore be
serving a business route with no credentials at all, and nothing at request
time would say so. A route declared public opens its template for its own
method, and that template may admit the path of a private route.
:meth:`AuthExclusions.verify` closes those gaps where they can still be fixed:
at startup, by asking the router itself which routes each opening reaches.
"""

from __future__ import annotations

import re
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from starlette.applications import Starlette
from starlette.routing import BaseRoute, Match, Route, compile_path

from loom.core.config.errors import ConfigError
from loom.http.auth.config import DEFAULT_EXCLUDE_PATHS
from loom.http.auth.middleware import AuthenticationMiddleware

_PROBE_METHOD = "GET"


class AuthExclusions:
    """The requests one HTTP application serves without credentials.

    Built once at composition from the operator's ``exclude_paths``. Each
    surface that mounts a public route opens it here as it mounts it:
    documentation, metrics, health and the agent cards by exact path for every
    method, the REST routes declared ``public`` by method and template. The
    authentication middleware is given this object and asks :meth:`admits`
    about every request. :meth:`verify` checks it against the mounted routes
    and closes it.

    An explicit ``exclude_paths`` is honoured as written: paths opened by
    default are then ignored. Left at its default, the list is exactly what
    the mounted surfaces opened.

    Args:
        configured: The operator's explicit list; ``None`` when the setting
            keeps its default.
    """

    __slots__ = ("_is_closed", "_is_explicit", "_paths", "_public_paths", "_public_templates")

    def __init__(self, configured: Sequence[str] | None) -> None:
        self._is_explicit = configured is not None
        self._paths = dict.fromkeys(configured or ())
        self._public_paths: dict[tuple[str, str], None] = {}
        self._public_templates: dict[str, list[tuple[str, re.Pattern[str]]]] = {}
        self._is_closed = False

    @classmethod
    def from_config(cls, exclude_paths: tuple[str, ...]) -> AuthExclusions:
        """Read the setting: :data:`DEFAULT_EXCLUDE_PATHS` means "follow the surfaces"."""
        return cls(None if exclude_paths == DEFAULT_EXCLUDE_PATHS else exclude_paths)

    def open(self, *paths: str) -> None:
        """Serve *paths* without credentials whatever the operator listed (an agent card).

        Raises:
            ConfigError: After :meth:`verify`.
        """
        self.require_open(f"{list(paths)!r} can no longer be served without credentials")
        self._paths.update(dict.fromkeys(paths))

    def open_by_default(self, *paths: str) -> None:
        """Serve *paths* without credentials unless the operator wrote an explicit list.

        Raises:
            ConfigError: After :meth:`verify`.
        """
        self.require_open(f"{list(paths)!r} can no longer be served without credentials")
        if not self._is_explicit:
            self._paths.update(dict.fromkeys(paths))

    def open_route(self, method: str, template: str) -> None:
        """Serve the route *method* *template* without credentials, for that method only.

        A template without parameters is an exact entry; one with parameters
        is compiled once, as Starlette compiles the route itself.

        Args:
            method: The uppercase HTTP method of the route.
            template: The full path template of the route.

        Raises:
            ConfigError: After :meth:`verify`.
        """
        self.require_open(
            f"route ({method}, {template!r}) can no longer be served without credentials"
        )
        regex, _, parameters = compile_path(template)
        if parameters:
            self._public_templates.setdefault(method, []).append((template, regex))
        else:
            self._public_paths[method, template] = None

    def admits(self, method: str, path: str) -> bool:
        """Whether the request *method* *path* is served without credentials.

        An excluded path is admitted for every method; a public route only for
        its own method.
        """
        return path in self._paths or self._public_route_admitting(method, path) is not None

    def __contains__(self, path: object) -> bool:
        """Whether *path* is excluded, for every method."""
        return path in self._paths

    def __iter__(self) -> Iterator[str]:
        """The excluded paths, in the order they were opened."""
        return iter(self._paths)

    def refuse(self, subject: str, method: str, path: str) -> None:
        """Refuse serving *method* *path* while a request for it skips authentication.

        Args:
            subject: What is being mounted, formatted for the message, for
                example ``"SQL connection 'analytics'"``.
            method: The HTTP method the subject answers.
            path: The path the subject is mounted at.

        Raises:
            ConfigError: When *path* is excluded, or a public route admits
                *method* *path*.
        """
        if path in self._paths:
            raise ConfigError(
                f"{subject}: the endpoint path {path!r} is listed in the "
                "authentication 'exclude_paths', which would serve it without "
                "authentication. Remove it from the exclusion list."
            )
        template = self._public_route_admitting(method, path)
        if template is None:
            return
        raise ConfigError(
            f"{subject}: the endpoint ({method}, {path!r}) is admitted by the public route "
            f"({method}, {template!r}), which would serve it without authentication. "
            "Declare that route under a path that cannot match the endpoint."
        )

    def verify(self, app: Starlette) -> None:
        """Check every opening against the routes *app* mounts, then accept no more.

        An exclusion is safe only when the one route it matches declares that exact
        literal path: the documentation, schema, metrics or card endpoint it was
        meant for. A match through a path parameter means the exclusion opens a
        business route, and so does a second route declaring the same literal path
        for another method. A public route is safe only when no other route
        answers a request it admits: a second route at its literal path, or a
        literal route its template matches. Startup aborts instead of shipping
        an unauthenticated hole.

        A request a public template admits is served by the first route that
        matches it. A templated private route declared before the public one
        is left to that route, which refuses an anonymous caller. Routes added
        to *app* after this call are not checked.

        Raises:
            ConfigError: When the ASGI stack of *app* is already built, for any
                reason :meth:`require_served_by` refuses *app*, when *app*
                mounts a route without a path while anything is opened, when an
                exclusion matches a route declared with a different path
                template, when more than one route declares an excluded path or
                answers a public literal route, or when a public template admits
                the path of a literal route that is not public.
        """
        self._refuse_built_stack(app)
        self.require_served_by(app)
        mounted = _MountedRoutes.from_app(app)
        self._refuse_pathless(mounted)
        for path in self._paths:
            self._refuse_shared_exclusion(mounted, path)
        self._refuse_shared_public_routes(mounted)
        self._is_closed = True

    def require_served_by(self, app: Starlette) -> None:
        """Refuse an *app* whose authentication does not serve this very object.

        Read-only: the middleware entries Starlette recorded are inspected, never
        rewritten. A subclass of ``AuthenticationMiddleware`` counts as one.

        Raises:
            ConfigError: When *app* mounts an authentication middleware given
                anything but this object, or mounts none while this object
                excludes paths.
        """
        given = [
            entry.kwargs.get("exclude_paths")
            for entry in app.user_middleware
            if isinstance(entry.cls, type) and issubclass(entry.cls, AuthenticationMiddleware)
        ]
        if any(exclusions is not self for exclusions in given):
            raise ConfigError(
                "The mounted 'AuthenticationMiddleware' was not given the application's "
                "AuthExclusions, so the paths it serves without credentials are not the "
                "ones verified. Mount it through create_app(), or pass that object as "
                "its 'exclude_paths'."
            )
        if not given and self._paths:
            raise ConfigError(
                "No 'AuthenticationMiddleware' is mounted on the application, so "
                f"{list(self._paths)!r} cannot be excluded from authentication. Mount it "
                "through create_app() before adding exclusions."
            )

    def require_open(self, consequence: str) -> None:
        """Refuse a change to the application once :meth:`verify` has run.

        Routes and exclusions added after ``verify`` (after ``create_app``
        returns) are never checked, so every surface asks before it mounts.

        Args:
            consequence: What would go unchecked, for the message.

        Raises:
            ConfigError: After :meth:`verify`.
        """
        if self._is_closed:
            raise ConfigError(f"Authentication exclusions are closed once verified: {consequence}.")

    def _public_route_admitting(self, method: str, path: str) -> str | None:
        """The template of the public route admitting *method* *path*, or ``None``."""
        if (method, path) in self._public_paths:
            return path
        for template, regex in self._public_templates.get(method, ()):
            if regex.match(path):
                return template
        return None

    def _refuse_built_stack(self, app: Starlette) -> None:
        """Refuse an *app* whose middleware already serves requests with these openings."""
        if app.middleware_stack is not None:
            raise ConfigError(
                "Authentication exclusions must be verified before the ASGI middleware "
                "stack is built: the authentication middleware already serves requests "
                "with them."
            )

    def _refuse_pathless(self, mounted: _MountedRoutes) -> None:
        """Refuse a route without a path while anything is served without credentials."""
        if not mounted.pathless or not (
            self._paths or self._public_paths or self._public_templates
        ):
            return
        raise ConfigError(
            f"The application mounts {', '.join(mounted.pathless)}, a route without a path "
            "that can answer any request, while some requests are served without "
            "credentials: it would answer them without credentials too. Mount it under a "
            "path, or serve every request with credentials."
        )

    def _refuse_shared_exclusion(self, mounted: _MountedRoutes, path: str) -> None:
        """Refuse an excluded *path* that a templated route captures or several routes declare."""
        captured = mounted.capturing(path)
        if captured:
            raise ConfigError(
                f"Authentication excludes {path!r}, but that path is served by the "
                f"route{'s' if len(captured) > 1 else ''} "
                f"{', '.join(repr(r) for r in captured)}: the exclusion would answer a "
                "business route without any credentials. Remove it from 'exclude_paths', "
                "or declare the route under a prefix that cannot capture it."
            )
        declaring = mounted.declaring(path)
        if len(declaring) > 1:
            raise ConfigError(
                f"Authentication excludes {path!r}, but {len(declaring)} routes declare "
                f"that path: {', '.join(declaring)}: the exclusion would answer every one "
                "of them without any credentials. Remove it from 'exclude_paths', or "
                "declare the other routes under another path."
            )

    def _refuse_shared_public_routes(self, mounted: _MountedRoutes) -> None:
        """Refuse a request a public route admits that another route would answer."""
        for method, path in self._public_paths:
            answering = mounted.answering(method, path)
            if len(answering) > 1:
                raise ConfigError(
                    f"Route ({method}, {path!r}) is public, but {len(answering)} routes "
                    f"answer it: {', '.join(answering)}: every one of them would be served "
                    "without credentials. Declare the other routes under another path."
                )
        for method, templates in self._public_templates.items():
            for template, regex in templates:
                self._refuse_admitted_literals(mounted, method, template, regex)

    def _refuse_admitted_literals(
        self, mounted: _MountedRoutes, method: str, template: str, regex: re.Pattern[str]
    ) -> None:
        """Refuse a literal route answering *method* at a path the public *template* admits."""
        admitted = [
            path
            for path in mounted.literal_paths
            if regex.match(path)
            and (method, path) not in self._public_paths
            and mounted.answering(method, path)
        ]
        if not admitted:
            return
        raise ConfigError(
            f"Public route ({method}, {template!r}) admits the path of the private route "
            f"({method}, {admitted[0]!r}): a request for it would pass authentication "
            "without credentials. Declare the private route under a path the template "
            "cannot match, or declare it public."
        )


@dataclass(frozen=True, slots=True)
class _MountedRoutes:
    """The top-level routes of one application, grouped once for :meth:`AuthExclusions.verify`.

    Args:
        by_path: The routes declaring each path template, in mounting order.
        literal_paths: The paths of the routes declared without parameters,
            mounts excluded.
        pathless: A label for each route declaring no path, such as a ``Host``.
    """

    by_path: Mapping[str, tuple[BaseRoute, ...]]
    literal_paths: tuple[str, ...]
    pathless: tuple[str, ...]

    @classmethod
    def from_app(cls, app: Starlette) -> _MountedRoutes:
        """Group the routes *app* mounts by their path template."""
        by_path: dict[str, list[BaseRoute]] = {}
        pathless: list[str] = []
        for route in app.router.routes:
            template = getattr(route, "path", None)
            if template is None:
                pathless.append(
                    f"{type(route).__name__} {getattr(route, 'host', getattr(route, 'name', ''))!r}"
                )
                continue
            by_path.setdefault(template, []).append(route)
        literal_paths = tuple(
            path
            for path, routes in by_path.items()
            if any(isinstance(route, Route) and not route.param_convertors for route in routes)
        )
        return cls(
            {path: tuple(routes) for path, routes in by_path.items()},
            literal_paths,
            tuple(pathless),
        )

    def capturing(self, path: str) -> list[str]:
        """The route templates matching *path*, for any method, that are not *path* itself."""
        scope = self._probe(_PROBE_METHOD, path)
        return [
            template
            for template, routes in self.by_path.items()
            if template != path
            for route in routes
            if route.matches(scope)[0] != Match.NONE
        ]

    def declaring(self, path: str) -> list[str]:
        """The routes declared at the literal *path*, each named with its methods.

        A mount answers every method, as ``reject_health_collision`` counts it.
        """
        return [
            f"{getattr(route, 'name', None)!r} "
            f"({', '.join(sorted(getattr(route, 'methods', None) or ('every method',)))})"
            for route in self.by_path.get(path, ())
        ]

    def answering(self, method: str, path: str) -> list[str]:
        """The routes declared at *path* that answer a *method* request for it, each named."""
        scope = self._probe(method, path)
        return [
            repr(getattr(route, "name", None))
            for route in self.by_path.get(path, ())
            if route.matches(scope)[0] is Match.FULL
        ]

    @staticmethod
    def _probe(method: str, path: str) -> dict[str, Any]:
        """The ASGI scope of a request *method* *path*, to ask a route whether it matches."""
        return {"type": "http", "method": method, "path": path, "root_path": "", "headers": []}
