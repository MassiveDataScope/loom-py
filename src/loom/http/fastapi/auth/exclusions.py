"""The authentication exclusions mounted on one application.

Authentication excludes paths by exact string, but Starlette routes by
*template*: a route declared as ``/{tenant}`` matches ``/metrics`` just as
happily as ``/acme``.  An operator excluding ``/metrics`` would therefore be
serving a business route with no credentials at all, and nothing at request
time would say so. :meth:`AuthExclusions.verify` closes that gap where it can
still be fixed: at startup, by asking the router itself which routes each
exclusion reaches.

The list read and extended here is the one recorded on the mounted
:class:`~loom.http.auth.middleware.AuthenticationMiddleware`, never a copy a
caller chose to repeat, so every check fails closed.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, cast

from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.routing import Match

from loom.core.config.errors import ConfigError
from loom.http.auth.middleware import AuthenticationMiddleware

_PROBE_METHOD = "GET"


@dataclass(frozen=True, slots=True)
class AuthExclusions:
    """The paths the authentication middleware of *app* serves without credentials.

    Args:
        app: Application whose authentication middleware records the exclusions.
    """

    app: Starlette

    @property
    def paths(self) -> tuple[str, ...]:
        """The exclusions every mounted authentication middleware runs with.

        Empty when no authentication middleware is mounted.

        Raises:
            ConfigError: When a mounted middleware records an ``exclude_paths``
                argument that is not a list of paths.
        """
        return tuple(path for entry in self._entries() for path in _declared_paths(entry))

    def add(self, paths: Sequence[str]) -> None:
        """Extend the exclusions of every mounted authentication middleware with *paths*.

        The middleware is mounted before the routes exist, so an exclusion that
        depends on a route cannot be passed at construction time. The ASGI
        stack is not built yet, which is what makes extending the recorded
        keyword argument sound.

        Args:
            paths: Paths to serve without credentials.

        Raises:
            ConfigError: When the ASGI stack is already built, when no
                authentication middleware is mounted, or when a mounted one
                records an unreadable ``exclude_paths`` argument.
        """
        if self.app.middleware_stack is not None:
            raise ConfigError(
                "Authentication exclusions must be added before the ASGI middleware stack "
                f"is built: {list(paths)!r} can no longer be excluded."
            )
        entries = self._entries()
        if not entries:
            raise ConfigError(
                "No 'AuthenticationMiddleware' is mounted on the application, so "
                f"{list(paths)!r} cannot be excluded from authentication. Mount it through "
                "create_app() before adding exclusions."
            )
        for entry in entries:
            kwargs = cast(dict[str, object], entry.kwargs)
            kwargs["exclude_paths"] = (*_declared_paths(entry), *paths)

    def verify(self) -> None:
        """Refuse to start when an excluded path reaches a templated route.

        An exclusion is safe only when every route it matches declares that exact
        literal path: the documentation, schema, metrics or card endpoint it was
        meant for. A match through a path parameter means the exclusion opens a
        business route, so startup aborts instead of shipping an unauthenticated hole.

        Raises:
            ConfigError: When an exclusion matches a route declared with a
                different path template.
        """
        for path in self.paths:
            captured = self._capturing_templates(path)
            if not captured:
                continue
            raise ConfigError(
                f"Authentication excludes {path!r}, but that path is served by the "
                f"route{'s' if len(captured) > 1 else ''} {', '.join(repr(r) for r in captured)}: "
                "the exclusion would answer a business route without any credentials. "
                "Remove it from 'exclude_paths', or declare the route under a prefix that "
                "cannot capture it."
            )

    def _entries(self) -> list[Middleware]:
        """The recorded middleware entries that are the authentication one.

        ``Middleware.cls`` is typed as a generic ASGI factory protocol, so the
        identity test needs the cast to be expressible at all.
        """
        return [
            entry
            for entry in self.app.user_middleware
            if cast(object, entry.cls) is AuthenticationMiddleware
        ]

    def _capturing_templates(self, path: str) -> list[str]:
        """The route templates matching *path* that are not *path* itself."""
        scope = _probe_scope(path)
        matched: list[str] = []
        for route in self.app.router.routes:
            template = getattr(route, "path", None)
            if template is None or template == path:
                continue
            if route.matches(scope)[0] != Match.NONE:
                matched.append(template)
        return matched


def _declared_paths(entry: Middleware) -> tuple[str, ...]:
    """Read the exclusion list one recorded middleware entry was given.

    Raises:
        ConfigError: When the recorded ``exclude_paths`` argument is not a list
            of paths, since no exclusion could then be read or extended.
    """
    declared = entry.kwargs.get("exclude_paths", ())
    if not isinstance(declared, Sequence) or isinstance(declared, str):
        raise ConfigError(
            "The mounted 'AuthenticationMiddleware' declares an unrecognisable "
            "'exclude_paths' argument, so its authentication exclusions cannot be read "
            "or extended."
        )
    return tuple(str(path) for path in declared)


def _probe_scope(path: str) -> dict[str, Any]:
    """Build the minimal ASGI scope ``Route.matches`` needs."""
    return {
        "type": "http",
        "method": _PROBE_METHOD,
        "path": path,
        "root_path": "",
        "headers": [],
    }
