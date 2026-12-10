"""The request paths one HTTP application serves without credentials.

Authentication excludes paths by exact string, but Starlette routes by
*template*: a route declared as ``/{tenant}`` matches ``/metrics`` just as
happily as ``/acme``.  An operator excluding ``/metrics`` would therefore be
serving a business route with no credentials at all, and nothing at request
time would say so. :meth:`AuthExclusions.verify` closes that gap where it can
still be fixed: at startup, by asking the router itself which routes each
exclusion reaches.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence

from starlette.applications import Starlette
from starlette.routing import Match

from loom.core.config.errors import ConfigError
from loom.http.auth.config import DEFAULT_EXCLUDE_PATHS
from loom.http.auth.middleware import AuthenticationMiddleware

_PROBE_METHOD = "GET"


class AuthExclusions:
    """The request paths one HTTP application serves without credentials.

    Built once at composition from the operator's ``exclude_paths``. Each
    surface that mounts a public route opens its path here as it mounts it:
    documentation, metrics, health, the agent cards. The authentication
    middleware is given this object and copies it when the ASGI stack is
    built. :meth:`verify` checks it against the mounted routes and closes it.

    An explicit ``exclude_paths`` is honoured as written: paths opened by
    default are then ignored. Left at its default, the list is exactly what
    the mounted surfaces opened.

    Args:
        configured: The operator's explicit list; ``None`` when the setting
            keeps its default.
    """

    __slots__ = ("_is_closed", "_is_explicit", "_paths")

    def __init__(self, configured: Sequence[str] | None) -> None:
        self._is_explicit = configured is not None
        self._paths = dict.fromkeys(configured or ())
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

    def __contains__(self, path: object) -> bool:
        """Whether *path* is served without credentials."""
        return path in self._paths

    def __iter__(self) -> Iterator[str]:
        """The excluded paths, in the order they were opened."""
        return iter(self._paths)

    def refuse(self, subject: str, path: str) -> None:
        """Refuse serving *path* while it is excluded.

        Args:
            subject: What is being mounted, formatted for the message, for
                example ``"SQL connection 'analytics'"``.
            path: The path the subject is mounted at.

        Raises:
            ConfigError: When *path* is excluded.
        """
        if path not in self._paths:
            return
        raise ConfigError(
            f"{subject}: the endpoint path {path!r} is listed in the "
            "authentication 'exclude_paths', which would serve it without "
            "authentication. Remove it from the exclusion list."
        )

    def verify(self, app: Starlette) -> None:
        """Check every exclusion against the routes *app* mounts, then accept no more.

        An exclusion is safe only when the one route it matches declares that exact
        literal path: the documentation, schema, metrics or card endpoint it was
        meant for. A match through a path parameter means the exclusion opens a
        business route, and so does a second route declaring the same literal path
        for another method, so startup aborts instead of shipping an
        unauthenticated hole.

        Routes added to *app* after this call are not checked.

        Raises:
            ConfigError: When the ASGI stack of *app* is already built, for any
                reason :meth:`require_served_by` refuses *app*, when an exclusion
                matches a route declared with a different path template, or when
                more than one route declares an excluded path.
        """
        self._refuse_built_stack(app)
        self.require_served_by(app)
        for path in self._paths:
            captured = _templates_capturing(app, path)
            if captured:
                raise ConfigError(
                    f"Authentication excludes {path!r}, but that path is served by the "
                    f"route{'s' if len(captured) > 1 else ''} "
                    f"{', '.join(repr(r) for r in captured)}: the exclusion would answer a "
                    "business route without any credentials. Remove it from 'exclude_paths', "
                    "or declare the route under a prefix that cannot capture it."
                )
            declaring = _routes_declaring(app, path)
            if len(declaring) > 1:
                raise ConfigError(
                    f"Authentication excludes {path!r}, but {len(declaring)} routes declare "
                    f"that path: {', '.join(declaring)}: the exclusion would answer every one "
                    "of them without any credentials. Remove it from 'exclude_paths', or "
                    "declare the other routes under another path."
                )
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

    def _refuse_built_stack(self, app: Starlette) -> None:
        """Refuse an *app* whose middleware already copied the exclusions it runs with."""
        if app.middleware_stack is not None:
            raise ConfigError(
                "Authentication exclusions must be verified before the ASGI middleware "
                "stack is built: the authentication middleware has already copied them."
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


def _templates_capturing(app: Starlette, path: str) -> list[str]:
    """The route templates of *app* matching *path* that are not *path* itself."""
    scope = {
        "type": "http",
        "method": _PROBE_METHOD,
        "path": path,
        "root_path": "",
        "headers": [],
    }
    matched: list[str] = []
    for route in app.router.routes:
        template = getattr(route, "path", None)
        if template is None or template == path:
            continue
        if route.matches(scope)[0] != Match.NONE:
            matched.append(template)
    return matched


def _routes_declaring(app: Starlette, path: str) -> list[str]:
    """The top-level routes of *app* declared at the literal *path*, each named with its methods.

    A mount answers every method, as ``reject_health_collision`` counts it.
    """
    return [
        f"{getattr(route, 'name', None)!r} "
        f"({', '.join(sorted(getattr(route, 'methods', None) or ('every method',)))})"
        for route in app.router.routes
        if getattr(route, "path", None) == path
    ]
