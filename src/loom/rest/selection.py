"""What REST interfaces declare, and which of their routes one composition serves.

A declaration is read from the interface class and never written back. Every
composition of an application reads the same declarations; a composition only
decides which of them it serves and which Python routes it disables. Everything
that needs no compiled plan is refused here, so the deploy manifest and the
mount refuse the same input.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable
from dataclasses import dataclass
from enum import Enum
from typing import Any, NamedTuple, Self

from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute

_MAX_LISTED_CANDIDATES = 20


class InterfaceCompilationError(Exception):
    """Raised when a RestInterface fails structural validation at startup.

    Example::

        raise InterfaceCompilationError(
            "UserRestInterface: duplicate route (GET, /{user_id})"
        )
    """


class RouteKey(NamedTuple):
    """The uppercase HTTP method and path of a route.

    :meth:`from_route` builds the mounted form, with the interface prefix; a
    declaration diagnostic carries the path as declared.
    """

    method: str
    full_path: str

    @classmethod
    def from_route(cls, interface: type[RestInterface[Any]], route: RestRoute) -> RouteKey:
        """Build the key from a route declaration and its interface prefix.

        Raises:
            InterfaceCompilationError: If the route declares no method.
        """
        if not route.method:
            raise InterfaceCompilationError(
                f"{interface.__qualname__}: RestRoute for {route.use_case.__qualname__!r} "
                "is missing 'method'."
            )
        method = route.method.upper()
        prefix = interface.prefix.rstrip("/")
        path = f"{prefix}{route.path}" if route.path else prefix or "/"
        return cls(method, path)

    @property
    def label(self) -> str:
        """Render the method and quoted path for compilation diagnostics."""
        return f"({self.method}, {self.full_path!r})"


@dataclass(frozen=True, slots=True)
class KeyedRoute:
    """A route of one interface, under the key it publishes."""

    key: RouteKey
    route: RestRoute


@dataclass(frozen=True, slots=True)
class DeclaredInterface:
    """An interface and every route it declares, the same in every composition."""

    interface: type[RestInterface[Any]]
    routes: tuple[KeyedRoute, ...]

    @classmethod
    def from_interface(cls, interface: type[RestInterface[Any]]) -> Self:
        """Read the declaration of *interface* once, key each route and check the declaration.

        Raises:
            InterfaceCompilationError: The prefix is empty or holds a placeholder,
                the interface declares no route, a route has no method, or one
                method and path is written twice.
            InvalidValue: As :meth:`~loom.rest.model.RestInterface.declared_routes`.
        """
        name = interface.__qualname__
        if not interface.prefix:
            raise InterfaceCompilationError(
                f"{name}: 'prefix' must be a non-empty string (e.g. '/users')."
            )
        if "{" in interface.prefix:
            raise InterfaceCompilationError(
                f"{name}: 'prefix' {interface.prefix!r} contains a path "
                "placeholder.  Placeholders in 'prefix' are not bound to the use case; "
                "put the placeholder in the route 'path' instead."
            )
        declared = interface.declared_routes()
        if not declared:
            raise InterfaceCompilationError(
                f"{name}: 'routes' is empty.  Declare at least one RestRoute to expose."
            )
        routes: dict[RouteKey, KeyedRoute] = {}
        for route in declared:
            keyed = KeyedRoute(RouteKey.from_route(interface, route), route)
            if keyed.key in routes:
                written = RouteKey(keyed.key.method, route.path)
                raise InterfaceCompilationError(
                    f"{name}: duplicate route {written.label}.  "
                    "Each (method, path) pair must be unique within a RestInterface."
                )
            routes[keyed.key] = keyed
        return cls(interface, tuple(routes.values()))

    @property
    def use_cases(self) -> tuple[type[UseCase[Any, Any, Any]], ...]:
        """The use cases of every declared route, each once, first seen first."""
        return tuple(dict.fromkeys(keyed.route.use_case for keyed in self.routes))


@dataclass(frozen=True, slots=True)
class ServedInterface:
    """A declaration one composition serves, with the routes it disables."""

    declared: DeclaredInterface
    disabled: frozenset[RouteKey] = frozenset()

    @property
    def interface(self) -> type[RestInterface[Any]]:
        """The interface class the declaration was read from."""
        return self.declared.interface

    @property
    def served(self) -> tuple[KeyedRoute, ...]:
        """The declared routes that are not disabled, in declaration order."""
        return tuple(keyed for keyed in self.declared.routes if keyed.key not in self.disabled)


@dataclass(frozen=True, slots=True)
class RouteSelection:
    """The routes one composition serves; the mount and the manifest read this one value."""

    python: tuple[ServedInterface, ...] = ()
    config: tuple[ServedInterface, ...] = ()

    @property
    def interfaces(self) -> tuple[ServedInterface, ...]:
        """Every served interface in mount order: Python first, then YAML."""
        return (*self.python, *self.config)

    @property
    def published_keys(self) -> tuple[RouteKey, ...]:
        """The key of every served route, in mount order."""
        return tuple(keyed.key for served in self.interfaces for keyed in served.served)


class _RouteOrigin(Enum):
    """Which pillar declared a route — the label a collision error names.

    Python-declared interfaces are selected first, so they always win this
    label, never precedence over which route is kept — there is none.
    """

    PYTHON = "a Python interface"
    CONFIG = "an app.rest.interfaces entry"


class _SeenRoute(NamedTuple):
    """A previously selected route, tracked for collision detection.

    Args:
        origin: Origin that declared this route — used to pick the right
            advice when a later route collides with this one.
        label: Human-readable ``"{origin} ({interface})"`` used in the error.
    """

    origin: _RouteOrigin
    label: str

    def collision_message(self, key: RouteKey, duplicate: _SeenRoute) -> str:
        """Describe a route collision and the resolution for its origins."""
        header = f"route {key.label} is declared twice: {self.label} and {duplicate.label}."
        if self.origin == duplicate.origin:
            advice = (
                " A route may be declared by only one origin; remove the duplicate declaration."
            )
        else:
            advice = (
                " A route may be declared by only one origin; disable the "
                "Python route and redeclare it in app.rest.interfaces to "
                "change it per environment instead."
            )
        return header + advice


@dataclass(frozen=True, slots=True)
class RouteSources:
    """Every declaration a composition may serve, and the Python routes it disables.

    Args:
        python: Declarations of ``RestInterface`` subclasses written in code.
            Selected first, deterministically.
        config: Declarations of interfaces built from ``app.rest.interfaces``
            (see :mod:`loom.rest.config`). Selected after *python*.
        disabled: ``(method, full_path)`` pairs of Python-declared routes that
            are declared but not served; this never targets *config*.
    """

    python: tuple[DeclaredInterface, ...] = ()
    config: tuple[DeclaredInterface, ...] = ()
    disabled: tuple[tuple[str, str], ...] = ()

    @classmethod
    def from_interfaces(
        cls,
        python: Iterable[type[RestInterface[Any]]] = (),
        config: Iterable[type[RestInterface[Any]]] = (),
        disabled: Iterable[tuple[str, str]] = (),
    ) -> Self:
        """Read the declaration of every interface once.

        Raises:
            InterfaceCompilationError: As :meth:`DeclaredInterface.from_interface`.
            InvalidValue: As :meth:`~loom.rest.model.RestInterface.declared_routes`.
        """
        return cls(
            python=tuple(map(DeclaredInterface.from_interface, python)),
            config=tuple(map(DeclaredInterface.from_interface, config)),
            disabled=tuple(disabled),
        )

    @property
    def use_cases(self) -> tuple[type[UseCase[Any, Any, Any]], ...]:
        """The use cases of every declared route, disabled ones included, Python first."""
        return tuple(
            dict.fromkeys(
                use_case
                for declared in (*self.python, *self.config)
                for use_case in declared.use_cases
            )
        )

    def select_routes(
        self, served: Collection[type[RestInterface[Any]]] | None = None
    ) -> RouteSelection:
        """Select what one composition serves; call it once per composition.

        Each ``disabled`` entry must name a route some Python declaration
        declares, served or not. YAML declarations follow the Python ones, so
        one may redeclare a disabled Python route. Last, no two served routes
        may share a key.

        Args:
            served: The interfaces this composition serves; every one when ``None``.

        Raises:
            InterfaceCompilationError: A disabled entry names no Python-declared
                route (a typo, an operation ``include`` leaves out, a YAML-only
                route), or two served routes publish one key.
        """
        targets = self._disabled_targets()
        selection = RouteSelection(
            python=tuple(
                ServedInterface(declared, targets)
                for declared in self.python
                if served is None or declared.interface in served
            ),
            config=tuple(
                ServedInterface(declared)
                for declared in self.config
                if served is None or declared.interface in served
            ),
        )
        self._refuse_collisions(selection)
        return selection

    def _disabled_targets(self) -> frozenset[RouteKey]:
        targets = frozenset(RouteKey(method.upper(), path) for method, path in self.disabled)
        if not targets:
            return targets
        declared = {keyed.key for interface in self.python for keyed in interface.routes}
        unmatched = targets - declared
        if unmatched:
            rendered = ", ".join(key.label for key in sorted(unmatched))
            raise InterfaceCompilationError(
                f"app.rest.disable_routes names {rendered}, which "
                "matches no route declared by a Python interface. This only "
                "covers routes declared in code (Python RestInterface "
                "subclasses) — a config-declared route is removed by deleting "
                "it from app.rest.interfaces, and a route mounted outside "
                "the selected interfaces (e.g. the health check) is never a target. "
                "Name the full path, prefix included, of a Python-declared "
                "route that would otherwise be published — check for a typo "
                "or a route already removed. "
                f"{self._disabling_candidates_message(declared)}"
            )
        return targets

    @staticmethod
    def _disabling_candidates_message(keys: Iterable[RouteKey]) -> str:
        """Render the route keys eligible for disablement, sorted and capped."""
        candidates = sorted(keys)
        if not candidates:
            return "no Python-declared route is eligible for disablement."
        shown = candidates[:_MAX_LISTED_CANDIDATES]
        rendered = ", ".join(key.label for key in shown)
        omitted = len(candidates) - len(shown)
        suffix = f", and {omitted} more" if omitted else ""
        return f"eligible routes are: {rendered}{suffix}."

    @staticmethod
    def _refuse_collisions(selection: RouteSelection) -> None:
        """Refuse two served routes under one key, naming both origins."""
        seen: dict[RouteKey, _SeenRoute] = {}
        for origin, interfaces in (
            (_RouteOrigin.PYTHON, selection.python),
            (_RouteOrigin.CONFIG, selection.config),
        ):
            for served in interfaces:
                incoming = _SeenRoute(origin, f"{origin.value} ({served.interface.__qualname__})")
                for keyed in served.served:
                    if keyed.key in seen:
                        raise InterfaceCompilationError(
                            seen[keyed.key].collision_message(keyed.key, incoming)
                        )
                    seen[keyed.key] = incoming


__all__ = [
    "DeclaredInterface",
    "InterfaceCompilationError",
    "KeyedRoute",
    "RouteKey",
    "RouteSelection",
    "RouteSources",
    "ServedInterface",
]
