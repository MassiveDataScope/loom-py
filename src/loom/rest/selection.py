"""What REST interfaces declare, and which of their routes one composition serves.

A declaration is read from the interface class and never written back. Every
composition of an application reads the same declarations; a composition only
decides which of them it serves and which Python routes it disables. Everything
that needs no compiled plan is refused here, so the deploy manifest and the
mount refuse the same input.
"""

from __future__ import annotations

import contextlib
import inspect
import keyword
import re
from collections import Counter
from collections.abc import Collection, Generator, Iterable
from dataclasses import dataclass, field
from enum import Enum, IntEnum, StrEnum
from http import HTTPStatus
from typing import Any, NamedTuple, Self, TypeVar

from loom.core.config.errors import ConfigError
from loom.core.engine.errors import CompilationError
from loom.core.engine.signature import ExecuteSignature
from loom.core.errors import InvalidUse, InvalidValue, UnsupportedBoundaryType
from loom.core.model import msgspec_type
from loom.core.model._json_schema import DEFS, definition, is_scalar
from loom.core.model.inference import Annotation
from loom.core.use_case.use_case import UseCase
from loom.rest.constants import QueryParam
from loom.rest.model import RestInterface, RestRoute

_MAX_LISTED_CANDIDATES = 20
_BRACED = re.compile(r"\{([^{}]*)\}")
_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_WRITE_METHODS = frozenset({"POST", "PUT", "PATCH", "DELETE"})


class InterfaceCompilationError(Exception):
    """Raised when a RestInterface fails structural validation at startup.

    Example::

        raise InterfaceCompilationError(
            "UserRestInterface: duplicate route (GET, /{user_id})"
        )
    """


class UncomposableDeclaration(ConfigError):
    """A declaration start-up would refuse to compose, reported against where it is written."""

    @classmethod
    @contextlib.contextmanager
    def at(cls, where: str) -> Generator[None]:
        """Report what start-up would refuse inside the block as this error, naming *where*.

        Raises:
            UncomposableDeclaration: A use case, job or REST declaration does
                not compose; the fault is chained as the cause.
        """
        try:
            yield
        except (CompilationError, InterfaceCompilationError, InvalidUse, InvalidValue) as exc:
            raise cls(f"{where} cannot be composed: {exc}") from exc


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

    def written_label(self, route: RestRoute) -> str:
        """Render the route's declared path without the interface prefix."""
        return RouteKey(self.method, route.path).label


@dataclass(frozen=True, slots=True)
class PathParameter:
    """One path placeholder and the type its segment is validated as."""

    name: str
    validates_as: type

    @classmethod
    def declared_by(cls, route: RestRoute, signature: ExecuteSignature) -> tuple[Self, ...]:
        """Resolve the route's placeholders against its use case's annotations."""
        declared = {parameter.name: parameter.annotation for parameter in signature.parameters}
        return tuple(cls.typed(name, declared.get(name, str)) for name in cls.names_in(route.path))

    @staticmethod
    def names_in(path: str) -> tuple[str, ...]:
        """Return the placeholder names of *path*, in the order written.

        A path is literal text and ``{name}`` placeholders. A name is an ASCII
        identifier that is not a Python keyword, so ``execute`` can declare it,
        and a path writes it once.

        Raises:
            InvalidValue: A brace outside a placeholder; a placeholder that is
                not a name ``execute`` can declare, or the name ``profile``, which
                carries the selected profile; or a name written twice.
        """
        names = tuple(_BRACED.findall(path))
        if set("{}") & set(_BRACED.sub("", path)):
            raise InvalidValue(
                f"path {path!r} has a brace outside a placeholder; write '{{name}}'."
            )
        for name in names:
            if _NAME.fullmatch(name) is None or keyword.iskeyword(name):
                raise InvalidValue(
                    f"placeholder '{{{name}}}' of path {path!r} is not a parameter name: "
                    "write an ASCII identifier that is not a Python keyword, without a converter."
                )
            if name == QueryParam.PROFILE:
                raise InvalidValue(
                    f"placeholder '{{{name}}}' of path {path!r} has the name loom passes the "
                    "selected profile under; rename the placeholder."
                )
        repeated = sorted(name for name, seen in Counter(names).items() if seen > 1)
        if repeated:
            raise InvalidValue(f"path {path!r} writes {', '.join(repeated)} more than once.")
        return names

    @classmethod
    def typed(cls, name: str, annotation: Any) -> Self:
        """Resolve the transport type of a single URL segment.

        Raises:
            InvalidValue: The annotation cannot be described as a text scalar.
        """
        base = Annotation(annotation).column_base.annotation
        if base in (Any, inspect.Parameter.empty):
            return cls(name, str)
        refusal = InvalidValue(
            f"path parameter {name!r} is annotated {annotation!r}. A path parameter "
            "must be a non-binary string, integer, number, boolean, an IntEnum or an enum "
            "with string values, or a Literal of strings, integers, booleans or None. "
            "The annotation may be optional."
        )
        if isinstance(base, TypeVar):
            raise refusal
        if (
            isinstance(base, type)
            and issubclass(base, Enum)
            and not issubclass(base, IntEnum)
            and any(not isinstance(member.value, str) for member in base)
        ):
            raise refusal
        try:
            schema = msgspec_type(base).schema()
        except (UnsupportedBoundaryType, TypeError, NameError) as exc:
            raise refusal from exc
        target = definition(schema, schema.get(DEFS, {}))
        if not is_scalar(target) or "contentEncoding" in target:
            raise refusal
        return cls(name, base if isinstance(base, type) else str)


@dataclass(frozen=True, slots=True)
class KeyedRoute:
    """A route of one interface, under the key it publishes, with its use case's signature."""

    key: RouteKey
    route: RestRoute
    signature: ExecuteSignature
    path_parameters: tuple[PathParameter, ...]

    @classmethod
    def from_route(cls, interface: type[RestInterface[Any]], route: RestRoute) -> Self:
        """Key *route* under *interface* and validate its declaration.

        Raises:
            InterfaceCompilationError: The route declares no method; it declares
                status ``201`` while its use case returns ``Created``; or it is
                public while it or its interface requires roles, or while its
                use case declares ``Caller()``; or its path is not literal text and
                ``{name}`` placeholders (:meth:`PathParameter.names_in`), or a path
                annotation is unsupported.
            CompilationError: The use case's signature cannot be read (see
                :class:`~loom.core.engine.signature.ExecuteSignature`).
        """
        key = RouteKey.from_route(interface, route)
        signature = ExecuteSignature(route.use_case)
        name = interface.__qualname__
        try:
            path_parameters = PathParameter.declared_by(route, signature)
        except InvalidValue as exc:
            raise InterfaceCompilationError(
                f"{name}: route {key.written_label(route)}: {exc}"
            ) from exc
        keyed = cls(key, route, signature, path_parameters)
        _, created_type = keyed.signature.result_types
        if created_type is not None and route.status_code == HTTPStatus.CREATED:
            raise InterfaceCompilationError(
                f"{name}: route {keyed.written_label} has status_code 201 "
                "and its use case returns Created, which answers 201 itself; declare the "
                "status of the other result instead."
            )
        if not route.public:
            return keyed
        roles = route.requires_roles or interface.requires_roles
        if roles:
            raise InterfaceCompilationError(
                f"{name}: route {keyed.written_label} is public and requires roles {roles!r}; "
                "a public route has no caller to hold a role"
            )
        if keyed.signature.declares_caller:
            raise InterfaceCompilationError(
                f"{name}: route {keyed.written_label} is public but "
                f"{route.use_case.__qualname__}.execute declares Caller(); "
                "a public route has no caller"
            )
        return keyed

    @property
    def written_label(self) -> str:
        """The method and the path as the route declares it, without the prefix."""
        return self.key.written_label(self.route)


@dataclass(frozen=True, slots=True)
class DeclaredInterface:
    """An interface and every route it declares, the same in every composition."""

    interface: type[RestInterface[Any]]
    routes: tuple[KeyedRoute, ...]

    @classmethod
    def from_interface(cls, interface: type[RestInterface[Any]]) -> Self:
        """Read the declaration of *interface* once, key each route and check the declaration.

        Raises:
            InterfaceCompilationError: The interface is a template, its prefix is empty
                or holds a placeholder, it declares no route, one method and path is
                written twice, or a route fails :meth:`KeyedRoute.from_route`.
            CompilationError: As :meth:`KeyedRoute.from_route`.
            InvalidUse: As :meth:`~loom.rest.model.RestInterface.refuse_faulty_definition`.
            InvalidValue: As :meth:`~loom.rest.model.RestInterface.declared_routes`.
        """
        interface.refuse_faulty_definition()
        name = interface.__qualname__
        if interface.is_template:
            raise InterfaceCompilationError(
                f"{name}: a template cannot be served; name its model in a subclass."
            )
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
            keyed = KeyedRoute.from_route(interface, route)
            if keyed.key in routes:
                raise InterfaceCompilationError(
                    f"{name}: duplicate route {keyed.written_label}.  "
                    "Each (method, path) pair must be unique within a RestInterface."
                )
            routes[keyed.key] = keyed
        return cls(interface, tuple(routes.values()))

    @property
    def keys(self) -> frozenset[RouteKey]:
        """The key of every declared route."""
        return frozenset(keyed.key for keyed in self.routes)

    @property
    def use_cases(self) -> tuple[type[UseCase[Any, Any, Any]], ...]:
        """The use cases of every declared route, each once, first seen first."""
        return tuple(dict.fromkeys(keyed.route.use_case for keyed in self.routes))


@dataclass(frozen=True, slots=True)
class ServedInterface:
    """A declaration one composition serves, with the routes it disables.

    *disabled* keeps only the keys the declaration declares, whatever it is
    given, so two selections of one declaration are equal when they serve the
    same routes.

    Attributes:
        served: The declared routes that are not disabled, in declaration order.
    """

    declared: DeclaredInterface
    disabled: frozenset[RouteKey] = frozenset()
    served: tuple[KeyedRoute, ...] = field(init=False)

    def __post_init__(self) -> None:
        disabled = self.disabled & self.declared.keys
        served = tuple(k for k in self.declared.routes if k.key not in disabled)
        object.__setattr__(self, "disabled", disabled)
        object.__setattr__(self, "served", served)

    @property
    def interface(self) -> type[RestInterface[Any]]:
        """The interface class the declaration was read from."""
        return self.declared.interface


@dataclass(frozen=True, slots=True)
class RouteSelection:
    """The routes one composition serves; the mount and the manifest read this one value.

    No two served routes share a key: a selection refuses that when it is built.

    Raises:
        InterfaceCompilationError: Two served routes publish one key, naming
            both origins.
    """

    python: tuple[ServedInterface, ...] = ()
    config: tuple[ServedInterface, ...] = ()

    def __post_init__(self) -> None:
        pillars = ((_RouteOrigin.PYTHON, self.python), (_RouteOrigin.CONFIG, self.config))
        routes = (
            (origin, served, keyed)
            for origin, interfaces in pillars
            for served in interfaces
            for keyed in served.served
        )
        seen: dict[RouteKey, _SeenRoute] = {}
        for origin, served, keyed in routes:
            incoming = _SeenRoute(origin, served.interface.__qualname__)
            if keyed.key in seen:
                raise InterfaceCompilationError(
                    seen[keyed.key].collision_message(keyed.key, incoming)
                )
            seen[keyed.key] = incoming

    @property
    def interfaces(self) -> tuple[ServedInterface, ...]:
        """Every served interface in mount order: Python first, then YAML."""
        return (*self.python, *self.config)

    @property
    def published_routes(self) -> tuple[KeyedRoute, ...]:
        """Every served route, in mount order."""
        return tuple(keyed for served in self.interfaces for keyed in served.served)

    @property
    def published_keys(self) -> tuple[RouteKey, ...]:
        """The key of every served route, in mount order."""
        return tuple(keyed.key for keyed in self.published_routes)

    @property
    def public_writes(self) -> tuple[RouteKey, ...]:
        """The key of every served route that is public and changes state, in mount order."""
        return tuple(
            keyed.key
            for keyed in self.published_routes
            if keyed.route.public and keyed.key.method in _WRITE_METHODS
        )


class _RouteOrigin(StrEnum):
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
        interface: The qualified name of the interface that declared it.
    """

    origin: _RouteOrigin
    interface: str

    @property
    def label(self) -> str:
        """The origin and the interface, as a collision error names them."""
        return f"{self.origin} ({self.interface})"

    def collision_message(self, key: RouteKey, duplicate: _SeenRoute) -> str:
        """Describe a route collision and the resolution for its origins."""
        remedy = (
            "remove the duplicate declaration."
            if self.origin == duplicate.origin
            else "disable the Python route and redeclare it in app.rest.interfaces "
            "to change it per environment instead."
        )
        return (
            f"route {key.label} is declared twice: {self.label} and {duplicate.label}. "
            f"A route may be declared by only one origin; {remedy}"
        )


@dataclass(frozen=True, slots=True)
class RouteSources:
    """Every declaration a composition may serve, read once per application.

    Args:
        python: Declarations of ``RestInterface`` subclasses written in code.
            Selected first, deterministically.
        config: Declarations of interfaces built from ``app.rest.interfaces``
            (see :mod:`loom.rest.config`). Selected after *python*.
    """

    python: tuple[DeclaredInterface, ...] = ()
    config: tuple[DeclaredInterface, ...] = ()

    @classmethod
    def from_interfaces(
        cls,
        python: Iterable[type[RestInterface[Any]]] = (),
        config: Iterable[type[RestInterface[Any]]] = (),
    ) -> Self:
        """Read the declaration of every interface once.

        Raises:
            InterfaceCompilationError: As :meth:`DeclaredInterface.from_interface`.
            CompilationError: As :meth:`DeclaredInterface.from_interface`.
            InvalidUse: As :meth:`DeclaredInterface.from_interface`.
            InvalidValue: As :meth:`~loom.rest.model.RestInterface.declared_routes`.
        """
        return cls(
            python=tuple(map(DeclaredInterface.from_interface, python)),
            config=tuple(map(DeclaredInterface.from_interface, config)),
        )

    @property
    def python_use_cases(self) -> tuple[type[UseCase[Any, Any, Any]], ...]:
        """The use cases of every route a Python interface declares, disabled ones included."""
        return self._use_cases_of(self.python)

    @property
    def config_use_cases(self) -> tuple[type[UseCase[Any, Any, Any]], ...]:
        """The use cases of every route a YAML interface declares."""
        return self._use_cases_of(self.config)

    @property
    def use_cases(self) -> tuple[type[UseCase[Any, Any, Any]], ...]:
        """The use cases of both pillars, each once, Python first."""
        return tuple(dict.fromkeys((*self.python_use_cases, *self.config_use_cases)))

    def select_routes(
        self,
        served: Collection[type[RestInterface[Any]]] | None = None,
        disabled: Iterable[tuple[str, str]] = (),
    ) -> RouteSelection:
        """Select what one composition serves; call it once per composition.

        Each *disabled* entry must name a route some Python declaration
        declares, served or not. YAML declarations follow the Python ones, so
        one may redeclare a disabled Python route.

        Args:
            served: The interfaces this composition serves; every one when ``None``.
            disabled: ``(method, full_path)`` pairs of Python-declared routes
                declared but not served; this never targets *config*.

        Raises:
            InterfaceCompilationError: A disabled entry names no Python-declared
                route (a typo, an operation ``include`` leaves out, a YAML-only
                route), or two served routes publish one key.
        """
        targets = self._disabled_targets(disabled)
        return RouteSelection(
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

    @staticmethod
    def _use_cases_of(
        declarations: tuple[DeclaredInterface, ...],
    ) -> tuple[type[UseCase[Any, Any, Any]], ...]:
        return tuple(
            dict.fromkeys(use_case for declared in declarations for use_case in declared.use_cases)
        )

    def _disabled_targets(self, disabled: Iterable[tuple[str, str]]) -> frozenset[RouteKey]:
        targets = frozenset(RouteKey(method.upper(), path) for method, path in disabled)
        if not targets:
            return targets
        declared = frozenset(key for interface in self.python for key in interface.keys)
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


__all__ = [
    "DeclaredInterface",
    "InterfaceCompilationError",
    "KeyedRoute",
    "RouteKey",
    "RouteSelection",
    "RouteSources",
    "ServedInterface",
    "UncomposableDeclaration",
]
