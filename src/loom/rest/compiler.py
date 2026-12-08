"""RestInterface compiler.

Validates and compiles :class:`~loom.rest.model.RestInterface` declarations
into :class:`CompiledRoute` records at startup.  No reflection or validation
occurs after compilation.

Compilation steps per interface:

1. Validate the interface: a non-empty ``prefix`` without a placeholder and
   a non-empty ``routes``.
2. For each :class:`~loom.rest.model.RestRoute`:

   - Verify ``method`` and a compiled :class:`~loom.core.engine.plan.ExecutionPlan`.
   - Resolve the result type and the type a ``Created`` result wraps,
     refusing a ``Created`` that does not wrap another member of the result
     or sits on a route whose ``status_code`` is ``201``.
   - Refuse a ``(method, path)`` pair declared twice in the interface.
   - Resolve the pagination mode, the default and allowed profiles
     (route → interface → global), and profile exposure and the required
     roles (route → interface).
   - Read the fields of a ``Query()`` parameter, refusing a non-scalar field,
     a name shared with a path parameter or ``profile``, or a ``QuerySpec``
     parameter next to it.
   - Resolve the filterable and sortable columns of a ``QuerySpec`` route
     (route → interface) against its use case's model, refusing a field
     reference rooted elsewhere, a name that is not a scalar column of that
     model, and a route-level declaration on a route without a ``QuerySpec``.
   - Refuse ``expose_profile`` without ``allowed_profiles``.
"""

from __future__ import annotations

import functools
import inspect
import logging
import operator
import typing
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import Enum
from http import HTTPStatus
from typing import Any, NamedTuple

import msgspec

from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.execution_observer import ExecutionObserver
from loom.core.engine.plan import ExecutionPlan
from loom.core.errors import InvalidValue, UnsupportedBoundaryType
from loom.core.log_names import LogField
from loom.core.model import ModelDeclaration, is_pydantic_model, loom_type, msgspec_type
from loom.core.model._json_schema import DEFS, DEFS_PREFIX, REF, definition, without_null
from loom.core.model.inference import Annotation
from loom.core.stores.repository.cursor import cursor_carries
from loom.core.stores.repository.query import CursorResult, PageResult, QuerySpec
from loom.core.use_case.field_ref import FieldRef
from loom.core.use_case.outcome import Created
from loom.core.use_case.use_case import UseCase
from loom.rest.constants import LIMIT_DEFAULT, QueryParam
from loom.rest.event import RestEvent
from loom.rest.model import (
    ALL,
    DeclaredFields,
    PaginationMode,
    RestApiDefaults,
    RestInterface,
    RestRoute,
)

_logger = logging.getLogger(__name__)


class RouteKey(NamedTuple):
    """The uppercase HTTP method and absolute path of a published route."""

    method: str
    full_path: str

    @classmethod
    def from_route(cls, interface: type[RestInterface[Any]], route: RestRoute) -> RouteKey:
        """Build the key from a route declaration and its interface prefix."""
        method = (route.method or "").upper()
        prefix = interface.prefix.rstrip("/")
        path = f"{prefix}{route.path}" if route.path else prefix or "/"
        return cls(method, path)


class _RouteOrigin(Enum):
    """Which pillar declared a route — the label a collision error names.

    Python-declared interfaces are compiled first, so they always win this
    label, never precedence over which route is kept — there is none.
    """

    PYTHON = "a Python interface"
    CONFIG = "an app.rest.interfaces entry"


class _SeenRoute(NamedTuple):
    """A previously compiled route, tracked for collision detection.

    Args:
        origin: Origin that declared this route — used to pick the right
            advice when a later route collides with this one.
        label: Human-readable ``"{origin} ({interface})"`` used in the error.
    """

    origin: _RouteOrigin
    label: str

    def collision_message(self, key: RouteKey, duplicate: _SeenRoute) -> str:
        """Describe a route collision and the resolution for its origins."""
        header = (
            f"route ({key.method}, {key.full_path!r}) is declared twice: "
            f"{self.label} and {duplicate.label}."
        )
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


_MAX_LISTED_CANDIDATES = 20


@dataclass(frozen=True)
class RouteSources:
    """Everything that decides which routes mount, and from which origin.

    Groups the Python interfaces, the configuration-declared interfaces, and
    the disabled Python routes for :meth:`RestInterfaceCompiler.compile_sources`.

    Args:
        python: ``RestInterface`` subclasses declared in code. Compiled
            first, deterministically.
        config: ``RestInterface`` subclasses built from
            ``app.rest.interfaces`` (see :mod:`loom.rest.config`). Compiled
            after *python*.
        disabled: ``(method, full_path)`` pairs to drop from the routes
            declared by *python* — see
            :meth:`RestInterfaceCompiler.compile_sources`; this never
            targets *config*.
        unserved: Python interfaces served by another function, left out of
            *python*. Only their declared route keys are read, to validate *disabled*.
    """

    python: Sequence[type[RestInterface[Any]]] = ()
    config: Sequence[type[RestInterface[Any]]] = ()
    disabled: Sequence[tuple[str, str]] = ()
    unserved: Sequence[type[RestInterface[Any]]] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "unserved", tuple(self.unserved))
        object.__setattr__(
            self,
            "python",
            tuple(interface for interface in self.python if interface not in self.unserved),
        )
        object.__setattr__(self, "config", tuple(self.config))
        object.__setattr__(self, "disabled", tuple(self.disabled))

    def published_keys(self) -> list[RouteKey]:
        """List the keys that compile_sources mounts, in order, without compiling.

        Raises:
            InterfaceCompilationError: If a disabled entry matches no Python-declared route.
        """
        disabled = self.disabled_keys()
        python = (
            RouteKey.from_route(interface, route)
            for interface in self.python
            for route in interface.routes
        )
        published = [key for key in python if key not in disabled]
        published.extend(
            RouteKey.from_route(interface, route)
            for interface in self.config
            for route in interface.routes
        )
        return published

    @functools.cached_property
    def disable_targets(self) -> frozenset[RouteKey]:
        """Canonical keys named by the Python route disables."""
        return frozenset(RouteKey(method.upper(), path) for method, path in self.disabled)

    def disabled_keys(self) -> frozenset[RouteKey]:
        """Return the disabled keys after checking all Python route declarations.

        Raises:
            InterfaceCompilationError: If a disabled entry matches no route in python or unserved.
        """
        if not self.disabled:
            return frozenset()
        targets = self.disable_targets
        declared = {
            RouteKey.from_route(interface, route)
            for interface in (*self.python, *self.unserved)
            for route in interface.routes
        }
        unmatched = targets - declared
        if unmatched:
            rendered = ", ".join(f"({method}, {path!r})" for method, path in sorted(unmatched))
            raise InterfaceCompilationError(
                f"app.rest.disable_routes names {rendered}, which "
                "matches no route declared by a Python interface. This only "
                "covers routes declared in code (Python RestInterface "
                "subclasses) — a config-declared route is removed by deleting "
                "it from app.rest.interfaces, and a route mounted outside "
                "compile_sources (e.g. the health check) is never a target. "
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
        rendered = ", ".join(f"({method}, {path!r})" for method, path in shown)
        omitted = len(candidates) - len(shown)
        suffix = f", and {omitted} more" if omitted else ""
        return f"eligible routes are: {rendered}{suffix}."


class InterfaceCompilationError(Exception):
    """Raised when a RestInterface fails structural validation at startup.

    Args:
        message: Human-readable description of the compilation failure.

    Example::

        raise InterfaceCompilationError(
            "UserRestInterface: duplicate route (GET, /{user_id})"
        )
    """


@dataclass(frozen=True, slots=True)
class _ExecuteSignature:
    """The execute signature of a use case exposed through REST."""

    use_case: type[UseCase[Any, Any, Any]]

    def param_types(self) -> tuple[tuple[str, Any], ...]:
        """Named parameters in signature order, with raw annotations as fallback."""
        signature = inspect.signature(self.use_case.execute)
        hints = self._hints()

        result: list[tuple[str, Any]] = []
        variadic = (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
        for name, param in signature.parameters.items():
            if name == "self" or param.kind in variadic:
                continue
            annotation = hints.get(name, param.annotation)
            result.append((name, annotation))
        return tuple(result)

    def result_types(self) -> tuple[Any, Any]:
        """The result types for the route status and for ``201``.

        Returns:
            The result type without ``Created``, answered with the route's
            status, and the type ``Created`` wraps, answered with ``201``; that
            second item is ``None`` when the result names no ``Created``.

        Raises:
            InterfaceCompilationError: ``Created`` appears more than once, is not
                parameterised, or wraps a type that is not another member of the
                result union.
        """
        result_type = self._hints().get("return", Any)
        members = Annotation(result_type).alternatives
        created = [m for m in members if m is Created or typing.get_origin(m) is Created]
        if not created:
            return result_type, None
        others = tuple(m for m in members if m not in created)
        wrapped = typing.get_args(created[0])
        if len(created) > 1 or not wrapped or wrapped[0] not in others:
            raise InterfaceCompilationError(
                f"{self.use_case.__qualname__}.execute returns {result_type!r}: a use case "
                "that may create declares `T | Created[T]`, with one Created wrapping "
                "one of the other members of the result."
            )
        return functools.reduce(operator.or_, others), wrapped[0]

    def _hints(self) -> dict[str, Any]:
        """Resolved annotations, or an empty mapping when resolution fails."""
        try:
            return typing.get_type_hints(self.use_case.execute)
        except Exception:
            return {}


_SCALAR_TYPES = frozenset({"string", "integer", "number", "boolean"})


@dataclass(frozen=True)
class QueryField:
    """One query parameter a ``Query()`` route accepts.

    Args:
        name: Wire name of the parameter.
        required: ``True`` when the field has no default.
        schema: JSON Schema of the value without its ``null`` branch. An enum
            is a ``$ref`` into the ``$defs`` the schema carries.
    """

    name: str
    required: bool
    schema: Mapping[str, Any]

    @classmethod
    def from_schema(
        cls, name: str, prop: Mapping[str, Any], required: bool, definitions: Mapping[str, Any]
    ) -> typing.Self:
        """Build a scalar query field from its JSON Schema.

        Raises:
            InvalidValue: The field schema cannot be carried by a query parameter.
        """
        schema = without_null(prop)
        target = definition(schema, definitions)
        if "enum" not in target and target.get("type") not in _SCALAR_TYPES:
            raise InvalidValue(
                f"query field {name!r} must be a string (UUID, date-time and other string "
                "formats included), integer, number, boolean, enum or Literal, optionally None."
            )
        ref = schema.get(REF)
        if ref is not None:
            schema = {**schema, DEFS: {ref.removeprefix(DEFS_PREFIX): target}}
        return cls(name=name, required=required, schema=schema)

    @classmethod
    def declared_by(cls, query_type: type[Any]) -> tuple[QueryField, ...]:
        """Read the query parameters a ``Query()`` type declares, in declaration order.

        Raises:
            InvalidValue: A field is not a scalar a query parameter can carry.
        """
        document = loom_type(query_type).schema()
        definitions = document.get(DEFS, {})
        root = definition(document, definitions)
        required = set(root.get("required", ()))
        return tuple(
            cls.from_schema(name, prop, name in required, definitions)
            for name, prop in root.get("properties", {}).items()
        )


@dataclass(frozen=True)
class CompiledRoute:
    """Fully resolved route ready for transport binding.

    Produced by :class:`RestInterfaceCompiler` for each valid route declaration.
    All policy fields are resolved — no further lookup is needed at request time.

    Args:
        interface_name: Qualified name of the originating ``RestInterface``.
        route: Original :class:`~loom.rest.model.RestRoute` declaration.
        full_path: Absolute HTTP path (``interface.prefix + route.path``).
        effective_pagination_mode: Resolved pagination strategy after applying
            route → interface → global precedence.
        effective_profile_default: Resolved default profile name.
        effective_allowed_profiles: Resolved set of allowed profiles.
        effective_expose_profile: Whether ``?profile=...`` is publicly
            accepted for this route.
        effective_allow_pagination_override: Whether callers may override
            pagination mode via query parameters for this route.
        effective_requires_roles: Resolved roles granting access to this
            route, after applying route → interface precedence.  Empty means
            the route declares no role requirement.
        effective_max_limit: Ceiling applied to the ``?limit=`` query
            parameter of this route.
        query_fields: Parameters the route's ``Query()`` declares; empty
            when the use case declares none.
        filter_fields: ``(column, annotation)`` of each column a client may
            filter the route's ``QuerySpec`` on, the annotation without its
            ``Annotated`` metadata; empty when the route filters nothing.
        sort_fields: Columns a client may sort the route's ``QuerySpec`` by:
            the declared ``sortable`` ones and the primary key.
        result_type: Result type of ``execute`` without its ``Created``
            member, answered with the route's ``status_code``.
        created_type: Type a ``Created`` result wraps, answered with ``201``;
            ``None`` when the use case never returns ``Created``.
        read_only: ``True`` for GET routes — instructs the executor to skip
            the ``UnitOfWork`` transaction for this request.
        interface_tags: OpenAPI tags inherited from the parent ``RestInterface``.
    """

    interface_name: str
    route: RestRoute
    full_path: str
    effective_pagination_mode: PaginationMode
    effective_profile_default: str
    effective_allowed_profiles: tuple[str, ...]
    effective_expose_profile: bool
    effective_allow_pagination_override: bool
    effective_max_limit: int
    read_only: bool = False
    interface_tags: tuple[str, ...] = ()
    execute_param_types: tuple[tuple[str, Any], ...] = ()
    effective_requires_roles: tuple[str, ...] = ()
    query_fields: tuple[QueryField, ...] = ()
    filter_fields: tuple[tuple[str, Any], ...] = ()
    sort_fields: tuple[str, ...] = ()
    result_type: Any = Any
    created_type: Any = None

    @property
    def accepted_pagination_modes(self) -> tuple[PaginationMode, ...]:
        """Return the query pagination modes allowed by the resolved route policy."""
        if self.effective_allow_pagination_override:
            return tuple(PaginationMode)
        return (self.effective_pagination_mode,)

    @property
    def default_limit(self) -> int:
        """Return the effective page size when no limit is requested."""
        return self.clamp_limit(LIMIT_DEFAULT)

    def clamp_limit(self, requested: int) -> int:
        """Cap a validated page size at the route's limit."""
        return min(requested, self.effective_max_limit)

    @property
    def key(self) -> RouteKey:
        """Return the uppercase method and mounted path."""
        return RouteKey(self.route.method.upper(), self.full_path)


@dataclass(frozen=True)
class _ColumnPolicy:
    """Resolves the columns a route lets a client filter or sort on (route → interface).

    Filtering or ordering by a column reveals its values even when the
    response hides them: a client bisects with the rows a filter keeps or
    with their order, and a cursor token carries the sort values and the
    primary key. So every column a route filters or sorts on, and the primary
    key of a route that can serve cursor pages, must be a field of the items
    the route answers with. Only :data:`ALL`, which logs a warning, opens
    every column, hidden ones included.

    Args:
        where: Route label used in compilation errors and warnings.
        path: The route's full path template, the one a warning records.
        model: The use case's model, ``None`` when it declares none.
        takes_query_spec: Whether the use case takes a ``QuerySpec``.
        response: Result type of the use case, ``Created`` removed.
        cursor_pages: Whether the route can serve cursor pages: cursor mode,
            or a client may switch to it.
    """

    where: str
    path: str
    model: type[Any] | None
    takes_query_spec: bool
    response: Any = Any
    cursor_pages: bool = False

    def filter_fields(
        self, on_route: DeclaredFields | None, on_interface: DeclaredFields | None
    ) -> tuple[tuple[str, Any], ...]:
        """Resolve ``filterable``, refusing a column whose type a query value cannot decode.

        Raises:
            InterfaceCompilationError: As :meth:`_shown`, or msgspec cannot
                describe a declared column's type.
        """
        declared = self._declaration("filterable", on_route, on_interface)
        columns = self._shown("filterable", declared, inherited=on_route is None)
        for name, annotation in columns.items():
            try:
                msgspec_type(annotation).schema()
            except (TypeError, UnsupportedBoundaryType) as exc:
                raise InterfaceCompilationError(
                    f"{self.where}: filterable field {name!r} has a type a query value "
                    f"cannot be decoded into: {exc}"
                ) from exc
        return tuple(columns.items())

    def sort_fields(
        self, on_route: DeclaredFields | None, on_interface: DeclaredFields | None
    ) -> tuple[str, ...]:
        """Resolve ``sortable``, then append the primary key as the default order.

        Raises:
            InterfaceCompilationError: As :meth:`_shown`; or the route can
                serve cursor pages and its response does not show the primary
                key (unless ``sortable`` is :data:`ALL`), or a token cannot
                carry the key's type.
        """
        declared = self._declaration("sortable", on_route, on_interface)
        columns = self._shown("sortable", declared, inherited=on_route is None)
        key = self.default_order()
        if self.cursor_pages:
            self._require_cursor_key(key, opened=declared is ALL)
        return tuple(dict.fromkeys((*columns, *key)))

    def default_order(self) -> tuple[str, ...]:
        """Primary-key columns, the order the route applies when the client names none."""
        if self.model is None or not self.takes_query_spec:
            return ()
        fields = ModelDeclaration(self.model).column_fields
        return tuple(name for name, info in fields.items() if info.field.primary_key)

    def _declaration(
        self, kind: str, on_route: DeclaredFields | None, on_interface: DeclaredFields | None
    ) -> DeclaredFields | None:
        """The effective declaration of *kind*: the route's, else the interface's.

        A declaration inherited by a route without a ``QuerySpec`` is ignored.

        Raises:
            InterfaceCompilationError: The route itself declares *kind* but
                takes no ``QuerySpec``.
        """
        if on_route is not None and not self.takes_query_spec:
            raise InterfaceCompilationError(
                f"{self.where} declares {kind} fields, but its use case takes no QuerySpec."
            )
        if not self.takes_query_spec:
            return None
        return on_route if on_route is not None else on_interface

    def _shown(
        self, kind: str, declared: DeclaredFields | None, *, inherited: bool
    ) -> dict[str, Any]:
        """Return ``{column: annotation}`` for *declared*, each a column the response shows.

        Raises:
            InterfaceCompilationError: The use case declares no model, an entry
                is not a scalar column of the route's model, or a column is
                not a field of the items the route answers with (or the result
                type does not say which fields those are), unless *declared*
                is :data:`ALL`.
        """
        if not declared:
            return {}
        if self.model is None:
            raise InterfaceCompilationError(
                f"{self.where} {'inherits' if inherited else 'declares'} {kind} fields, but "
                "its use case declares no model; declare it as UseCase[Model, ...]."
            )
        columns = ModelDeclaration(self.model).scalar_column_annotations()
        if declared is ALL:
            _logger.warning(RestEvent.COLUMNS_ALL_EXPOSED, extra={LogField.HTTP_ROUTE: self.path})
            return columns
        resolved: dict[str, Any] = {}
        for entry in declared:
            name = self._column_name(kind, entry)
            if name not in columns:
                raise InterfaceCompilationError(
                    f"{self.where}: {kind} field {name!r} is not a scalar column of "
                    f"{self.model.__name__}."
                )
            resolved[name] = columns[name]
        shown = self._response_fields()
        for name in resolved:
            if shown is None or name not in shown:
                raise InterfaceCompilationError(
                    f"{self.where}: {kind} field {name!r} is not a field of the items the "
                    f"route answers with, so {kind.removesuffix('able')}ing by it would "
                    f"reveal its values; show it in the response, or declare {kind}=ALL "
                    "to open every column on purpose."
                )
        return resolved

    def _require_cursor_key(self, key: tuple[str, ...], *, opened: bool) -> None:
        """Refuse a cursor-capable route whose tokens would carry a hidden or uncarriable key."""
        if self.model is None:
            return
        annotations = ModelDeclaration(self.model).scalar_column_annotations()
        shown = self._response_fields()
        for name in key:
            if not cursor_carries(annotations.get(name)):
                raise InterfaceCompilationError(
                    f"{self.where}: primary key {name!r} has a type, or a column type, a "
                    "cursor token cannot carry; serve offset pages only (pagination_mode "
                    "offset and allow_pagination_override=False)."
                )
            if not opened and (shown is None or name not in shown):
                raise InterfaceCompilationError(
                    f"{self.where}: the route can serve cursor pages, whose tokens carry the "
                    f"primary key {name!r}, but its response does not show it; show it, serve "
                    "offset pages only (pagination_mode offset and "
                    "allow_pagination_override=False), or declare sortable=ALL to open every "
                    "column on purpose."
                )

    def _column_name(self, kind: str, entry: FieldRef | str) -> str:
        if not isinstance(entry, FieldRef):
            return entry
        if entry.root is not self.model:
            raise InterfaceCompilationError(
                f"{self.where}: {kind} field {'.'.join(entry.path)!r} is rooted at "
                f"{entry.root!r}, not at the route's model."
            )
        return ".".join(entry.path)

    def _response_fields(self) -> frozenset[str] | None:
        """Fields every response item shows, or ``None`` when its type does not say.

        A ``PageResult[T]``, ``CursorResult[T]`` or ``list[T]`` shows the fields of
        ``T``: a msgspec struct's fields, or a pydantic model's fields not
        declared ``exclude=True``. A union shows those all its members share.
        """
        shown: frozenset[str] | None = None
        for member in Annotation(self.response).alternatives:
            if member is type(None):
                continue
            container = typing.get_origin(member)
            item = (
                typing.get_args(member)[0]
                if container in (PageResult, CursorResult, list)
                else member
            )
            if isinstance(item, type) and issubclass(item, msgspec.Struct):
                fields = frozenset(field.name for field in msgspec.structs.fields(item))
            elif is_pydantic_model(item):
                fields = frozenset(
                    name for name, info in item.model_fields.items() if info.exclude is not True
                )
            else:
                return None
            shown = fields if shown is None else shown & fields
        return shown


class RestInterfaceCompiler:
    """Compiles RestInterface declarations into CompiledRoute records.

    Validates structure, resolves policies, and caches the result.  Designed
    to run once at startup, driven by the configured runtime.

    Args:
        use_case_compiler: Compiler that holds the cached
            :class:`~loom.core.engine.plan.ExecutionPlan` registry.
        defaults: Global REST API defaults applied when interface/route
            level is unset.  Defaults to :class:`~loom.rest.model.RestApiDefaults`
            with offset pagination.
        execution_observer: Optional execution observer.  Reserved for future use
            (HTTP metrics are emitted at request time by the router runtime).

    Example::

        compiler = RestInterfaceCompiler(use_case_compiler)
        routes = compiler.compile(UserRestInterface)
    """

    def __init__(
        self,
        use_case_compiler: UseCaseCompiler,
        defaults: RestApiDefaults | None = None,
        execution_observer: ExecutionObserver | None = None,
    ) -> None:
        self._uc_compiler = use_case_compiler
        self._defaults = defaults or RestApiDefaults()
        self._execution_observer = execution_observer
        self._cache: dict[type[RestInterface[Any]], list[CompiledRoute]] = {}

    def compile(self, interface: type[RestInterface[Any]]) -> list[CompiledRoute]:
        """Compile ``interface`` and return the list of :class:`CompiledRoute`.

        Compilation is idempotent: repeated calls with the same class return
        the cached result.

        Args:
            interface: ``RestInterface`` subclass to compile.

        Returns:
            Ordered list of compiled routes ready for transport binding.

        Raises:
            InterfaceCompilationError: If the interface fails validation.
        """
        if interface in self._cache:
            return self._cache[interface]

        result = self._compile_fresh(interface)
        self._cache[interface] = result
        return result

    def compile_sources(self, sources: RouteSources) -> list[CompiledRoute]:
        """Compile interfaces from both origins into one deterministic route set.

        Served Python interfaces compile first. Disablement is validated against
        all Python declarations and applied before collision checks. Config
        interfaces compile next and can redeclare a disabled Python route.

        Args:
            sources: Interfaces to compile, grouped by origin, plus the
                Python routes to drop before the merge.

        Returns:
            Compiled routes, Python-declared ones first (minus any disabled),
            followed by the config-declared ones.

        Raises:
            InterfaceCompilationError: On a same- or cross-origin collision,
                or a ``disabled`` entry matching no Python-declared route.
        """
        seen: dict[RouteKey, _SeenRoute] = {}

        targets = sources.disable_targets
        compiled = self._compile_many(sources.python, targets)
        sources.disabled_keys()
        python_routes = [route for route in compiled if route.key not in targets]
        self._track_routes(python_routes, _RouteOrigin.PYTHON, seen)

        config_routes = self._compile_many(sources.config)
        self._track_routes(config_routes, _RouteOrigin.CONFIG, seen)

        return [*python_routes, *config_routes]

    def _compile_many(
        self,
        interfaces: Sequence[type[RestInterface[Any]]],
        disabled: frozenset[RouteKey] = frozenset(),
    ) -> list[CompiledRoute]:
        """Compile served routes in declaration order, without collision tracking."""
        compiled: list[CompiledRoute] = []
        for interface in interfaces:
            routes = (
                self._compile_fresh(interface, disabled) if disabled else self.compile(interface)
            )
            compiled.extend(routes)
        return compiled

    def _track_routes(
        self,
        routes: Sequence[CompiledRoute],
        origin: _RouteOrigin,
        seen: dict[RouteKey, _SeenRoute],
    ) -> None:
        """Record each route's key against *seen*, raising on a collision.

        *seen* is mutated in place. Runs against the routes that actually
        survive to the merged result, so a disabled-then-dropped Python route
        is never registered — a later config redeclaration of the same key
        finds nothing occupying it.
        """
        for route in routes:
            key = route.key
            incoming = _SeenRoute(origin, f"{origin.value} ({route.interface_name})")
            if key in seen:
                raise InterfaceCompilationError(seen[key].collision_message(key, incoming))
            seen[key] = incoming

    def _compile_fresh(
        self, interface: type[RestInterface[Any]], disabled: frozenset[RouteKey] = frozenset()
    ) -> list[CompiledRoute]:
        iface_name = interface.__qualname__

        self._validate_interface(interface)

        seen: dict[tuple[str, str], RestRoute] = {}
        compiled: list[CompiledRoute] = []

        for route in interface.routes:
            mounted = RouteKey.from_route(interface, route)
            lacks_disabled_plan = (
                mounted in disabled and self._uc_compiler.get_plan(route.use_case) is None
            )
            validated = None if lacks_disabled_plan else self._validate_route(iface_name, route)
            key = (mounted.method, route.path)
            if key in seen:
                raise InterfaceCompilationError(
                    f"{iface_name}: duplicate route "
                    f"({mounted.method}, {route.path!r}).  "
                    "Each (method, path) pair must be unique within a RestInterface."
                )
            seen[key] = route

            if validated is None:
                continue
            plan, result_type, created_type = validated
            where = f"{iface_name}: route ({mounted.method}, {route.path!r})"
            takes_query_spec = any(
                Annotation(pb.annotation).admits(QuerySpec) for pb in plan.param_bindings
            )
            pagination = self._resolve_pagination(route, interface)
            pagination_override = self._resolve_allow_pagination_override(route, interface)
            columns = _ColumnPolicy(
                where=where,
                path=mounted.full_path,
                model=route.use_case.main_repo_model(),
                takes_query_spec=takes_query_spec,
                response=result_type,
                cursor_pages=pagination is PaginationMode.CURSOR or pagination_override,
            )

            compiled.append(
                CompiledRoute(
                    interface_name=iface_name,
                    route=route,
                    full_path=mounted.full_path,
                    effective_pagination_mode=pagination,
                    effective_profile_default=self._resolve_profile_default(route, interface),
                    effective_allowed_profiles=self._resolve_allowed_profiles(route, interface),
                    effective_expose_profile=self._resolve_expose_profile(route, interface),
                    effective_allow_pagination_override=pagination_override,
                    read_only=mounted.method == "GET",
                    interface_tags=interface.tags,
                    execute_param_types=_ExecuteSignature(route.use_case).param_types(),
                    effective_requires_roles=self._resolve_requires_roles(route, interface),
                    effective_max_limit=self._defaults.max_limit,
                    query_fields=self._resolve_query_fields(where, takes_query_spec, route, plan),
                    filter_fields=columns.filter_fields(route.filterable, interface.filterable),
                    sort_fields=columns.sort_fields(route.sortable, interface.sortable),
                    result_type=result_type,
                    created_type=created_type,
                )
            )

            effective = compiled[-1]
            if effective.effective_expose_profile and not effective.effective_allowed_profiles:
                raise InterfaceCompilationError(
                    f"{iface_name}: route ({route.method.upper()}, {route.path!r}) "
                    "has profile exposure enabled but no allowed profiles. "
                    "Declare at least one allowed profile."
                )

        return compiled

    def _validate_interface(self, interface: type[RestInterface[Any]]) -> None:
        iface_name = interface.__qualname__
        if not interface.prefix:
            raise InterfaceCompilationError(
                f"{iface_name}: 'prefix' must be a non-empty string (e.g. '/users')."
            )
        if "{" in interface.prefix:
            raise InterfaceCompilationError(
                f"{iface_name}: 'prefix' {interface.prefix!r} contains a path "
                "placeholder.  Placeholders in 'prefix' are not bound to the use case; "
                "put the placeholder in the route 'path' instead."
            )
        if not interface.routes:
            raise InterfaceCompilationError(
                f"{iface_name}: 'routes' is empty.  Declare at least one RestRoute to expose."
            )

    def _validate_route(self, iface_name: str, route: RestRoute) -> tuple[ExecutionPlan, Any, Any]:
        if not route.method:
            raise InterfaceCompilationError(
                f"{iface_name}: RestRoute for {route.use_case.__qualname__!r} is missing 'method'."
            )
        plan = self._uc_compiler.get_plan(route.use_case)
        if plan is None:
            raise InterfaceCompilationError(
                f"{iface_name}: route ({route.method.upper()}, {route.path!r}) "
                f"references {route.use_case.__qualname__!r} which has not been "
                "compiled.  Pass it to create_kernel(use_cases=[...]) first."
            )
        result_type, created_type = _ExecuteSignature(route.use_case).result_types()
        if created_type is not None and route.status_code == HTTPStatus.CREATED:
            raise InterfaceCompilationError(
                f"{iface_name}: route ({route.method.upper()}, {route.path!r}) has "
                "status_code 201 and its use case returns Created, which answers 201 "
                "itself; declare the status of the other result instead."
            )
        return plan, result_type, created_type

    @staticmethod
    def _resolve_query_fields(
        where: str, takes_query_spec: bool, route: RestRoute, plan: ExecutionPlan
    ) -> tuple[QueryField, ...]:
        binding = plan.query_binding
        if binding is None:
            return ()
        if takes_query_spec:
            raise InterfaceCompilationError(
                f"{where}: Query() cannot be combined with a QuerySpec parameter."
            )
        try:
            fields = QueryField.declared_by(binding.query_type)
        except ValueError as exc:
            raise InterfaceCompilationError(f"{where}: {exc}") from exc
        clashes = [
            f.name for f in fields if f.name == QueryParam.PROFILE or f"{{{f.name}}}" in route.path
        ]
        if clashes:
            raise InterfaceCompilationError(
                f"{where}: query field {clashes[0]!r} has the name of a path parameter "
                "or of 'profile'."
            )
        return fields

    def _resolve_pagination(
        self, route: RestRoute, interface: type[RestInterface[Any]]
    ) -> PaginationMode:
        return route.pagination_mode or interface.pagination_mode or self._defaults.pagination_mode

    def _resolve_profile_default(
        self, route: RestRoute, interface: type[RestInterface[Any]]
    ) -> str:
        return route.profile_default or interface.profile_default or self._defaults.profile_default

    def _resolve_allowed_profiles(
        self, route: RestRoute, interface: type[RestInterface[Any]]
    ) -> tuple[str, ...]:
        if route.allowed_profiles:
            return route.allowed_profiles
        if interface.allowed_profiles:
            return interface.allowed_profiles
        return self._defaults.allowed_profiles

    def _resolve_requires_roles(
        self, route: RestRoute, interface: type[RestInterface[Any]]
    ) -> tuple[str, ...]:
        if route.requires_roles:
            return route.requires_roles
        return interface.requires_roles

    def _resolve_expose_profile(
        self, route: RestRoute, interface: type[RestInterface[Any]]
    ) -> bool:
        if route.expose_profile:
            return True
        return interface.expose_profile

    def _resolve_allow_pagination_override(
        self, route: RestRoute, interface: type[RestInterface[Any]]
    ) -> bool:
        if route.allow_pagination_override is not None:
            return route.allow_pagination_override
        if interface.allow_pagination_override is not None:
            return interface.allow_pagination_override
        return self._defaults.allow_pagination_override
