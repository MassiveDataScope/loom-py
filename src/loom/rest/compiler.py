"""RestInterface compiler.

Compiles the routes a :class:`~loom.rest.selection.RouteSelection` serves into
:class:`CompiledRoute` records at startup.  The selection already refused what
needs no plan (prefix, empty or duplicate declarations, collisions, disable
targets).  No reflection or validation occurs after compilation.

For each served :class:`~loom.rest.model.RestRoute`:

   - Verify a compiled :class:`~loom.core.engine.plan.ExecutionPlan`.
   - Resolve the result type and the type a ``Created`` result wraps,
     refusing a ``Created`` that does not wrap another member of the result
     or sits on a route whose ``status_code`` is ``201``.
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
from collections.abc import Mapping
from dataclasses import dataclass
from http import HTTPStatus
from typing import Any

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
from loom.rest.selection import (
    InterfaceCompilationError,
    KeyedRoute,
    RouteKey,
    RouteSelection,
    ServedInterface,
)

_logger = logging.getLogger(__name__)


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


class _RouteSettings:
    """Resolve the settings of one route from its declaration, interface and API defaults.

    Empty profile names and collections inherit, as does disabled profile
    exposure. Pagination override inherits only when it is unset.
    """

    def __init__(
        self,
        route: RestRoute,
        interface: type[RestInterface[Any]],
        defaults: RestApiDefaults,
        plan: ExecutionPlan,
        where: str,
    ) -> None:
        self._route = route
        self._plan = plan
        self._where = where
        self.takes_query_spec = any(
            Annotation(pb.annotation).admits(QuerySpec) for pb in plan.param_bindings
        )
        self.pagination_mode = (
            route.pagination_mode or interface.pagination_mode or defaults.pagination_mode
        )
        override = route.allow_pagination_override
        if override is None:
            override = interface.allow_pagination_override
        self.allow_pagination_override = (
            defaults.allow_pagination_override if override is None else override
        )
        self.profile_default = (
            route.profile_default or interface.profile_default or defaults.profile_default
        )
        self.allowed_profiles = (
            route.allowed_profiles or interface.allowed_profiles or defaults.allowed_profiles
        )
        self.expose_profile = True if route.expose_profile else interface.expose_profile
        self.requires_roles = route.requires_roles or interface.requires_roles
        self.max_limit = defaults.max_limit

    def query_fields(self) -> tuple[QueryField, ...]:
        """Resolve the declared query fields, or return an empty tuple without a binding.

        Raises:
            InterfaceCompilationError: A field cannot be carried by a query
                parameter, conflicts with another parameter, or accompanies QuerySpec.
        """
        binding = self._plan.query_binding
        if binding is None:
            return ()
        if self.takes_query_spec:
            raise InterfaceCompilationError(
                f"{self._where}: Query() cannot be combined with a QuerySpec parameter."
            )
        try:
            fields = QueryField.declared_by(binding.query_type)
        except ValueError as exc:
            raise InterfaceCompilationError(f"{self._where}: {exc}") from exc
        clashes = [
            f.name
            for f in fields
            if f.name == QueryParam.PROFILE or f"{{{f.name}}}" in self._route.path
        ]
        if clashes:
            raise InterfaceCompilationError(
                f"{self._where}: query field {clashes[0]!r} has the name of a path parameter "
                "or of 'profile'."
            )
        return fields

    def validate_profile_exposure(self) -> None:
        """Require at least one allowed profile whenever profile exposure is enabled."""
        if self.expose_profile and not self.allowed_profiles:
            raise InterfaceCompilationError(
                f"{self._where} has profile exposure enabled but no allowed profiles. "
                "Declare at least one allowed profile."
            )


class RestInterfaceCompiler:
    """Compiles RestInterface declarations into CompiledRoute records.

    Resolves policies against the compiled plans and holds no state between
    calls.  Designed to run once per composition, driven by the configured runtime.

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
        routes = compiler.compile_selection(
            RouteSources.from_interfaces(python=[UserRestInterface]).select_routes()
        )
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

    def compile_selection(self, selection: RouteSelection) -> list[CompiledRoute]:
        """Compile the served routes of *selection*, Python first, then YAML.

        The selection already refused what needs no plan. This adds the
        checks that need one: a compiled plan per use case, query fields,
        filter and sort columns, profiles. The result and ``Created`` types
        are checked on the disabled routes of a served interface too.

        Raises:
            InterfaceCompilationError: A route fails one of those checks.
        """
        return [
            compiled
            for served in selection.interfaces
            for keyed in served.declared.routes
            if (compiled := self._compile_route(served, keyed)) is not None
        ]

    def _compile_route(self, served: ServedInterface, keyed: KeyedRoute) -> CompiledRoute | None:
        """Compile *keyed* when it is served; check only its result shape when it is disabled."""
        interface, route, mounted = served.interface, keyed.route, keyed.key
        where = f"{interface.__qualname__}: route {RouteKey(mounted.method, route.path).label}"
        is_served = mounted not in served.disabled
        plan = self._uc_compiler.get_plan(route.use_case) if is_served else None
        if is_served and plan is None:
            raise InterfaceCompilationError(
                f"{where} references {route.use_case.__qualname__!r} which has not been "
                "compiled.  Pass it to create_kernel(use_cases=[...]) first."
            )
        signature = _ExecuteSignature(route.use_case)
        result_type, created_type = signature.result_types()
        if created_type is not None and route.status_code == HTTPStatus.CREATED:
            raise InterfaceCompilationError(
                f"{where} has status_code 201 and its use case returns Created, which "
                "answers 201 itself; declare the status of the other result instead."
            )
        if plan is None:
            return None
        settings = _RouteSettings(route, interface, self._defaults, plan, where)
        columns = _ColumnPolicy(
            where=where,
            path=mounted.full_path,
            model=route.use_case.main_repo_model(),
            takes_query_spec=settings.takes_query_spec,
            response=result_type,
            cursor_pages=(
                settings.pagination_mode is PaginationMode.CURSOR
                or settings.allow_pagination_override
            ),
        )
        compiled = CompiledRoute(
            interface_name=interface.__qualname__,
            route=route,
            full_path=mounted.full_path,
            effective_pagination_mode=settings.pagination_mode,
            effective_profile_default=settings.profile_default,
            effective_allowed_profiles=settings.allowed_profiles,
            effective_expose_profile=settings.expose_profile,
            effective_allow_pagination_override=settings.allow_pagination_override,
            read_only=mounted.method == "GET",
            interface_tags=interface.tags,
            execute_param_types=signature.param_types(),
            effective_requires_roles=settings.requires_roles,
            effective_max_limit=settings.max_limit,
            query_fields=settings.query_fields(),
            filter_fields=columns.filter_fields(route.filterable, interface.filterable),
            sort_fields=columns.sort_fields(route.sortable, interface.sortable),
            result_type=result_type,
            created_type=created_type,
        )
        settings.validate_profile_exposure()
        return compiled
