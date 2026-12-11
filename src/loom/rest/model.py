"""Declarative REST interface model.

Defines the data structures that describe how UseCases are exposed over HTTP.
No FastAPI or transport-specific code lives here — this module is the
declaration layer; :mod:`loom.rest.compiler` validates and compiles it at
startup and :mod:`loom.http.fastapi.rest.router` binds it to FastAPI.

Usage::

    class UserRestInterface(RestInterface[User]):
        prefix = "/users"
        tags = ("Users",)
        auto = True
        include = ("create", "get", "list", "update")
        routes = (
            RestRoute(use_case=CreateUserUseCase, method="POST", path="/"),
            RestRoute(use_case=GetUserUseCase, method="GET", path="/{user_id}"),
            RestRoute(use_case=ListUsersUseCase, method="GET", path="/"),
            RestRoute(
                use_case=UpdateUserUseCase,
                method="PATCH",
                path="/{user_id}",
                summary="Partial update user",
            ),
        )
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any, ClassVar, Generic, Literal, TypeAlias, TypeVar, get_args, get_origin

from loom.core.errors import InvalidUse, InvalidValue
from loom.core.model.struct import StrictStruct
from loom.core.model.types import PositiveInt
from loom.core.stores.repository.query import PaginationMode
from loom.core.use_case.field_ref import FieldRef
from loom.core.use_case.use_case import UseCase

T = TypeVar("T")

__all__ = [
    "ALL",
    "DeclaredFields",
    "PaginationMode",
    "RestApiDefaults",
    "RestInterface",
    "RestRoute",
]


class _AllFields(Enum):
    ALL = "all"


ALL = _AllFields.ALL
"""Escape hatch for ``filterable`` and ``sortable``: every scalar column of the route's model.

Compiling a route that uses it logs a warning naming the route: a client may
then filter or sort on any column, one added later included.
"""

DeclaredFields: TypeAlias = tuple[FieldRef | str, ...] | Literal[_AllFields.ALL]
"""Columns a ``QuerySpec`` route lets a client filter or sort on.

Each entry is a field reference rooted at the route's model
(``F(Order).status``) or the column name as a string (``"status"``), or
:data:`ALL`. Only scalar columns of the route's own model qualify.
"""


@dataclass(frozen=True)
class RestRoute:
    """Declaration of a single HTTP endpoint bound to a UseCase.

    All fields except ``use_case``, ``method``, and ``path`` are optional and
    override interface-level or global defaults when set.

    Args:
        use_case: Concrete UseCase class that handles this endpoint.
        method: HTTP method in uppercase (``"GET"``, ``"POST"``, etc.).
        path: Path relative to the interface prefix.  May include path
            parameters (e.g. ``"/{user_id}"``).
        summary: Short OpenAPI summary for the endpoint.
        description: Longer OpenAPI description.
        status_code: Default HTTP success status code.  Defaults to ``200``.
        pagination_mode: Override pagination strategy for this route.
            When ``None``, inherits from the interface or global default.
        profile_default: Default query profile for this route.
            When empty, inherits from the interface or global default.
        allowed_profiles: Profiles that callers may request.  When empty,
            inherits from the interface or global default.
        expose_profile: Whether to expose ``?profile=`` as a public query
            parameter for this route.  Defaults to ``False``.
        allow_pagination_override: Whether callers may override the resolved
            pagination mode using query parameters.  When ``None``, inherits
            from the interface or global default.
        requires_roles: Roles that grant access to this route.  A caller
            holding **any** of them is served; anyone else is refused before
            the use case is constructed.  Empty inherits the interface
            declaration, and an empty interface declaration leaves the route
            open.
        filterable: Columns a client may filter this route's ``QuerySpec``
            on (see :data:`DeclaredFields`).  ``None`` inherits the interface
            declaration; a route that declares none, here or on its
            interface, answers ``400 unsupported_query`` to any filter.
        sortable: Columns a client may sort this route's ``QuerySpec`` by,
            declared and inherited like ``filterable``; each must be a field
            the response shows, or compilation fails (:data:`ALL` opens every
            column, with a warning).  The primary key, the route's default
            order, needs no declaration; a route that can serve cursor pages,
            whose tokens carry it, must show it too, and it must be a scalar
            column of a type a token can carry, or the route serves offset
            pages only (``pagination_mode`` offset and
            ``allow_pagination_override=False``).
        public: Whether the route is served without credentials, for its own
            method only, its use case running as the anonymous caller even
            when the request carries a token, which is never verified.  A
            public route declares no ``requires_roles``, here or on its
            interface, and its use case no ``Caller()``; start-up refuses
            either.  In an application that authenticates, a route not
            declared public refuses an anonymous caller with ``401``.

    Example::

        RestRoute(
            use_case=UpdateUserUseCase,
            method="PATCH",
            path="/{user_id}",
            summary="Partial update user",
            status_code=200,
            requires_roles=("user_admin",),
        )
    """

    use_case: type[UseCase[Any, Any, Any]]
    method: str
    path: str
    summary: str = ""
    description: str = ""
    status_code: int = 200
    pagination_mode: PaginationMode | None = None
    allow_pagination_override: bool | None = None
    profile_default: str = ""
    allowed_profiles: tuple[str, ...] = ()
    expose_profile: bool = False
    requires_roles: tuple[str, ...] = ()
    filterable: DeclaredFields | None = None
    sortable: DeclaredFields | None = None
    public: bool = False


class RestInterface(Generic[T]):
    """Base class for declarative REST interface definitions.

    Subclass to expose one or more UseCases under a common HTTP prefix.
    All class attributes have sensible defaults; override only what differs.

    Attributes:
        prefix: URL prefix for all routes in this interface (e.g. ``"/users"``).
            Must not contain a path placeholder; declare it in the route
            ``path``.
        tags: OpenAPI tags applied to every route.
        auto: When ``True``, signals intent to use standard CRUD URL conventions.
        include: Whitelist of CRUD operation names to expose when ``auto=True``.
            Accepted values: ``"create"``, ``"get"``, ``"list"``, ``"update"``,
            ``"delete"``.  Empty tuple means all operations are allowed.
        routes: The routes the author wrote; loom never assigns it.  When
            set, no CRUD route is generated (see :meth:`declared_routes`).
        pagination_mode: Default pagination strategy for list endpoints in this
            interface.  Overridden per-route by :attr:`RestRoute.pagination_mode`.
        profile_default: Default query profile for routes in this interface.
        allowed_profiles: Profiles available to callers of routes in this
            interface.
        expose_profile: Whether this interface publicly accepts
            ``?profile=...`` by default. Can be overridden per-route.
        allow_pagination_override: Whether list endpoints may switch
            pagination mode from query parameters by default.
        requires_roles: Roles granting access to every route of this
            interface.  Overridden per-route by
            :attr:`RestRoute.requires_roles`.
        filterable: Columns a client may filter the ``QuerySpec`` routes of
            this interface on, auto-CRUD ``list`` included.  Overridden
            per-route by :attr:`RestRoute.filterable`.
        sortable: Columns a client may sort the ``QuerySpec`` routes of this
            interface by.  Overridden per-route by :attr:`RestRoute.sortable`.
        public: The auto-CRUD operations served without credentials, e.g.
            ``("list", "get")``; each must be one ``include`` generates, or
            :meth:`declared_routes` refuses it.  Each
            generated route carries it as :attr:`RestRoute.public`.  There is
            no interface-wide switch: a written route declares its own.

    Example::

        class OrderRestInterface(RestInterface[Order]):
            prefix = "/orders"
            tags = ("Orders",)
            auto = True
            include = ("create", "get", "list")
            routes = (
                RestRoute(use_case=CreateOrderUseCase, method="POST", path="/"),
                RestRoute(use_case=GetOrderUseCase, method="GET", path="/{order_id}"),
                RestRoute(use_case=ListOrdersUseCase, method="GET", path="/"),
            )
    """

    prefix: str = ""
    tags: tuple[str, ...] = ()
    auto: bool = False
    include: tuple[str, ...] = ()
    routes: tuple[RestRoute, ...] = ()
    pagination_mode: PaginationMode | None = None
    allow_pagination_override: bool | None = None
    profile_default: str = ""
    allowed_profiles: tuple[str, ...] = ()
    expose_profile: bool = False
    requires_roles: tuple[str, ...] = ()
    filterable: DeclaredFields | None = None
    sortable: DeclaredFields | None = None
    public: tuple[str, ...] = ()

    __parameters__: ClassVar[tuple[TypeVar, ...]]
    """The free type variables, as ``Generic`` sets them on every subclass."""
    model: ClassVar[type[Any] | None] = None
    """The concrete model this interface is declared over, read once when the class is defined.

    The class given as ``RestInterface[Model]``, directly or through a
    specialised template (``Template[Model]``, a subclass of it); ``None`` when
    the interface names no model or its model is still a type variable. Among
    several bases, the first that names a model wins, also over a base that
    leaves it as a type variable.
    """

    is_template: ClassVar[bool] = True
    """Whether the model is still a type variable, read once when the class is defined.

    A template (``class CrudTemplate(RestInterface[T])``, or a second level
    ``class Narrow(CrudTemplate[U])``) holds what its specialisations share;
    discovery never serves it. An interface with no type parameter
    (``class Health(RestInterface)``) is not a template.
    """

    __definition_read: ClassVar[bool] = True
    """Written on every class :meth:`__init_subclass__` ran for."""

    def __init_subclass__(cls, **kwargs: Any) -> None:
        """Read :attr:`model` and :attr:`is_template` of the new class from its bases."""
        super().__init_subclass__(**kwargs)
        argument = cls._model_argument()
        cls.model = argument if isinstance(argument, type) else None
        cls.is_template = isinstance(argument, TypeVar)
        cls.__definition_read = True

    @classmethod
    def _written_bases(cls) -> tuple[Any, ...]:
        """The bases as the class statement wrote them, each with its subscript if it has one."""
        written: tuple[Any, ...] = cls.__dict__.get("__orig_bases__", cls.__bases__)
        return written

    @classmethod
    def _model_argument(cls) -> Any:
        """What this class gives ``RestInterface`` as its model, read through its templates.

        Returns:
            The model of the first base that names one; when none does, the
            type variable the first template base leaves free; else ``None``.
        """
        free_variable = None
        for base in cls._written_bases():
            origin = get_origin(base) or base
            if not (isinstance(origin, type) and issubclass(origin, RestInterface)):
                continue
            if origin is RestInterface:
                argument = next(iter(get_args(base)), None)
            else:
                argument = origin._model_argument()
            if isinstance(argument, TypeVar):
                specialised = dict(zip(origin.__parameters__, get_args(base), strict=False))
                argument = specialised.get(argument, argument)
            if isinstance(argument, type):
                return argument
            if free_variable is None and isinstance(argument, TypeVar):
                free_variable = argument
        return free_variable

    @classmethod
    def refuse_faulty_definition(cls) -> None:
        """Refuse a class definition that would answer with a model it does not declare.

        Raises:
            InvalidUse: A base overrides ``__init_subclass__`` without calling
                ``super().__init_subclass__(**kwargs)``, so the class would
                answer :attr:`model` and :attr:`is_template` with its parent's
                values; or the class inherits from a template without
                subscripting it, so its model is still a type variable.
        """
        if "_RestInterface__definition_read" not in vars(cls):
            raise InvalidUse(
                f"{cls.__qualname__} was defined without RestInterface.__init_subclass__ running: "
                "one of its bases overrides __init_subclass__ without calling "
                "super().__init_subclass__(**kwargs)"
            )
        if not cls.is_template:
            return
        for base in cls._written_bases():
            if not isinstance(base, type) or base is RestInterface:
                continue
            if issubclass(base, RestInterface) and base.is_template:
                raise InvalidUse(
                    f"{cls.__qualname__} inherits from the template {base.__qualname__} "
                    f"without naming its model: write {base.__qualname__}[Model]"
                )

    @classmethod
    def auto_crud_model(cls) -> type[Any] | None:
        """The model whose CRUD routes this declaration generates.

        Returns:
            :attr:`model` when ``auto`` is set and the class writes no route;
            ``None`` otherwise.
        """
        if not cls.auto or cls.routes:
            return None
        return cls.model

    @classmethod
    def declared_routes(cls) -> tuple[RestRoute, ...]:
        """The routes this interface declares: the written ones, else its generated CRUD.

        Reads the class and stores nothing on it. The generated use-case
        classes are the same objects on every call.

        Raises:
            InvalidValue: ``include`` names a ``/{id}`` operation over a
                composite primary key, ``public`` names an operation that is
                not generated, or ``public`` is set while no CRUD route is
                generated.
        """
        model = cls.auto_crud_model()
        if model is None:
            if cls.public:
                raise InvalidValue(
                    f"{cls.__qualname__}: public {cls.public!r} names auto-CRUD operations, "
                    f"but no CRUD route is generated: {cls._no_crud_reason()}; "
                    "set `public` on each written route instead"
                )
            return cls.routes
        from loom.rest.autocrud import GeneratedCrud

        crud = GeneratedCrud(model)
        generated = crud.operations(cls.include)
        stray = [str(op) for op in cls.public if op not in generated]
        if stray:
            raise InvalidValue(
                f"{cls.__qualname__}: public names {stray!r}, which include does not "
                f"generate; the generated operations are {', '.join(generated)}"
            )
        return crud.routes(cls.include, cls.public)

    @classmethod
    def _no_crud_reason(cls) -> str:
        """Why :meth:`auto_crud_model` finds no model to generate CRUD routes for."""
        if not cls.auto:
            return "'auto' is off"
        if cls.routes:
            return "'routes' are written"
        if cls.is_template:
            return (
                "the model is still a type variable; name it when subclassing the "
                "template (Template[Model])"
            )
        return "the interface names no model (RestInterface[Model])"


class RestApiDefaults(StrictStruct):
    """Global REST API defaults applied when interface or route level is unset.

    Configuration decoding validates the fields and requires a positive
    ``max_limit``. Direct construction requires keywords and does not
    validate field values.

    Args:
        pagination_mode: Default pagination strategy.  Defaults to
            :attr:`PaginationMode.OFFSET`.
        profile_default: Default query profile name.  Defaults to
            ``"default"``.
        allowed_profiles: Globally allowed profiles.  Defaults to empty
            (no restriction imposed at global level).
        allow_pagination_override: Whether query parameters may override the
            configured pagination mode.  Defaults to ``True``.
        max_limit: Ceiling applied to ``?limit=``.  A larger request is clamped
            to this value, so no single call can turn into a full scan.

    Example::

        defaults = RestApiDefaults(
            pagination_mode=PaginationMode.CURSOR,
            profile_default="summary",
            max_limit=200,
        )
    """

    pagination_mode: PaginationMode = PaginationMode.OFFSET
    allow_pagination_override: bool = True
    profile_default: str = "default"
    allowed_profiles: tuple[str, ...] = ()
    max_limit: PositiveInt = 1000
