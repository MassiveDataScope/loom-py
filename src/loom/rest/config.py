"""Declare REST interfaces from configuration instead of a Python class.

``app.rest.interfaces`` mirrors :class:`~loom.rest.model.RestInterface` and
:class:`~loom.rest.model.RestRoute` field for field: the same key means the
same thing, with the same default, so the existing Python documentation
keeps teaching the YAML form too.

The one key with no Python equivalent is ``model`` — a ``module:Symbol``
reference to the entity auto-CRUD needs, since YAML cannot spell the generic
parameter ``RestInterface[Model]`` carries in Python. It is required only
when an interface asks for auto-CRUD (``auto: true``) and declares no
explicit routes.

Every reference (``use_case`` and ``model``) is resolved through the same
offline ``module:symbol`` reader the AI artifact format already uses
(:func:`loom.core.symbols.import_symbol`), so a bad reference fails
the same way at startup, whichever pillar wrote it.

Conversion produces the exact same :class:`~loom.rest.model.RestRoute` and
:class:`~loom.rest.model.RestInterface` objects a Python subclass would —
there is no second compiler: the dynamic class declares its routes through
:meth:`~loom.rest.model.RestInterface.declared_routes` like any other
subclass, so ``auto`` CRUD generation runs unchanged, and the routes are
selected and compiled exactly as those of Python interfaces.
"""

from __future__ import annotations

import types
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

import msgspec

from loom.core.config.errors import ConfigError
from loom.core.stores.repository.query import PaginationMode
from loom.core.symbols import import_symbol
from loom.core.use_case.constants import CrudOp
from loom.core.use_case.use_case import UseCase
from loom.rest.model import ALL, DeclaredFields, RestInterface, RestRoute

__all__ = [
    "DisableRouteConfig",
    "RestInterfaceConfig",
    "RestInterfaceConfigError",
    "RestRouteConfig",
    "validate_disable_routes_config",
    "validate_interfaces_config",
]

_VALID_CRUD_OPS = frozenset(CrudOp)


class RestInterfaceConfigError(ConfigError):
    """Raised when an ``app.rest.interfaces`` entry cannot be built.

    Covers an unresolved ``module:Symbol`` reference (``use_case`` or
    ``model``), an ``auto`` interface with no ``model`` to derive its CRUD
    routes from, a ``model`` given without ``auto``, an ``include``
    entry that names no known CRUD operation, and a ``public`` entry that
    names an operation the interface does not generate.

    Args:
        message: Human-readable description naming the interface at fault.
    """


@dataclass(frozen=True, slots=True)
class _InterfaceReferences:
    """Resolve symbols named by one configuration entry."""

    interface_name: str

    def use_case(self, reference: str) -> type[UseCase[Any, Any, Any]]:
        """Resolve the route's use case, requiring a UseCase subclass."""
        symbol = self._resolve("use_case", reference)
        if not (isinstance(symbol, type) and issubclass(symbol, UseCase)):
            raise RestInterfaceConfigError(
                f"app.rest.interfaces.{self.interface_name}: use_case {reference!r} does not "
                "resolve to a UseCase subclass."
            )
        return symbol

    def model(self, reference: str) -> type[Any]:
        """Resolve the interface model, requiring a class."""
        symbol = self._resolve("model", reference)
        if not isinstance(symbol, type):
            raise RestInterfaceConfigError(
                f"app.rest.interfaces.{self.interface_name}: model {reference!r} does not "
                "resolve to a class."
            )
        return symbol

    def _resolve(self, field: str, reference: str) -> object:
        """Resolve a ``module:Symbol`` reference, naming interface and field on failure."""

        try:
            return import_symbol(reference)
        except (ImportError, AttributeError, ValueError) as exc:
            raise RestInterfaceConfigError(
                f"app.rest.interfaces.{self.interface_name}: {field} {reference!r} does not "
                f"resolve ({exc}). Use the 'module:Symbol' form of an importable name."
            ) from exc


class RestRouteConfig(msgspec.Struct, kw_only=True, forbid_unknown_fields=True):
    """One route of an ``app.rest.interfaces.<name>.routes`` entry.

    Field names and defaults mirror :class:`~loom.rest.model.RestRoute`
    exactly. ``use_case``, ``method`` and ``path`` are the only required
    keys; everything else inherits the same default the Python route does.

    Unknown keys abort startup rather than being silently dropped — see
    :func:`validate_interfaces_config` for the diagnostic this produces.

    Args:
        use_case: ``module:Symbol`` reference to the ``UseCase`` subclass.
        method: HTTP method in uppercase.
        path: Path relative to the interface prefix.
        summary: Short OpenAPI summary.
        description: Longer OpenAPI description.
        status_code: Default HTTP success status code.
        pagination_mode: Override pagination strategy for this route.
        allow_pagination_override: Whether callers may override pagination.
        profile_default: Default query profile for this route.
        allowed_profiles: Profiles callers may request.
        expose_profile: Whether ``?profile=`` is publicly accepted.
        requires_roles: Roles that grant access to this route.
        filterable: Columns callers may filter on, or ``all`` for
            :data:`~loom.rest.model.ALL`.
        sortable: Columns callers may sort by, or ``all``.
        public: Whether the route is served without credentials.
    """

    use_case: str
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
    filterable: tuple[str, ...] | Literal["all"] | None = None
    sortable: tuple[str, ...] | Literal["all"] | None = None
    public: bool = False

    def _build_route(self, references: _InterfaceReferences) -> RestRoute:
        """Build the route and resolve its use case within this interface."""
        return RestRoute(
            use_case=references.use_case(self.use_case),
            method=self.method,
            path=self.path,
            summary=self.summary,
            description=self.description,
            status_code=self.status_code,
            pagination_mode=self.pagination_mode,
            allow_pagination_override=self.allow_pagination_override,
            profile_default=self.profile_default,
            allowed_profiles=self.allowed_profiles,
            expose_profile=self.expose_profile,
            requires_roles=self.requires_roles,
            filterable=_declared_fields(self.filterable),
            sortable=_declared_fields(self.sortable),
            public=self.public,
        )


class RestInterfaceConfig(msgspec.Struct, kw_only=True, forbid_unknown_fields=True):
    """One ``app.rest.interfaces.<name>`` entry.

    Field names and defaults mirror :class:`~loom.rest.model.RestInterface`
    exactly, except ``model``, which has no Python equivalent (see module
    docstring).

    Unknown keys abort startup rather than being silently dropped — see
    :func:`validate_interfaces_config` for the diagnostic this produces.

    Args:
        prefix: URL prefix for every route in this interface.
        tags: OpenAPI tags applied to every route.
        auto: Whether to generate standard CRUD routes.
        include: Whitelist of CRUD operation names, when ``auto`` is set. Each
            entry must be one of ``create``, ``get``, ``list``, ``update``,
            ``delete`` — an unrecognised entry aborts startup rather than
            being silently dropped.
        routes: Explicit route declarations.
        model: ``module:Symbol`` reference to the entity auto-CRUD serves.
            Required only when ``auto`` is set and ``routes`` is empty;
            rejected when ``auto`` is not set, since it would otherwise
            resolve and then be silently ignored.
        pagination_mode: Default pagination strategy for this interface.
        allow_pagination_override: Whether pagination may be overridden.
        profile_default: Default query profile for this interface.
        allowed_profiles: Profiles available to callers of this interface.
        expose_profile: Whether ``?profile=`` is publicly accepted by default.
        requires_roles: Roles granting access to every route of this interface.
        filterable: Columns callers may filter the interface's routes on, or
            ``all`` for :data:`~loom.rest.model.ALL`.
        sortable: Columns callers may sort the interface's routes by, or ``all``.
        public: The auto-CRUD operations served without credentials. Each
            must be one ``include`` generates, and the entry must generate
            CRUD routes (``auto`` set, no ``routes``); either fault aborts
            startup.
    """

    prefix: str = ""
    tags: tuple[str, ...] = ()
    auto: bool = False
    include: tuple[str, ...] = ()
    routes: tuple[RestRouteConfig, ...] = ()
    model: str = ""
    pagination_mode: PaginationMode | None = None
    allow_pagination_override: bool | None = None
    profile_default: str = ""
    allowed_profiles: tuple[str, ...] = ()
    expose_profile: bool = False
    requires_roles: tuple[str, ...] = ()
    filterable: tuple[str, ...] | Literal["all"] | None = None
    sortable: tuple[str, ...] | Literal["all"] | None = None
    public: tuple[str, ...] = ()

    def build_interface(self, interface_name: str) -> type[RestInterface[Any]]:
        """Build a REST interface subclass from this named entry."""
        self._validate_structural(interface_name)
        class_name = f"{interface_name}RestInterface"
        references = _InterfaceReferences(interface_name)
        namespace: dict[str, Any] = {
            "prefix": self.prefix,
            "tags": self.tags,
            "auto": self.auto,
            "include": self.include,
            "routes": tuple(route._build_route(references) for route in self.routes),
            "pagination_mode": self.pagination_mode,
            "allow_pagination_override": self.allow_pagination_override,
            "profile_default": self.profile_default,
            "allowed_profiles": self.allowed_profiles,
            "expose_profile": self.expose_profile,
            "requires_roles": self.requires_roles,
            "filterable": _declared_fields(self.filterable),
            "sortable": _declared_fields(self.sortable),
            "public": self.public,
            "__module__": __name__,
            "__qualname__": class_name,
            "__doc__": (
                f"RestInterface generated from app.rest.interfaces.{interface_name}. "
                "See loom.rest.config.RestInterfaceConfig.build_interface."
            ),
        }
        base = self._interface_base(references)
        return types.new_class(class_name, (base,), exec_body=lambda ns: ns.update(namespace))

    def _validate_structural(self, interface_name: str) -> None:
        """Reject the structural faults route selection would otherwise catch.

        Run before generating the class so errors name the configuration
        entry and tell the author how to correct it in YAML.

        An unknown ``include`` entry is caught here too: left to
        :meth:`~loom.rest.autocrud.GeneratedCrud.routes`, it is silently dropped
        (a typo removes an endpoint with no warning) instead of aborting startup.
        A ``model`` given without ``auto: true`` is caught for the same reason:
        :meth:`~loom.rest.model.RestInterface.declared_routes` generates nothing
        without ``auto``, so the reference would otherwise resolve, then be
        silently ignored.
        """
        if not self.prefix:
            raise RestInterfaceConfigError(
                f"app.rest.interfaces.{interface_name}: 'prefix' must be a non-empty string "
                "(e.g. '/users')."
            )
        if not self.auto and not self.routes:
            raise RestInterfaceConfigError(
                f"app.rest.interfaces.{interface_name}: 'routes' is empty. Declare at least one "
                "route, or set 'auto: true' with a 'model' reference to generate CRUD routes."
            )
        if self.model and not self.auto:
            raise RestInterfaceConfigError(
                f"app.rest.interfaces.{interface_name}: 'model' is set but 'auto' is not. "
                "'model' only takes effect for auto-CRUD generation — set 'auto: true', "
                "or remove 'model' if this interface only declares explicit 'routes'."
            )
        unknown_ops = [op for op in self.include if op not in _VALID_CRUD_OPS]
        if unknown_ops:
            valid = ", ".join(sorted(_VALID_CRUD_OPS))
            raise RestInterfaceConfigError(
                f"app.rest.interfaces.{interface_name}: 'include' has unknown operation(s) "
                f"{unknown_ops!r}. Valid operations are: {valid}."
            )
        self._validate_public(interface_name)

    def _validate_public(self, interface_name: str) -> None:
        """Reject a ``public`` entry that names an operation this entry does not generate."""
        if not self.public:
            return
        if not self.auto or self.routes:
            raise RestInterfaceConfigError(
                f"app.rest.interfaces.{interface_name}: 'public' names auto-CRUD operations, "
                "but this entry generates none ('auto' is off or 'routes' are written). "
                "Set 'public: true' on each route instead."
            )
        generated = self.include or tuple(CrudOp)
        stray = [op for op in self.public if op not in generated]
        if stray:
            raise RestInterfaceConfigError(
                f"app.rest.interfaces.{interface_name}: 'public' names {stray!r}, which "
                f"'include' does not generate. Generated operations are: {', '.join(generated)}."
            )

    def _interface_base(self, references: _InterfaceReferences) -> type[RestInterface[Any]]:
        """Return the base ``RestInterface`` requests CRUD generation subclass from.

        Parameterises ``RestInterface[Model]`` when ``model`` is given, exactly as
        a Python author would to enable auto-CRUD. Raises when ``auto`` CRUD is
        requested with no explicit routes and no ``model`` to derive them from —
        the one case configuration cannot express without it.
        """
        wants_generated_routes = self.auto and not self.routes
        if not self.model:
            if wants_generated_routes:
                raise RestInterfaceConfigError(
                    f"app.rest.interfaces.{references.interface_name}: 'auto' CRUD needs a 'model' "
                    "reference (module:Symbol) — YAML cannot spell the interface's "
                    "generic parameter the way a Python subclass does."
                )
            return RestInterface
        model_type = references.model(self.model)
        return RestInterface[model_type]  # type: ignore[valid-type]


class DisableRouteConfig(msgspec.Struct, kw_only=True, forbid_unknown_fields=True):
    """One ``app.rest.disable_routes`` entry.

    Both keys are required and name the route exactly as published: the full
    path, prefix included.

    Unknown keys abort startup rather than being silently dropped — see
    :func:`validate_disable_routes_config` for the diagnostic this produces.

    Args:
        method: HTTP method in uppercase.
        path: Full path of the route to disable, prefix included.
    """

    method: str
    path: str


def _declared_fields(value: tuple[str, ...] | Literal["all"] | None) -> DeclaredFields | None:
    """Map the YAML ``all`` spelling to :data:`~loom.rest.model.ALL`."""
    return ALL if isinstance(value, str) else value


def _known_field_names(struct_type: type[msgspec.Struct]) -> frozenset[str]:
    return frozenset(field.name for field in msgspec.structs.fields(struct_type))


_INTERFACE_FIELDS = _known_field_names(RestInterfaceConfig)
_ROUTE_FIELDS = _known_field_names(RestRouteConfig)
_DISABLE_ROUTE_FIELDS = _known_field_names(DisableRouteConfig)


def _reject_unknown_keys(target: str, entry: Any, valid: frozenset[str]) -> None:
    """Reject an unknown key in *entry*, after rejecting a non-mapping *entry* itself.

    The type guard matters here specifically: without it, a scalar entry
    (e.g. a route list mistakenly written as a string) iterates its
    characters instead of its keys, and the error names a stray character
    as an "unknown key" — a diagnostic that hides the real mistake in a
    module whose entire purpose is the quality of its diagnostics.
    """
    if not isinstance(entry, Mapping):
        raise RestInterfaceConfigError(
            f"{target} must be a mapping, got {type(entry).__name__}: {entry!r}."
        )
    for key in entry:
        if key not in valid:
            raise RestInterfaceConfigError(
                f"{target}: unknown key {key!r}. Valid keys are: {', '.join(sorted(valid))}."
            )


def validate_interfaces_config(raw: Mapping[str, Any]) -> None:
    """Reject an unknown key anywhere in a raw ``app.rest.interfaces`` mapping.

    Runs on the *raw*, not-yet-decoded mapping so the error can name the
    interface a typo occurred in — information ``msgspec`` does not carry
    for a ``dict`` value, unlike a field on a named struct. Complements the
    ``forbid_unknown_fields=True`` on :class:`RestInterfaceConfig` and
    :class:`RestRouteConfig`, which still reject a typo reached through any
    other conversion path (e.g. a test constructing one directly).

    Each entry is read as ``Any``, not ``Mapping[str, Any]``: the caller
    decodes the section that way on purpose (see
    :meth:`~loom.rest.discovery.RestRoutes._route_config`) so a malformed
    entry — a string where a mapping belongs — reaches the type guard below
    instead of failing earlier inside ``msgspec`` with a diagnostic that
    does not name the interface.

    Args:
        raw: ``app.rest.interfaces`` as a plain mapping, before conversion
            to :class:`RestInterfaceConfig`.

    Raises:
        RestInterfaceConfigError: If an interface or one of its routes uses
            a key that struct does not declare, or either is not a mapping,
            or ``routes`` is not a list of route entries.
    """
    for name, entry in raw.items():
        _reject_unknown_keys(f"app.rest.interfaces.{name}", entry, _INTERFACE_FIELDS)
        routes = entry.get("routes", ())
        if not isinstance(routes, list | tuple):
            raise RestInterfaceConfigError(
                f"app.rest.interfaces.{name}.routes must be a list of route entries, "
                f"got {type(routes).__name__}: {routes!r}."
            )
        for route in routes:
            _reject_unknown_keys(f"app.rest.interfaces.{name}: route", route, _ROUTE_FIELDS)


def validate_disable_routes_config(raw: Sequence[Any]) -> None:
    """Reject an unknown key anywhere in a raw ``app.rest.disable_routes`` list.

    Each entry is read as ``Any``, not ``Mapping[str, Any]``, for the same
    reason :func:`validate_interfaces_config` does — see its docstring.

    Args:
        raw: ``app.rest.disable_routes`` as a plain sequence, before
            conversion to :class:`DisableRouteConfig`.

    Raises:
        RestInterfaceConfigError: If an entry uses a key
            :class:`DisableRouteConfig` does not declare, or is not a
            mapping.
    """
    for entry in raw:
        _reject_unknown_keys("app.rest.disable_routes", entry, _DISABLE_ROUTE_FIELDS)
