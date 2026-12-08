"""Discover REST routes and their application components from a project."""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping
from typing import Any

import msgspec

from loom.composition import Project
from loom.core.config.loader import convert_section
from loom.core.discovery.base import AppComponents
from loom.core.errors import InvalidUse
from loom.core.model.introspection import ModelDeclaration
from loom.core.stores.catalog import SQLALCHEMY_BACKEND, store_of
from loom.core.stores.repository.registry import RepositoryRegistration
from loom.rest.autocrud import CRUD_OP_CAPABILITY, GeneratedCrud
from loom.rest.compiler import RouteSources
from loom.rest.config import (
    DisableRouteConfig,
    RestInterfaceConfig,
    validate_disable_routes_config,
    validate_interfaces_config,
)
from loom.rest.model import RestInterface

_INTERFACES_KEY = "app.rest.interfaces"
_DISABLE_ROUTES_KEY = "app.rest.disable_routes"

_RawInterfaces = dict[str, Any]
_RawDisabledRoutes = tuple[Any, ...]


class RawRestRouteConfig(msgspec.Struct, kw_only=True, forbid_unknown_fields=True):
    """Recognize route keys during strict decoding of the enclosing REST section.

    Entries stay raw for discovery to validate with entry-specific diagnostics.
    """

    interfaces: _RawInterfaces = msgspec.field(default_factory=dict)
    disable_routes: _RawDisabledRoutes = ()


InterfaceSelector = Callable[
    [Mapping[str, tuple[type[RestInterface[Any]], ...]]], Collection[type[RestInterface[Any]]]
]
"""Picks the interfaces to serve from every interface by name: a Python one by
its class name, a YAML one by its ``app.rest.interfaces`` key."""


class RestRoutes:
    """Discover, select and validate the routes served from a project.

    Route discovery reads no authentication secrets. The resulting components
    describe what the kernel composes, and sources describe what the transport mounts.
    """

    def __init__(
        self, project: Project, select_interfaces: InterfaceSelector | None = None
    ) -> None:
        self._project = project
        interfaces, disabled = self._route_config()
        self._configured = {name: cfg.build_interface(name) for name, cfg in interfaces.items()}
        discovered = project.discovered
        self._python = self._discover_interfaces(discovered)
        if not discovered.use_cases and not self._python and not discovered.agent_specs:
            raise InvalidUse(
                "Nothing discovered: no UseCase, no RestInterface and no agents. "
                "Set app.packages or app.agents."
            )
        discovered = discovered.with_changes(
            use_cases=discovered.use_cases + self._unknown_route_use_cases(discovered, self._python)
        )

        python_interfaces = self._python
        config_interfaces = tuple(self._configured.values())
        unserved: tuple[type[RestInterface[Any]], ...] = ()
        if select_interfaces is not None:
            selection = frozenset(select_interfaces(self._interfaces_by_name()))
            unserved = tuple(i for i in python_interfaces if i not in selection)
            python_interfaces = tuple(i for i in python_interfaces if i in selection)
            config_interfaces = tuple(i for i in config_interfaces if i in selection)
        served = python_interfaces + config_interfaces
        components = self._fold_config_interfaces(discovered, config_interfaces)
        self._reject_autocrud_without_model(components, served)
        self.components = self._gate_autocrud_capabilities(components, served)
        self.sources = RouteSources(
            python=python_interfaces,
            config=config_interfaces,
            disabled=tuple((d.method, d.path) for d in disabled),
            unserved=unserved,
        )

    @staticmethod
    def _discover_interfaces(discovered: AppComponents) -> tuple[type[RestInterface[Any]], ...]:
        """Return the scanned REST interface subclasses in scan order."""
        return tuple(
            cls
            for cls in discovered.classes
            if issubclass(cls, RestInterface) and cls is not RestInterface
        )

    def _route_config(
        self,
    ) -> tuple[dict[str, RestInterfaceConfig], tuple[DisableRouteConfig, ...]]:
        """Validate route declarations and decode them without resolving REST auth."""
        ctx = self._project.config
        raw_interfaces = convert_section(
            ctx.raw(_INTERFACES_KEY, {}), _INTERFACES_KEY, _RawInterfaces
        )
        validate_interfaces_config(raw_interfaces)
        raw_disable_routes = convert_section(
            ctx.raw(_DISABLE_ROUTES_KEY, ()), _DISABLE_ROUTES_KEY, _RawDisabledRoutes
        )
        validate_disable_routes_config(raw_disable_routes)
        return (
            convert_section(raw_interfaces, _INTERFACES_KEY, dict[str, RestInterfaceConfig]),
            convert_section(
                raw_disable_routes, _DISABLE_ROUTES_KEY, tuple[DisableRouteConfig, ...]
            ),
        )

    def _fold_config_interfaces(
        self, components: AppComponents, config_interfaces: tuple[type[RestInterface[Any]], ...]
    ) -> AppComponents:
        """Extend discovery with interfaces declared in ``app.rest.interfaces``.

        Folded in right after discovery so every later step — CRUD gating, model
        registration, use-case compilation — treats a config interface exactly
        like a Python one.  Additive only: a use case or model discovery already
        found is never duplicated, so a use case reached by both a Python route
        and the package scan still compiles once.

        """
        if not config_interfaces:
            return components
        new_use_cases = self._unknown_route_use_cases(components, config_interfaces)
        models = list(components.models)
        known_models = set(models)
        for use_case in new_use_cases:
            model = use_case.main_repo_model()
            if model is None:
                continue
            persistible = ModelDeclaration(model).persistible_model
            if persistible is not None and persistible not in known_models:
                models.append(persistible)
                known_models.add(persistible)
        return components.with_changes(
            models=tuple(models),
            use_cases=components.use_cases + new_use_cases,
        )

    @staticmethod
    def _unknown_route_use_cases(
        components: AppComponents, interfaces: tuple[type[RestInterface[Any]], ...]
    ) -> tuple[type[Any], ...]:
        """Return the routes' use cases missing from the discovered components."""
        known = set(components.use_cases)
        unique = dict.fromkeys(
            route.use_case for interface in interfaces for route in interface.routes
        )
        return tuple(use_case for use_case in unique if use_case not in known)

    def _interfaces_by_name(self) -> dict[str, tuple[type[RestInterface[Any]], ...]]:
        named: dict[str, list[type[RestInterface[Any]]]] = {}
        for interface in self._python:
            named.setdefault(interface.__name__, []).append(interface)
        for key, interface in self._configured.items():
            named.setdefault(key, []).append(interface)
        return {name: tuple(found) for name, found in named.items()}

    @staticmethod
    def _reject_autocrud_without_model(
        components: AppComponents, served: tuple[type[RestInterface[Any]], ...]
    ) -> None:
        """Reject generated CRUD routes over a model discovery never found.

        Auto-CRUD derives its operations from the model's repository, so an
        interface whose generated routes name an undiscovered model would mount
        routes that fail on their first request — whatever backend serves them, and
        including ``none``, which registers no repository at all. An interface that
        declared its own routes generates none and is left alone.

        Raises:
            RuntimeError: When such an interface exists, naming both classes.
        """
        known = set(components.models)
        for interface in served:
            model = interface.auto_crud_model
            if model is not None and model not in known:
                raise InvalidUse(
                    f"{interface.__name__} generates CRUD routes over "
                    f"{model.__name__}, which discovery did not find. Add its package to "
                    "app.packages so its "
                    "repository is registered."
                )

    def _gate_autocrud_capabilities(
        self, components: AppComponents, served: tuple[type[RestInterface[Any]], ...]
    ) -> AppComponents:
        """Mount only the CRUD operations the serving repository class declares.

        The repository is the explicit ``repository_for`` class when there is one,
        else the ``repository_type`` of the backend of the model's store. An
        empty ``include`` is recomputed from scratch and narrowed to the declared
        capabilities, so a later boot on another backend in the same process
        sees its own routes; an explicit ``include`` is honoured verbatim or
        refused.

        Use cases of pruned routes are removed from the application components
        so the kernel neither compiles nor registers them.

        Raises:
            RuntimeError: When the backend serves no repositories, when an
                explicit ``include`` names an operation the repository lacks, or
                when narrowing leaves no route; each names model and backend.
        """
        pruned: set[type[Any]] = set()
        for interface in served:
            if interface.auto_crud_model is not None:
                pruned.update(self._gate_interface(interface, interface.auto_crud_model))
        mounted = {route.use_case for interface in served for route in interface.routes}
        dropped = pruned - mounted
        return components.with_changes(
            use_cases=tuple(uc for uc in components.use_cases if uc not in dropped),
        )

    def _gate_interface(
        self, interface: type[RestInterface[Any]], model: type[Any]
    ) -> frozenset[type[Any]]:
        """Narrow one interface's generated routes; return the use cases pruned from it."""
        key = store_of(model)
        backend = self._project.resolve_store_plugin(key, default=SQLALCHEMY_BACKEND)
        backend_name = backend.name
        repository_type = RepositoryRegistration.repository_type_for(model, backend.repository_type)
        if repository_type is None:
            raise InvalidUse(
                f"{interface.__name__} generates CRUD routes over {model.__name__}, but "
                f"stores.{key}.backend {backend_name!r} serves no repositories."
            )
        supported = GeneratedCrud.supported_crud_ops(repository_type)
        if interface.include:
            missing = [
                op for op in interface.include if op in CRUD_OP_CAPABILITY and op not in supported
            ]
            if missing:
                raise InvalidUse(
                    f"{interface.__name__} includes {missing[0]!r} over {model.__name__}, which "
                    f"backend {backend_name!r} does not support (missing: {missing})."
                )
            return frozenset()
        generated = GeneratedCrud(model).routes(())
        interface.routes = tuple(
            r for r in generated if GeneratedCrud.crud_op_of(r.use_case) in supported
        )
        if not interface.routes:
            raise InvalidUse(
                f"{interface.__name__} generates CRUD routes over {model.__name__}, but "
                f"backend {backend_name!r} ({repository_type.__name__}) supports none of "
                f"{sorted(op.value for op in CRUD_OP_CAPABILITY)}."
            )
        kept = {route.use_case for route in interface.routes}
        return frozenset(route.use_case for route in generated if route.use_case not in kept)
