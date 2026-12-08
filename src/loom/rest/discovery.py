"""Discover REST routes and their application components from a project."""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping
from typing import Any

import msgspec

from loom.composition import Project
from loom.core.config.loader import convert_section
from loom.core.discovery.base import AppComponents
from loom.core.errors import InvalidUse
from loom.rest.compiler import RouteKey, RouteSources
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
        python_interfaces = self._python
        config_interfaces = tuple(self._configured.values())
        unserved: tuple[type[RestInterface[Any]], ...] = ()
        if select_interfaces is not None:
            selection = frozenset(select_interfaces(self._interfaces_by_name()))
            unserved = tuple(i for i in python_interfaces if i not in selection)
            python_interfaces = tuple(i for i in python_interfaces if i in selection)
            config_interfaces = tuple(i for i in config_interfaces if i in selection)
        self.sources = RouteSources(
            python=python_interfaces,
            config=config_interfaces,
            disabled=tuple((d.method, d.path) for d in disabled),
            unserved=unserved,
        )

        disabled_keys = self.sources.disable_targets
        components = discovered.with_additional_use_cases(
            route.use_case
            for interface in self.sources.python
            for route in interface.routes
            if RouteKey.from_route(interface, route) not in disabled_keys
        ).with_new_use_cases_and_models(
            route.use_case for interface in self.sources.config for route in interface.routes
        )
        self._reject_autocrud_without_model(components, python_interfaces + config_interfaces)
        self.sources.disabled_keys()
        self.components = components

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

        Python auto interfaces use the scanned models. A YAML interface may add
        its new use cases' persistible main models.

        Raises:
            InvalidUse: When such an interface exists, naming both classes.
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
