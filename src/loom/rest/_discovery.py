"""Discover REST routes and their application components from a project."""

from __future__ import annotations

import functools
from collections.abc import Callable, Collection, Mapping
from typing import TYPE_CHECKING, Any

import msgspec

from loom.composition import Project
from loom.core.config.errors import ConfigError
from loom.core.config.loader import convert_section
from loom.core.discovery.base import AppComponents
from loom.core.errors import InvalidUse
from loom.core.symbols import qualified_name
from loom.rest._config import (
    DisableRouteConfig,
    RestInterfaceConfig,
    validate_disable_routes_config,
    validate_interfaces_config,
)
from loom.rest._selection import RouteSelection, RouteSources
from loom.rest.model import RestInterface

if TYPE_CHECKING:
    from loom.core.checks import CheckRun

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
    """What a project's REST declarations add to the application, and what one composition serves.

    The components are the same in every composition of the application: a
    FastAPI app, any grouping of Lambda functions, a job function or a worker.
    A composition only decides which routes it exposes. Route discovery reads
    no authentication secret and builds no container.

    Attributes:
        components: The project's discovery plus the use cases of every route
            every interface declares, disabled ones included. A use case only a
            YAML route brings also adds its persistible main model.
    """

    def __init__(self, source: Project | CheckRun) -> None:
        """Read every declared interface once, the Python and the YAML ones.

        Args:
            source: The project a composition starts from, or the deploy-check
                run of ``loom check``; both give the configuration and the scan.

        Raises:
            RestInterfaceConfigError: A YAML interface is malformed.
            InterfaceCompilationError: As
                :meth:`~loom.rest._selection.DeclaredInterface.from_interface`.
            InvalidValue: An interface's ``include`` names a ``/{id}``
                operation over a composite primary key.
            InvalidUse: An interface generates CRUD over a model discovery
                did not find, or as
                :meth:`~loom.rest.model.RestInterface.refuse_faulty_definition`.
        """
        self._config = source.config
        configured = {
            name: cfg.build_interface(name) for name, cfg in self._interface_config().items()
        }
        discovered = source.discovered
        python = self._discover_interfaces(discovered)
        self._sources = RouteSources.from_interfaces(python=python, config=configured.values())
        self._by_name = self._interfaces_by_name(python, configured)
        self.components = discovered.with_additional_use_cases(
            self._sources.python_use_cases
        ).with_new_use_cases_and_models(self._sources.config_use_cases)
        self._reject_autocrud_without_model()

    @property
    def interface_names(self) -> tuple[str, ...]:
        """The Python interface class names and YAML interface keys in discovery order."""
        return tuple(self._by_name)

    def select_routes(self, select_interfaces: InterfaceSelector | None = None) -> RouteSelection:
        """As :meth:`selection`, for a composition that starts.

        Raises:
            InvalidUse: Nothing is discovered.
            RestInterfaceConfigError: As :meth:`selection`.
            InterfaceCompilationError: As :meth:`selection`.
        """
        if not self.components.use_cases and not self.components.agent_specs:
            raise InvalidUse(
                "Nothing discovered: no UseCase, no RestInterface and no agents. "
                "Set app.packages or app.agents."
            )
        return self.selection(select_interfaces)

    def selection(self, select_interfaces: InterfaceSelector | None = None) -> RouteSelection:
        """Select the routes one composition exposes, whatever was discovered.

        ``app.rest.disable_routes`` hides some.

        Args:
            select_interfaces: Narrows the served interfaces; every one when ``None``.

        Raises:
            RestInterfaceConfigError: A disabled route is malformed.
            InterfaceCompilationError: As
                :meth:`~loom.rest._selection.RouteSources.select_routes`.
        """
        served = None
        if select_interfaces is not None:
            served = frozenset(select_interfaces(self._by_name))
        return self._sources.select_routes(served, self._disabled_routes)

    @staticmethod
    def named_interface(
        named: Mapping[str, tuple[type[RestInterface[Any]], ...]], where: str, name: str
    ) -> type[RestInterface[Any]]:
        """The interface *name* refers to.

        Raises:
            ConfigError: No interface, or more than one, is called *name*; the
                message names *where*.
        """
        match named.get(name, ()):
            case (interface,):
                return interface
            case ():
                raise ConfigError(
                    f"{where} names {name!r}: no discovered RestInterface "
                    "and no app.rest.interfaces key is called so"
                )
            case found:
                origins = ", ".join(sorted(qualified_name(cls) for cls in found))
                raise ConfigError(f"{where} names {name!r}, which is ambiguous: {origins}")

    @staticmethod
    def _discover_interfaces(discovered: AppComponents) -> tuple[type[RestInterface[Any]], ...]:
        """Return the scanned REST interfaces in scan order, templates left out.

        Raises:
            InvalidUse: As :meth:`~loom.rest.model.RestInterface.refuse_faulty_definition`.
        """
        scanned = [cls for cls in discovered.classes if issubclass(cls, RestInterface)]
        for cls in scanned:
            cls.refuse_faulty_definition()
        return tuple(cls for cls in scanned if not cls.is_template)

    def _interface_config(self) -> dict[str, RestInterfaceConfig]:
        """Validate and decode ``app.rest.interfaces`` without resolving REST auth."""
        environment = self._config.environment
        raw = convert_section(
            self._config.raw(_INTERFACES_KEY, {}),
            _INTERFACES_KEY,
            _RawInterfaces,
            environment=environment,
        )
        validate_interfaces_config(raw)
        return convert_section(
            raw, _INTERFACES_KEY, dict[str, RestInterfaceConfig], environment=environment
        )

    @functools.cached_property
    def _disabled_routes(self) -> tuple[tuple[str, str], ...]:
        """Validate and decode ``app.rest.disable_routes`` once, as ``(method, path)`` pairs."""
        environment = self._config.environment
        raw = convert_section(
            self._config.raw(_DISABLE_ROUTES_KEY, ()),
            _DISABLE_ROUTES_KEY,
            _RawDisabledRoutes,
            environment=environment,
        )
        validate_disable_routes_config(raw)
        decoded = convert_section(
            raw, _DISABLE_ROUTES_KEY, tuple[DisableRouteConfig, ...], environment=environment
        )
        return tuple((entry.method, entry.path) for entry in decoded)

    @staticmethod
    def _interfaces_by_name(
        python: tuple[type[RestInterface[Any]], ...],
        configured: Mapping[str, type[RestInterface[Any]]],
    ) -> dict[str, tuple[type[RestInterface[Any]], ...]]:
        """Every interface by the name a selector reads: class name, or YAML key."""
        named: dict[str, list[type[RestInterface[Any]]]] = {}
        for interface in python:
            named.setdefault(interface.__name__, []).append(interface)
        for key, interface in configured.items():
            named.setdefault(key, []).append(interface)
        return {name: tuple(found) for name, found in named.items()}

    def _reject_autocrud_without_model(self) -> None:
        """Reject generated CRUD routes over a model discovery never found.

        Python auto interfaces use the scanned models. A YAML interface may add
        its new use cases' persistible main models.

        Raises:
            InvalidUse: When such an interface exists, naming both classes.
        """
        known = set(self.components.models)
        for declared in (*self._sources.python, *self._sources.config):
            model = declared.interface.auto_crud_model()
            if model is not None and model not in known:
                raise InvalidUse(
                    f"{declared.interface.__name__} generates CRUD routes over "
                    f"{model.__name__}, which discovery did not find. Add its package to "
                    "app.packages so its repository is registered."
                )
