"""Deploy checks of the REST layer.

``loom.rest.E001``: the API authenticates no caller. The configuration names
the mechanism: ``app.rest.auth.jwt`` or ``app.rest.auth.api_gateway`` for a
built-in one, or ``app.rest.auth.custom: true`` for an ``Authenticator`` an installer
binds in the container. The ``auth`` of an http service, under its ``trigger``,
replaces ``app.rest.auth`` for that service, so it must name a mechanism too.

``loom.rest.W001``: the API publishes its documentation or OpenAPI schema,
which maps every route, parameter and field. The three URLs are on by
default; an explicit ``null`` switches each off.

``loom.rest.E002`` and ``loom.rest.E003``: a built-in ``jwt`` section names
no ``audience``, nor the ``client`` of its ``provider``, or no ``issuer``.
Without them a token the same key signed for another service is accepted here
(RFC 8725 §3.8-3.9; ISO/IEC 27001:2022 A.8.5).
Each ``auth`` that ``E001`` reads is judged.

``loom.rest.E004``: an ``auth`` section selects more than one mechanism.

``loom.rest.E005``: a literal request middleware name has no unique scanned provider.

``loom.rest.E006``: an application that authenticates serves a route added by
hand that ``app.rest.custom_routes`` does not list. Loom locks only the
routes it mounts. The routes exist once the application is built, so start-up
judges them and ``loom check`` does not.

``loom.rest.W002``: a served route answers without credentials and changes
state. It reads the routes the REST declarations serve: at ``loom check``,
every served API the configuration deploys, read as start-up reads them, so a
declaration start-up would refuse fails the check; at start-up, the routes the
process selected.

``loom.rest.W003``: a deployed FastAPI API serves Prometheus metrics without
credentials. An omitted ``enabled`` or the literal ``enabled: false``
disables metrics. Only the literal ``public: false`` makes them private.

``loom.rest.W004``: no deployed API serves a declared interface. The deploy
commands compare the declarations with the interfaces served by every API.

``loom.rest.W005``: a deployed FastAPI API has an enabled SQL endpoint over
a writable connection. Only an omitted flag or its safe YAML boolean
(``readonly: true`` or ``enabled: false``) rules out the finding.

All but ``E006`` read the keys as written and resolve no placeholder, so
``loom check --deploy`` runs them in CI without the application's secrets. A
value given by a placeholder is judged as written: ``jwt`` or ``api_gateway``
must be a literal mapping and ``custom`` the literal ``true``, since a placeholder may resolve
to null; a placeholder URL counts as published.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, Self

from loom.core.checks import CheckRun, CheckScope, CheckSet, Finding
from loom.core.config import ConfigError
from loom.core.config.keys import FASTAPI_ENTRY, INTERPOLATION, ConfigSection
from loom.http.auth.config import RestAuthConfig
from loom.http.middleware import MIDDLEWARE_KEY, RequestMiddleware
from loom.rest._discovery import RestRoutes
from loom.rest._selection import RouteSelection, UncomposableDeclaration

if TYPE_CHECKING:
    from loom.core.config.context import ConfigContext
    from loom.rest._discovery import InterfaceSelector
    from loom.rest.model import RestInterface

__all__ = ["CHECKS"]

_AREA: Final = "loom.rest"

AUTHENTICATION_CHECK: Final = f"{_AREA}.E001"
"""Id of the check refusing a deployed API that authenticates no caller."""

SCHEMA_CHECK: Final = f"{_AREA}.W001"
"""Id of the check warning that a deployed API publishes its schema."""

AUDIENCE_CHECK: Final = f"{_AREA}.E002"
"""Id of the check refusing a deployed jwt section that names no audience."""

ISSUER_CHECK: Final = f"{_AREA}.E003"
"""Id of the check refusing a deployed jwt section that names no issuer."""

SELECTOR_CONFLICT_CHECK: Final = f"{_AREA}.E004"
"""Id of the check refusing several mechanisms selected in the same auth section."""

MIDDLEWARE_NAME_CHECK: Final = f"{_AREA}.E005"
"""Id of the check refusing a name with no unique scanned request middleware provider."""

CUSTOM_ROUTE_CHECK: Final = f"{_AREA}.E006"
"""Id of the start-up check refusing a route added by hand that is not declared."""

PUBLIC_WRITE_CHECK: Final = f"{_AREA}.W002"
"""Id of the check warning that a served route changes state without credentials."""

METRICS_CHECK: Final = f"{_AREA}.W003"
"""Id of the check warning that a deployed API serves its metrics without credentials."""

UNSERVED_INTERFACE_CHECK: Final = f"{_AREA}.W004"
"""Id of the check warning that no deployed API serves a declared interface."""

WRITABLE_SQL_CHECK: Final = f"{_AREA}.W005"
"""Id of the check warning that a deployed FastAPI API exposes writable SQL."""

_SCHEMA_KEYS = ("docs_url", "redoc_url", "openapi_url")


@dataclass(frozen=True, slots=True)
class _UnservedInterfaces:
    """The declared interfaces no deployed API serves."""

    names: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class _ServedApi:
    """One HTTP composition the configuration deploys, as written: where, and what it serves.

    Attributes:
        where: ``app.rest``, or the ``services`` entry of an http service.
        interfaces: The interface names the service lists; ``None`` serves every one.
    """

    where: str
    interfaces: tuple[str, ...] | None

    @classmethod
    def serves_fastapi(cls, config: ConfigContext) -> bool:
        """Return whether the written configuration deploys a FastAPI API."""
        entry = config.raw(f"{ConfigSection.APP}.entry")
        return entry == FASTAPI_ENTRY or not CheckScope.http_triggers(config)

    @classmethod
    def written_in(cls, config: ConfigContext) -> tuple[Self, ...]:
        """Every API the configuration serves, as written.

        One serves every interface when ``app.entry`` is ``fastapi`` or no http
        service is declared; then one per http service.
        """
        http = tuple(
            cls(f"{ConfigSection.SERVICES}.{name}", cls._listed(trigger.get("interfaces")))
            for name, trigger in CheckScope.http_triggers(config).items()
        )
        if cls.serves_fastapi(config):
            return (cls(ConfigSection.APP_REST, None), *http)
        return http

    @staticmethod
    def _listed(written: object) -> tuple[str, ...]:
        names = written if isinstance(written, list) else ()
        return tuple(name for name in names if isinstance(name, str))

    @property
    def select(self) -> InterfaceSelector | None:
        """Narrows the discovered interfaces to the listed ones; ``None`` serves every one.

        The selector raises ConfigError when a listed name refers to no
        interface, or to more than one.
        """
        return None if self.interfaces is None else self._listed_interfaces

    def _listed_interfaces(
        self, named: Mapping[str, tuple[type[RestInterface[Any]], ...]]
    ) -> tuple[type[RestInterface[Any]], ...]:
        """Resolve the names listed by this API against the declared interfaces."""
        where = f"{self.where}.trigger.interfaces"
        return tuple(
            RestRoutes.named_interface(named, where, name) for name in (self.interfaces or ())
        )

    @classmethod
    def selections(cls, run: CheckRun) -> tuple[object, ...]:
        """Prepare the routes of every served API and find unserved interfaces.

        Raises:
            UncomposableDeclaration: A declaration or a selection start-up would refuse.
            ConfigError: A package cannot be scanned, an http service names an
                unknown or ambiguous interface, a YAML interface or a disabled
                route is malformed, or a use case a route brings does not compile.
        """
        with UncomposableDeclaration.at(f"{ConfigSection.APP_REST} declarations"):
            routes = RestRoutes(run)
        selected: list[RouteSelection] = []
        apis = cls.written_in(run.config)
        for served in apis:
            with UncomposableDeclaration.at(served.where):
                selected.append(routes.selection(served.select))
        routes.components.check_compilables()
        if any(api.interfaces is None for api in apis):
            return tuple(selected)
        listed = {name for api in apis for name in (api.interfaces or ())}
        names = tuple(sorted(n for n in routes.interface_names if n not in listed))
        return (*selected, _UnservedInterfaces(names))


CHECKS: Final = CheckSet(prepare=_ServedApi.selections)
"""Checks of ``app.rest``, run when the process serves HTTP or declares that section."""


@CHECKS.register(AUTHENTICATION_CHECK)
def _authentication_configured(config: ConfigContext) -> Finding | None:
    unauthenticated = [
        auth.key for auth in _AuthSection.declared_in(config) if not auth.authenticates
    ]
    if not unauthenticated:
        return None
    return Finding(
        message=(
            "the API authenticates no caller: none of 'jwt', 'api_gateway' and 'custom: true' "
            "is set in "
            f"{', '.join(unauthenticated)}."
        ),
        hint=(
            "in each section named, configure 'jwt' or 'api_gateway', or set 'custom: true' "
            f"and bind an Authenticator in an installer; list {AUTHENTICATION_CHECK} under "
            "checks.silenced only when a gateway in front authenticates every request of "
            "every API named."
        ),
    )


@dataclass(frozen=True, slots=True)
class _AuthSection:
    """One ``auth`` mapping as written, read once so each check asks only its question."""

    key: str
    jwt: Mapping[str, Any] | None
    api_gateway: bool
    custom: bool

    @classmethod
    def read(cls, key: str, written: object) -> _AuthSection:
        auth = written if isinstance(written, dict) else {}
        jwt = auth.get("jwt")
        return cls(
            key,
            jwt=jwt if isinstance(jwt, dict) else None,
            api_gateway=isinstance(auth.get("api_gateway"), dict),
            custom=auth.get("custom") is True,
        )

    @property
    def _selected(self) -> int:
        """How many mechanisms the written section selects."""
        return [self.jwt is not None, self.api_gateway, self.custom].count(True)

    @property
    def authenticates(self) -> bool:
        return self._selected > 0

    @classmethod
    def declared_in(cls, config: ConfigContext) -> list[_AuthSection]:
        """Read the app and service auth sections without resolving placeholders.

        Each service's ``trigger.auth`` is read from its own mapping, so a
        service name holding a dot is judged like any other; its dotted key
        only names the section in findings.
        """
        written = [
            (f"{ConfigSection.SERVICES}.{name}.trigger.auth", trigger.get("auth"))
            for name, trigger in CheckScope.written_triggers(config).items()
        ]
        return [
            cls.read(ConfigSection.APP_REST_AUTH, config.raw(ConfigSection.APP_REST_AUTH)),
            *(cls.read(key, auth) for key, auth in written if auth is not None),
        ]

    @property
    def selects_several(self) -> bool:
        """Whether the written section selects more than one mechanism."""
        return self._selected > 1

    def names(self, *settings: str) -> bool:
        """Whether the built-in ``jwt`` section names one of *settings*; true without one."""
        if self.jwt is None:
            return True
        written = [self.jwt.get(setting) for setting in settings]
        return any(isinstance(value, str) and value.strip() for value in written)

    @classmethod
    def missing_claim(
        cls, config: ConfigContext, setting: str, claim: str, *instead: str
    ) -> Finding | None:
        """Refuse each built-in ``jwt`` section that names neither *setting* nor one *instead*.

        A placeholder counts as named: the check runs in CI without the secrets.
        """
        unnamed = [
            f"{auth.key}.jwt"
            for auth in cls.declared_in(config)
            if not auth.names(setting, *instead)
        ]
        if not unnamed:
            return None
        return Finding(
            message=(
                f"the API accepts a token minted for any {claim}: {', '.join(unnamed)} "
                f"{'names' if len(unnamed) == 1 else 'name'} no '{setting}'."
            ),
            hint=(
                f"set '{setting}' to the value the identity provider writes in the '{claim}' claim."
            ),
        )


@CHECKS.register(SCHEMA_CHECK)
def _schema_published(config: ConfigContext) -> Finding | None:
    rest = config.raw("app.rest", {})
    written = rest if isinstance(rest, dict) else {}
    published = [f"app.rest.{key}" for key in _SCHEMA_KEYS if written.get(key, key) is not None]
    if not published:
        return None
    return Finding(
        message=f"the API publishes its schema through {', '.join(published)}.",
        hint="set each of them to null in the deployed configuration.",
    )


@CHECKS.register(METRICS_CHECK)
def _metrics_published(config: ConfigContext) -> Finding | None:
    """Report FastAPI metrics whose written settings allow anonymous scrapes."""
    if not _ServedApi.serves_fastapi(config):
        return None
    written = config.raw("observability.prometheus", {})
    prometheus = written if isinstance(written, dict) else {}
    if prometheus.get("enabled", False) is False or prometheus.get("public", True) is False:
        return None
    return Finding(
        message="the API serves its metrics without credentials: "
        "observability.prometheus.public is not false.",
        hint="set observability.prometheus.public to false, or list the id under "
        "checks.silenced when the scrape path is reachable only from the monitoring network.",
    )


@CHECKS.register(AUDIENCE_CHECK)
def _jwt_audience_named(config: ConfigContext) -> Finding | None:
    return _AuthSection.missing_claim(config, "audience", "aud", "client")


@CHECKS.register(ISSUER_CHECK)
def _jwt_issuer_named(config: ConfigContext) -> Finding | None:
    return _AuthSection.missing_claim(config, "issuer", "iss")


@CHECKS.register(SELECTOR_CONFLICT_CHECK)
def _auth_selectors_exclusive(config: ConfigContext) -> Finding | None:
    conflicting = [auth.key for auth in _AuthSection.declared_in(config) if auth.selects_several]
    if not conflicting:
        return None
    return Finding(
        message=f"{', '.join(conflicting)}: {RestAuthConfig.SELECTOR_CONFLICT}",
        hint=RestAuthConfig.SELECTOR_HINT,
    )


@CHECKS.register_run_check(PUBLIC_WRITE_CHECK)
def _public_writes(run: CheckRun) -> Finding | None:
    selections = run.prepared_for(CHECKS)
    keys = sorted(
        {
            key
            for selection in selections
            if isinstance(selection, RouteSelection)
            for key in selection.public_writes
        }
    )
    if not keys:
        return None
    return Finding(
        message=f"the API answers without credentials on {', '.join(k.label for k in keys)}.",
        hint=(
            f"remove 'public' from each route that changes state, or list {PUBLIC_WRITE_CHECK} "
            "under checks.silenced when every one is meant to be public."
        ),
    )


@CHECKS.register_run_check(MIDDLEWARE_NAME_CHECK)
def _middleware_named(run: CheckRun) -> Finding | None:
    written = run.config.raw(MIDDLEWARE_KEY, ())
    if run.scan is None or not isinstance(written, (list, tuple)):
        return None
    names = [
        (index, name)
        for index, name in enumerate(written)
        if isinstance(name, str) and INTERPOLATION not in name
    ]
    try:
        RequestMiddleware.named(names, run.scan().installers)
    except ConfigError as refused:
        return Finding(
            message=str(refused),
            hint="add the installer's package to app.packages, or fix the name.",
        )
    return None


@CHECKS.register_run_check(UNSERVED_INTERFACE_CHECK)
def _interfaces_served(run: CheckRun) -> Finding | None:
    """Report the declared interfaces no API of the configuration serves."""
    names = next(
        (item.names for item in run.prepared_for(CHECKS) if isinstance(item, _UnservedInterfaces)),
        (),
    )
    if not names:
        return None
    return Finding(
        message=f"no API of the configuration serves {', '.join(names)}.",
        hint="list each name under a service's trigger.interfaces, or list the id under "
        "checks.silenced when those interfaces are left undeployed on purpose.",
    )


@CHECKS.register(WRITABLE_SQL_CHECK)
def _sql_endpoints_readonly(config: ConfigContext) -> Finding | None:
    """Report the written SQL connections that may expose writes through FastAPI."""
    if not _ServedApi.serves_fastapi(config):
        return None
    connections = config.raw("sql.connections", {})
    declared = connections.items() if isinstance(connections, dict) else ()
    writable = sorted(
        f"sql.connections.{name}" for name, written in declared if _serves_writes(written)
    )
    if not writable:
        return None
    return Finding(
        message=f"enabled SQL endpoints can write through {', '.join(writable)}.",
        hint="in each named connection, set readonly to the YAML boolean true or "
        "sql_endpoint.enabled to the YAML boolean false, or list the id under checks.silenced "
        "when the writable endpoints are intentional.",
    )


def _serves_writes(written: object) -> bool:
    """Return whether the written flags leave SQL writes enabled over HTTP."""
    if not isinstance(written, dict) or written.get("readonly", True) is True:
        return False
    endpoint = written.get("sql_endpoint")
    return isinstance(endpoint, dict) and endpoint.get("enabled", False) is not False
