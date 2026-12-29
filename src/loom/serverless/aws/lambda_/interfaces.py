"""The interfaces and authentication of an ``http`` service."""

from __future__ import annotations

import dataclasses
import functools
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from loom.core.config import ConfigContext, ConfigError, ConfigSection
from loom.core.config.loader import convert_section
from loom.core.errors import InvalidType, InvalidValue
from loom.core.model.redaction import RedactedMap
from loom.rest._discovery import RestRoutes
from loom.serverless.aws.lambda_.services import (
    HttpTrigger,
    Service,
    ServicesConfig,
    source_of,
)

if TYPE_CHECKING:
    from loom.rest._discovery import InterfaceSelector
    from loom.rest.model import RestInterface


@dataclasses.dataclass(frozen=True, kw_only=True)
class HttpService:
    """What an HTTP service changes in the REST composition; nothing by default."""

    name: str | None = None
    auth: RedactedMap | None = None
    select: InterfaceSelector | None = None
    login: bool = True

    def __post_init__(self) -> None:
        """Refuse an unwrapped auth value or an override without a service name."""
        if self.auth is None:
            return
        if not isinstance(self.auth, RedactedMap):
            raise InvalidType("auth must be RedactedMap")
        if not self.name:
            raise InvalidValue("auth override requires a service name")

    @property
    def auth_section(self) -> str | None:
        """Return the configuration path of the service's override, if declared."""
        return None if self.auth is None else f"{ConfigSection.SERVICES}.{self.name}.trigger.auth"

    def written_auth(self, ctx: ConfigContext) -> RedactedMap | None:
        """Return the effective auth as written, preserving an explicit empty override."""
        if self.auth is not None:
            return self.auth
        section = ConfigSection.APP_REST_AUTH.value
        written = ctx.raw(section)
        if written is None:
            return None
        return convert_section(written, section, RedactedMap, environment=ctx.environment)

    @classmethod
    def from_config(
        cls,
        ctx: ConfigContext,
        name: str | None,
        declared: ServicesConfig | None = None,
    ) -> HttpService:
        """The authentication and interfaces of the HTTP service *name*.

        Reuse *declared* when it has already been decoded.
        Every interface, with ``app.rest.auth``, when *name* is ``None``.

        Raises:
            ConfigError: When no HTTP service is called *name*, it serves a login
                ``app.rest.login`` does not set, or ``services`` is misdeclared.
        """
        if name is None:
            return cls()
        declared = ServicesConfig.declared_in(ctx) if declared is None else declared
        trigger = declared.named_service(name).trigger
        if not isinstance(trigger, HttpTrigger):
            raise ConfigError(
                f"{ConfigSection.SERVICES}.{name} is a {source_of(trigger)} service, "
                "not an http one"
            )
        section = f"{ConfigSection.APP_REST}.login"
        if trigger.login and ctx.raw(section) is None:
            raise ConfigError(
                f"{ConfigSection.SERVICES}.{name}.trigger.login needs the {section} section"
            )
        return cls(
            name=name,
            auth=trigger.auth,
            login=trigger.login,
            select=functools.partial(cls._served_by, declared.services, name),
        )

    @classmethod
    def _served_by(
        cls,
        services: Mapping[str, Service],
        name: str,
        named: Mapping[str, tuple[type[RestInterface[Any]], ...]],
    ) -> tuple[type[RestInterface[Any]], ...]:
        listed = {
            owner: service.trigger.interfaces
            for owner, service in services.items()
            if isinstance(service.trigger, HttpTrigger)
        }
        served = {
            owner: tuple(
                RestRoutes.named_interface(
                    named, f"{ConfigSection.SERVICES}.{owner}.trigger.interfaces", interface
                )
                for interface in interfaces
            )
            for owner, interfaces in listed.items()
        }
        return served[name]
