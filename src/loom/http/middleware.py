"""Named installers for the ASGI request stack."""

from __future__ import annotations

from abc import abstractmethod
from collections.abc import Collection, Iterable
from inspect import signature
from typing import TYPE_CHECKING, ClassVar, Final, Self

from loom.core.config import ConfigError
from loom.core.config.keys import ConfigSection
from loom.core.di.installer import Installer

if TYPE_CHECKING:
    from starlette.types import ASGIApp

    from loom.core.di.container import LoomContainer

MIDDLEWARE_KEY: Final = f"{ConfigSection.APP_REST}.middleware"


class RequestMiddleware(Installer):
    """Provide one ASGI middleware under a name selected by ``app.rest.middleware``.

    Providers with settings also inherit ``ConfiguredInstaller``.
    """

    name: ClassVar[str]

    def install(self, container: LoomContainer) -> None:
        """Register this provider for the runtime to resolve after seal."""
        container.register_instance(type(self), self)

    def built_around(self, app: ASGIApp) -> ASGIApp:
        """Build and validate the middleware around the downstream application.

        Raises:
            ConfigError: If the result has no signature accepting scope, receive and send.
        """
        built = self.wrap(app)
        try:
            signature(built).bind(None, None, None)
        except (TypeError, ValueError):
            raise ConfigError(
                f"request middleware {self.name!r} ({type(self).__qualname__}.wrap) returned "
                f"{type(built).__name__}, which is not an ASGI application"
            ) from None
        return built

    @abstractmethod
    def wrap(self, app: ASGIApp) -> ASGIApp:
        """Build the middleware around the downstream application."""

    @classmethod
    def named(
        cls,
        names: Iterable[tuple[int, str]],
        installers: Collection[type[Installer]],
        *,
        key: str,
    ) -> tuple[type[Self], ...]:
        """Resolve providers in selection order, preserving each written index.

        Raises:
            ConfigError: If a name is missing or ambiguous among scanned providers.
        """
        providers: dict[str, list[type[Self]]] = {}
        for installer in installers:
            if issubclass(installer, cls):
                providers.setdefault(installer.name, []).append(installer)

        selected: list[type[Self]] = []
        for index, name in names:
            matches = providers.get(name, [])
            if len(matches) != 1:
                reason = (
                    "no scanned installer declares it"
                    if not matches
                    else (
                        "multiple scanned installers declare it: "
                        + ", ".join(sorted(provider.__qualname__ for provider in matches))
                    )
                )
                raise ConfigError(
                    f"{key}[{index}] {name!r}: {reason}. Declared names: {sorted(providers)}."
                )
            selected.append(matches[0])
        return tuple(selected)
