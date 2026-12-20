"""Deploy checks of the secrets, run for every root on the configuration as written.

A secret is read by its name, ``${secret:<name>}``, declared once under
``secrets`` and listed by the services that read it, so a deployment gives
each service only the secrets it lists. A finding names keys and secrets,
never a value.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from functools import cached_property
from typing import TYPE_CHECKING, Final

from loom.core.checks import DEPLOY_CHECKS, Finding, deploy_check
from loom.core.config.errors import ConfigError
from loom.core.config.keys import ConfigSection
from loom.core.config.loader import config_strings
from loom.core.config.resolver import referenced
from loom.core.config.secrets import (
    FETCHING_RESOLVERS,
    SECRET_RESOLVER,
    SERVICE_DEFAULTS,
    SecretOrigin,
)
from loom.core.store_key import SETTINGS_KEY

if TYPE_CHECKING:
    from loom.core.checks import CheckRun
    from loom.core.config.context import ConfigContext

FETCHED_OUTSIDE_SECRETS_CHECK: Final = "loom.secrets.E001"
"""Id of the check refusing a ``${ssm:...}`` or ``${secrets:...}`` outside a store."""

UNDECLARED_SECRET_CHECK: Final = "loom.secrets.E002"
"""Id of the check refusing a ``${secret:<name>}`` that ``secrets`` does not declare."""

UNKNOWN_SERVICE_SECRET_CHECK: Final = "loom.secrets.E003"
"""Id of the check refusing a service that lists a secret ``secrets`` does not declare."""

DEPLOYED_VALUE_CHECK: Final = "loom.secrets.E004"
"""Id of the check refusing a secret written as a ``value`` in a deployed environment."""

UNREAD_SECRET_CHECK: Final = "loom.secrets.W001"
"""Id of the check warning about a secret that no service lists."""


@dataclass(frozen=True)
class _WrittenSecrets:
    """What a configuration writes about its secrets, nothing resolved.

    Args:
        document: The configuration as written.
    """

    document: Mapping[str, object]

    @classmethod
    def of(cls, config: ConfigContext) -> _WrittenSecrets:
        """The secrets *config* writes."""
        return cls(config.document())

    @cached_property
    def declared(self) -> Mapping[str, object]:
        """Each entry of ``secrets``, by name."""
        written = self.document.get(ConfigSection.SECRETS)
        return written if isinstance(written, Mapping) else {}

    @cached_property
    def listed(self) -> dict[str, tuple[str, ...]]:
        """The secrets each service lists, by service."""
        services = self.document.get(ConfigSection.SERVICES)
        listed: dict[str, tuple[str, ...]] = {}
        for name, service in services.items() if isinstance(services, Mapping) else ():
            if name == SERVICE_DEFAULTS or not isinstance(service, Mapping):
                continue
            secrets = service.get(ConfigSection.SECRETS)
            listed[str(name)] = tuple(map(str, secrets)) if isinstance(secrets, list) else ()
        return listed

    def fetching_keys(self) -> list[str]:
        """The keys outside a named store that fetch by path: ``${ssm:...}`` or ``${secrets:...}``.

        ``stores.settings`` is shared by every store, so it is no named store.
        """
        return [
            ".".join(path)
            for path, text in config_strings(self.document)
            if not self._kept_apart(path)
            if self._fetches(text)
        ]

    @staticmethod
    def _kept_apart(path: tuple[str, ...]) -> bool:
        """Whether *path* is read only by the services it is given to: a secret or a named store."""
        if path[0] == ConfigSection.SECRETS:
            return True
        return path[0] == ConfigSection.STORES and path[1:2] != (SETTINGS_KEY,)

    def undeclared_reads(self) -> list[str]:
        """``<key> reads '<name>'`` for each ``${secret:<name>}`` of an undeclared secret."""
        return [
            f"{'.'.join(path)} reads {name!r}"
            for path, text in config_strings(self.document)
            for name in referenced(text, {SECRET_RESOLVER}).get(SECRET_RESOLVER, ())
            if name not in self.declared
        ]

    def unknown_listed(self) -> list[str]:
        """``services.<service> lists '<name>'`` for each listed secret that is not declared."""
        return [
            f"{ConfigSection.SERVICES}.{service} lists {name!r}"
            for service, names in self.listed.items()
            for name in names
            if name not in self.declared
        ]

    def values(self) -> list[str]:
        """The secrets written as their text."""
        return [
            name
            for name, entry in self.declared.items()
            if isinstance(entry, Mapping) and SecretOrigin.VALUE in entry
        ]

    def unread(self) -> list[str]:
        """The declared secrets no service lists; none when no service is declared."""
        if not self.listed:
            return []
        read = {name for names in self.listed.values() for name in names}
        return [name for name in self.declared if name not in read]

    @staticmethod
    def _fetches(text: str) -> bool:
        try:
            return bool(referenced(text, FETCHING_RESOLVERS))
        except ConfigError:
            return True


@deploy_check(FETCHED_OUTSIDE_SECRETS_CHECK)
def _fetched_outside_secrets(config: ConfigContext) -> Finding | None:
    keys = _WrittenSecrets.of(config).fetching_keys()
    if not keys:
        return None
    return Finding(
        message=f"{', '.join(keys)} fetch a secret or a parameter by its path, which every "
        "service would be given.",
        hint=f"declare it under {ConfigSection.SECRETS}, read it with "
        f"${{{SECRET_RESOLVER}:<name>}} and list it in the secrets of the services that read it.",
    )


@deploy_check(UNDECLARED_SECRET_CHECK)
def _undeclared_secret(config: ConfigContext) -> Finding | None:
    reads = _WrittenSecrets.of(config).undeclared_reads()
    if not reads:
        return None
    return Finding(
        message=f"{', '.join(reads)}, a secret {ConfigSection.SECRETS} does not declare.",
        hint=f"declare it under {ConfigSection.SECRETS} with where it is kept.",
    )


@deploy_check(UNKNOWN_SERVICE_SECRET_CHECK)
def _unknown_service_secret(config: ConfigContext) -> Finding | None:
    listed = _WrittenSecrets.of(config).unknown_listed()
    if not listed:
        return None
    return Finding(
        message=f"{', '.join(listed)}, a secret {ConfigSection.SECRETS} does not declare.",
        hint=f"declare it under {ConfigSection.SECRETS}, or take it out of the service.",
    )


@DEPLOY_CHECKS.register_run_check(DEPLOYED_VALUE_CHECK)
def _deployed_value(run: CheckRun) -> Finding | None:
    names = _WrittenSecrets.of(run.config).values() if run.environment.is_deployed else []
    if not names:
        return None
    keys = ", ".join(f"{ConfigSection.SECRETS}.{name}.{SecretOrigin.VALUE}" for name in names)
    return Finding(
        message=f"{keys} writes the secret itself in the {run.environment} environment.",
        hint=f"keep it in {SecretOrigin.SSM} or {SecretOrigin.SECRETS_MANAGER}; a "
        f"{SecretOrigin.VALUE} is for local and test.",
    )


@deploy_check(UNREAD_SECRET_CHECK)
def _unread_secret(config: ConfigContext) -> Finding | None:
    names = _WrittenSecrets.of(config).unread()
    if not names:
        return None
    keys = ", ".join(f"{ConfigSection.SECRETS}.{name}" for name in names)
    return Finding(
        message=f"{keys} is listed by no service, so no deployed service can read it.",
        hint="list it in the secrets of the services that read it, or remove it if only "
        "local commands use it.",
    )
