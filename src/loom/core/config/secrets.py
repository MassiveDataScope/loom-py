"""The ``secrets`` section: each secret by name, where it is kept, and who may open it.

A secret is declared once, under ``secrets.<name>``, with the one place it is
kept: an SSM parameter (``ssm``), a Secrets Manager secret
(``secretsmanager``) or, outside a deployed environment, the text itself
(``value``). A value reads it with ``${secret:<name>}``, and a service lists
the secrets it reads under ``services.<service>.secrets``. A process serving
a service opens those and no other; a process serving none opens every one.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Final, cast

from loom.core.config._interpolations import referenced, referenced_keys
from loom.core.config.errors import ConfigError
from loom.core.config.keys import ConfigSection
from loom.core.config.loader import config_strings, convert_section
from loom.core.model import LoomFrozenStruct

if TYPE_CHECKING:
    from omegaconf import DictConfig

    from loom.core.config.context import ConfigContext

SECRET_RESOLVER: Final = "secret"
"""The resolver of ``${secret:<name>}``, which reads a secret by its name."""

FETCHING_RESOLVERS: Final = frozenset({"ssm", "secrets"})
"""The resolvers that fetch from AWS by the path they are given."""

SERVICE_DEFAULTS: Final = "defaults"
"""The key of ``services`` that holds what the services share, never a service."""

_GRANT: Final = ("grant",)


class SecretOrigin(StrEnum):
    """Where a secret is kept: the one key its entry under ``secrets`` writes."""

    SSM = "ssm"
    SECRETS_MANAGER = "secretsmanager"
    VALUE = "value"


class SecretSource(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Where one secret is kept: exactly one of its keys is written."""

    ssm: str | None = None
    secretsmanager: str | None = None
    value: str | None = None

    @property
    def origin(self) -> SecretOrigin:
        """The key the entry writes."""
        return next(origin for origin in SecretOrigin if getattr(self, origin) is not None)

    @property
    def locator(self) -> str:
        """The parameter name, the secret name, or the text itself."""
        return str(getattr(self, self.origin))

    @classmethod
    def declared_in(cls, ctx: ConfigContext, name: str) -> SecretSource:
        """The source of secret *name*, its key references resolved.

        Raises:
            ConfigError: When ``secrets`` does not declare *name*, or its entry
                is invalid.
        """
        path = f"{ConfigSection.SECRETS}.{name}"
        cls.from_written(name, ctx.raw(path))
        return ctx.section(path, cls)

    @classmethod
    def from_written(cls, name: str, written: object) -> SecretSource:
        """The source of secret *name* as written, nothing resolved.

        Raises:
            ConfigError: When *written* is missing, writes no key or more than
                one, a key that is unknown or empty, or a resolver placeholder.
        """
        path = f"{ConfigSection.SECRETS}.{name}"
        if written is None:
            raise ConfigError(f"{ConfigSection.SECRETS} declares no secret {name!r}")
        source = convert_section(written, path, cls)
        keys = [origin for origin in SecretOrigin if getattr(source, origin) is not None]
        if len(keys) != 1:
            raise ConfigError(f"{path} must write one of {', '.join(SecretOrigin)}")
        if not source.locator.strip():
            raise ConfigError(f"{path}.{source.origin} must not be empty")
        if referenced(source.locator, {*FETCHING_RESOLVERS, SECRET_RESOLVER}):
            raise ConfigError(f"{path}.{source.origin} must name the secret, not resolve it")
        return source


@dataclass(frozen=True)
class SecretCatalog:
    """The secrets ``secrets`` declares, by name, as written.

    Args:
        config: The configuration the secrets are read from.
        origins: Where each secret is kept, by name.
    """

    config: ConfigContext
    origins: Mapping[str, SecretOrigin]

    @classmethod
    def from_config(cls, ctx: ConfigContext) -> SecretCatalog:
        """Read ``secrets`` as written.

        Raises:
            ConfigError: When ``secrets`` is no mapping, an entry is invalid
                (see :meth:`SecretSource.from_written`), or a value outside a
                secret copies from one.
        """
        cls._refuse_copies(ctx)
        written = ctx.raw(ConfigSection.SECRETS, {})
        if not isinstance(written, Mapping):
            raise ConfigError(f"{ConfigSection.SECRETS} must map each secret to where it is kept")
        origins = {
            str(name): SecretSource.from_written(str(name), entry).origin
            for name, entry in written.items()
        }
        return cls(config=ctx, origins=origins)

    @staticmethod
    def _refuse_copies(ctx: ConfigContext) -> None:
        """Fail when a value is a placeholder that copies from another secret's entry.

        A copy would carry where a secret is kept to a key no grant covers.

        Raises:
            ConfigError: Naming the value and the key it copies.
        """
        for at, text in config_strings(ctx.document()):
            for copied in referenced_keys(text, at):
                if copied[:1] == (ConfigSection.SECRETS,) and copied[:2] != at[:2]:
                    raise ConfigError(
                        f"{'.'.join(at)} copies {'.'.join(copied)}: no value is copied from a "
                        f"secret; read it with ${{{SECRET_RESOLVER}:{'.'.join(copied[1:2])}}}"
                    )

    def grant(self, names: Collection[str] | None) -> None:
        """Open only the secrets *names* in the configuration from now on; ``None``, every one.

        Replaces any grant given before.

        Raises:
            ConfigError: When ``secrets`` declares no secret of *names*.
        """
        unknown = sorted(set(names or ()) - self.origins.keys())
        if unknown:
            raise ConfigError(
                f"{ConfigSection.SECRETS} declares no secret {', '.join(map(repr, unknown))}"
            )
        self.config.grant_secrets(SecretGrant(None if names is None else frozenset(names)))

    def withdraw_grant(self) -> None:
        """Drop the grant given before: the service ``app.entry`` names decides again."""
        self.config.grant_secrets(None)

    def source(self, name: str) -> SecretSource:
        """Where secret *name* is kept, its key references resolved.

        Raises:
            ConfigError: As :meth:`SecretSource.declared_in`.
        """
        return SecretSource.declared_in(self.config, name)


@dataclass(frozen=True, slots=True)
class SecretGrant:
    """The secrets a process may open: those its service declares, or every one.

    A configuration keeps the grant composition gives it, from the service the
    runtime serves. Before that, or when none is given, the service is the
    one ``app.entry`` names, as a deployment sets it with ``LOOM__APP__ENTRY``;
    an ``app.entry`` that names no service grants every secret.

    Args:
        names: The secrets the process opens, or ``None`` for every one.
    """

    names: frozenset[str] | None = None

    def admits(self, name: str) -> bool:
        """Whether the process opens secret *name*."""
        return self.names is None or name in self.names

    def install(self, root: DictConfig) -> None:
        """Make this the grant the secrets of *root* are opened under."""
        from omegaconf import OmegaConf

        OmegaConf.get_cache(root)[SECRET_RESOLVER][_GRANT] = self

    @staticmethod
    def withdraw(root: DictConfig) -> None:
        """Drop the grant installed on *root*: the service ``app.entry`` names decides again."""
        from omegaconf import OmegaConf

        OmegaConf.get_cache(root)[SECRET_RESOLVER].pop(_GRANT, None)

    @classmethod
    def of(cls, root: Any) -> SecretGrant:
        """The grant installed on *root*, else that of the service ``app.entry`` names."""
        if root is None:
            return cls()
        from omegaconf import OmegaConf

        grant = OmegaConf.get_cache(root)[SECRET_RESOLVER].get(_GRANT)
        return grant if isinstance(grant, SecretGrant) else cls._of_entry(root)

    @classmethod
    def _of_entry(cls, root: DictConfig) -> SecretGrant:
        """The secrets of the service ``app.entry`` names, as written; every one without it."""
        from omegaconf import DictConfig, OmegaConf

        entry = OmegaConf.select(root, f"{ConfigSection.APP}.entry", default=None)
        if not isinstance(entry, str) or not entry.isidentifier() or entry == SERVICE_DEFAULTS:
            return cls()
        service = OmegaConf.select(root, f"{ConfigSection.SERVICES}.{entry}", default=None)
        if not isinstance(service, DictConfig):
            return cls()
        written = cast("dict[str, Any]", OmegaConf.to_container(service, resolve=False))
        names = written.get(ConfigSection.SECRETS) or ()
        return cls(frozenset(map(str, names)))


__all__ = [
    "FETCHING_RESOLVERS",
    "SECRET_RESOLVER",
    "SERVICE_DEFAULTS",
    "SecretCatalog",
    "SecretGrant",
    "SecretOrigin",
    "SecretSource",
]
