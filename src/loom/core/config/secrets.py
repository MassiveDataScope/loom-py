"""The ``secrets`` section: each secret by name, where it is kept, and who may open it.

A secret is declared once, under ``secrets.<name>``, with the one place it is
kept: an SSM parameter (``ssm``), a Secrets Manager secret
(``secretsmanager``) or, outside a deployed environment, the text itself
(``value``). Each is written as it is, with no ``${...}`` placeholder. A value
reads it with ``${secret:<name>}``, and a service lists the secrets it reads
under ``services.<service>.secrets``. A process serving a service opens those
and no other; a process serving none opens every one.
"""

from __future__ import annotations

import threading
import weakref
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Final, cast

from loom.core.config._interpolations import referenced_keys
from loom.core.config.errors import ConfigError
from loom.core.config.keys import FASTAPI_ENTRY, INTERPOLATION, ConfigSection
from loom.core.config.loader import config_strings, convert_section
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Secret

if TYPE_CHECKING:
    from omegaconf import DictConfig

SECRET_RESOLVER: Final = "secret"
"""The resolver of ``${secret:<name>}``, which reads a secret by its name."""

FETCHING_RESOLVERS: Final = frozenset({"ssm", "secrets"})
"""The resolvers that fetch from AWS by the path they are given."""

SERVICE_DEFAULTS: Final = "defaults"
"""The key of ``services`` that holds what the services share, never a service."""


class SecretOrigin(StrEnum):
    """Where a secret is kept: the one key its entry under ``secrets`` writes."""

    SSM = "ssm"
    SECRETS_MANAGER = "secretsmanager"
    VALUE = "value"


class SecretSource(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Where one secret is kept, as written: exactly one of its keys is set.

    A ``value`` is the secret itself, so it never shows in a repr or a log.
    """

    ssm: str | None = None
    secretsmanager: str | None = None
    value: Secret[str] | None = None

    @property
    def origin(self) -> SecretOrigin:
        """The key the entry writes."""
        return next(origin for origin in SecretOrigin if getattr(self, origin) is not None)

    @property
    def locator(self) -> str:
        """The parameter name, the secret name, or the text itself."""
        if self.value is not None:
            return self.value.reveal()
        return str(getattr(self, self.origin))

    @classmethod
    def from_written(cls, name: str, written: object) -> SecretSource:
        """The source of secret *name* as written, nothing resolved.

        Raises:
            ConfigError: When *written* is missing, writes no key or more than
                one, a key that is unknown or empty, or a ``${...}`` placeholder.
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
        if INTERPOLATION in source.locator:
            raise ConfigError(
                f"{path}.{source.origin} must be written as it is, with no ${{...}} placeholder: "
                "write the whole name in the file of each environment, or %VAR% for a variable"
            )
        return source


@dataclass(frozen=True)
class SecretCatalog:
    """The secrets ``secrets`` declares, by name, as written.

    Args:
        sources: Where each secret is kept, by name.
    """

    sources: Mapping[str, SecretSource]

    @property
    def origins(self) -> dict[str, SecretOrigin]:
        """Where each secret is kept, by name."""
        return {name: source.origin for name, source in self.sources.items()}

    @classmethod
    def from_document(cls, document: Mapping[str, Any]) -> SecretCatalog:
        """Read ``secrets`` from a configuration *document* as written.

        Raises:
            ConfigError: When ``secrets`` is no mapping, an entry is invalid
                (see :meth:`SecretSource.from_written`), or a value outside a
                secret copies from one.
        """
        cls._refuse_copies(document)
        written = document.get(ConfigSection.SECRETS, {})
        if not isinstance(written, Mapping):
            raise ConfigError(f"{ConfigSection.SECRETS} must map each secret to where it is kept")
        return cls(
            sources={
                str(name): SecretSource.from_written(str(name), entry)
                for name, entry in written.items()
            }
        )

    @staticmethod
    def _refuse_copies(document: Mapping[str, Any]) -> None:
        """Fail when a value is a placeholder that copies from another secret's entry.

        A copy would carry where a secret is kept to a key no grant covers.

        Raises:
            ConfigError: Naming the value and the key it copies, or as
                :func:`referenced_keys` when a placeholder names the section.
        """
        for at, text in config_strings(document):
            for copied in referenced_keys(text, at):
                if copied[:1] == (ConfigSection.SECRETS,) and copied[:2] != at[:2]:
                    raise ConfigError(
                        f"{'.'.join(at)} copies {'.'.join(copied)}: no value is copied from a "
                        f"secret; read it with ${{{SECRET_RESOLVER}:{'.'.join(copied[1:2])}}}"
                    )

    def source(self, name: str) -> SecretSource:
        """Where secret *name* is kept, as written.

        Raises:
            ConfigError: When ``secrets`` declares no secret *name*.
        """
        source = self.sources.get(name)
        if source is None:
            raise ConfigError(f"{ConfigSection.SECRETS} declares no secret {name!r}")
        return source

    def require_declared(self, grant: SecretGrant) -> None:
        """Fail when *grant* opens a secret this catalog does not declare.

        Raises:
            ConfigError: Naming every such secret.
        """
        unknown = sorted(set(grant.names or ()) - self.sources.keys())
        if unknown:
            raise ConfigError(
                f"{ConfigSection.SECRETS} declares no secret {', '.join(map(repr, unknown))}"
            )


@dataclass(frozen=True, slots=True)
class SecretGrant:
    """The secrets a process may open: those its service lists, or every one.

    Args:
        names: The secrets the process opens, or ``None`` for every one.
    """

    names: frozenset[str] | None = None

    def admits(self, name: str) -> bool:
        """Whether the process opens secret *name*."""
        return self.names is None or name in self.names

    @classmethod
    def serving(cls, document: Mapping[str, Any], service: str | None) -> SecretGrant:
        """The secrets *service* lists in *document*, as written.

        Without *service*, the service ``app.entry`` names, as a deployment sets
        it with ``LOOM__APP__ENTRY``. Without ``app.entry``, without services, or
        with the FastAPI entry, which serves no service, every secret opens. A
        *service*, or an ``app.entry``, that names no declared service grants
        none.

        Raises:
            ConfigError: When ``app.entry`` is a placeholder, whose service no
                reading as written can know.
        """
        services = document.get(ConfigSection.SERVICES)
        declared = {
            name: written
            for name, written in (services.items() if isinstance(services, Mapping) else ())
            if name != SERVICE_DEFAULTS
        }
        if service is None:
            app = document.get(ConfigSection.APP)
            entry = app.get("entry") if isinstance(app, Mapping) else None
            if not isinstance(entry, str) or not declared or entry == FASTAPI_ENTRY:
                return cls()
            if INTERPOLATION in entry:
                raise ConfigError(
                    f"app.entry is {entry!r}: write the service it names, or set it with "
                    "LOOM__APP__ENTRY"
                )
            service = entry
        written = declared.get(service)
        names = written.get(ConfigSection.SECRETS) if isinstance(written, Mapping) else None
        return cls(frozenset(map(str, names if isinstance(names, list) else ())))


_SCOPES: dict[int, SecretScope] = {}
_SCOPES_LOCK: Final = threading.RLock()


class SecretScope:
    """The secrets of one configuration root: the grant they open under, and their catalog.

    OmegaConf registers a resolver once per process and hands it only the root
    it resolves, and its resolver cache can be cleared by anyone. So each root's
    scope is kept here, by the root's identity, from the first time loom meets
    the root until the root is collected, and its grant never changes. The
    catalog is read from the root as written when the scope opens, before any
    value of the root resolves, so a copy of a secret's entry fails before
    anything reads it.

    Args:
        root: The configuration root.
        grant: The secrets the root opens.

    Raises:
        ConfigError: As :meth:`SecretCatalog.from_document`.
    """

    __slots__ = ("catalog", "grant")

    def __init__(self, root: DictConfig, grant: SecretGrant) -> None:
        self.catalog = SecretCatalog.from_document(self._written(root))
        self.grant = grant

    @classmethod
    def fix(cls, root: DictConfig, grant: SecretGrant) -> SecretScope:
        """Open the secrets of *root* under *grant*, for as long as *root* lives.

        Raises:
            ConfigError: When the secrets of *root* already open under a grant,
                or as :meth:`SecretCatalog.from_document`.
        """
        with _SCOPES_LOCK:
            if id(root) in _SCOPES:
                raise ConfigError("the secrets of this configuration already open under a grant")
            scope = cls(root, grant)
            _SCOPES[id(root)] = scope
        weakref.finalize(root, _SCOPES.pop, id(root), None)
        return scope

    @classmethod
    def serving(cls, root: DictConfig, service: str | None) -> SecretScope:
        """Open the secrets of *root* under the grant of *service*, as :meth:`SecretGrant.serving`.

        Raises:
            ConfigError: When the secrets of *root* already open under a grant.
        """
        return cls.fix(root, SecretGrant.serving(cls._written(root), service))

    @classmethod
    def of(cls, root: DictConfig) -> SecretScope:
        """The scope of *root*; a root met for the first time opens as ``app.entry`` names."""
        with _SCOPES_LOCK:
            return _SCOPES.get(id(root)) or cls.serving(root, None)

    @staticmethod
    def _written(root: DictConfig) -> dict[str, Any]:
        from omegaconf import OmegaConf

        return cast("dict[str, Any]", OmegaConf.to_container(root, resolve=False))


__all__ = [
    "FETCHING_RESOLVERS",
    "SECRET_RESOLVER",
    "SERVICE_DEFAULTS",
    "SecretCatalog",
    "SecretGrant",
    "SecretOrigin",
    "SecretScope",
    "SecretSource",
]
