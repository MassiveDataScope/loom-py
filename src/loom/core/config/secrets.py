"""The ``secrets`` section: each secret by name, where it is kept, and who may open it.

A secret is declared once, under ``secrets.<name>``, with the one place it is
kept: an SSM parameter (``ssm``), a Secrets Manager secret
(``secretsmanager``), a local file or cloud object whose text it is (``file``)
or, outside a deployed environment, the text itself (``value``). Each is
written as it is, with no ``${...}`` placeholder. A value reads it by its
name, ``${secrets:<name>}``, which resolves to a reference and never to the
value. A process serving a service opens the secrets the service lists under
``services.<service>.secrets`` and those the stores it opens read; a process
serving none opens every one. :class:`GrantedSecrets` is the one place a
value is read, when a reference is revealed.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from functools import cached_property
from typing import TYPE_CHECKING, Any, Final, Protocol, cast

import msgspec

from loom.core.config.errors import ConfigError
from loom.core.config.file import read_file
from loom.core.config.keys import FASTAPI_ENTRY, INTERPOLATION, ConfigSection
from loom.core.config.loader import convert_section
from loom.core.config.resolution import expand_env_vars
from loom.core.config.secret_reads import SECRET_NAME, SecretOrigin, SecretReads
from loom.core.errors import SecretNotGranted
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Secret, SecretRef
from loom.core.store_key import SETTINGS_KEY

if TYPE_CHECKING:
    from omegaconf import DictConfig

SERVICE_DEFAULTS: Final = "defaults"
"""The key of ``services`` that holds what the services share, never a service."""


class SecretSource(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Where one secret is kept, as written: exactly one of its keys is set.

    A ``value`` is the secret itself, so it never shows in a repr or a log.
    """

    ssm: str | None = None
    secretsmanager: str | None = None
    file: str | None = None
    value: Secret[str] | None = None

    @property
    def origin(self) -> SecretOrigin:
        """The key the entry writes."""
        return next(origin for origin in SecretOrigin if getattr(self, origin) is not None)

    @property
    def path(self) -> str | None:
        """The parameter, secret, file or object it is read from; ``None`` for a value."""
        origin = self.origin
        return None if origin is SecretOrigin.VALUE else cast("str", getattr(self, origin))

    @staticmethod
    def _value_as_secret(written: object) -> object:
        """*written* with its ``value`` built as a secret.

        A ``value`` is a secret written on purpose, so a deployed environment
        reads it too; ``loom.secrets.E004`` reports it there. Built so, the
        entry holds no secret a policy refuses: it decodes with none.
        """
        if not isinstance(written, Mapping):
            return written
        value = written.get(SecretOrigin.VALUE)
        if not isinstance(value, str) or not value.strip():
            return written
        return {**written, SecretOrigin.VALUE: Secret(value)}

    @classmethod
    def from_written(cls, name: str, written: object) -> SecretSource:
        """The source of secret *name* as written, nothing resolved.

        Raises:
            ConfigError: When *name* is no secret name, or *written* is
                missing, writes no key or more than one, a key that is unknown
                or empty, or a ``${...}`` placeholder.
        """
        path = f"{ConfigSection.SECRETS}.{name}"
        if not SECRET_NAME.fullmatch(name):
            raise ConfigError(
                f"{path} must be named by letters, digits and underscores, not starting with "
                "a digit: ${secrets:<name>} reads no other name"
            )
        if written is None:
            raise ConfigError(f"{ConfigSection.SECRETS} declares no secret {name!r}")
        source = convert_section(cls._value_as_secret(written), path, cls, environment=None)
        origins = [origin for origin in SecretOrigin if getattr(source, origin) is not None]
        if len(origins) != 1:
            raise ConfigError(f"{path} must write one of {', '.join(SecretOrigin)}")
        (origin,) = origins
        text = source.value.reveal() if source.value is not None else getattr(source, origin)
        if not text.strip():
            raise ConfigError(f"{path}.{origin} must not be empty")
        if INTERPOLATION in text:
            raise ConfigError(
                f"{path}.{origin} must be written as it is, with no ${{...}} placeholder: "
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
            ConfigError: When ``secrets`` is no mapping or an entry is invalid
                (see :meth:`SecretSource.from_written`).
        """
        written = document.get(ConfigSection.SECRETS, {})
        if not isinstance(written, Mapping):
            raise ConfigError(f"{ConfigSection.SECRETS} must map each secret to where it is kept")
        return cls(
            sources={
                str(name): SecretSource.from_written(str(name), entry)
                for name, entry in written.items()
            }
        )

    def source(self, name: str) -> SecretSource:
        """Where secret *name* is kept, as written.

        Raises:
            ConfigError: When ``secrets`` declares no secret *name*.
        """
        source = self.sources.get(name)
        if source is None:
            raise ConfigError(
                f"{ConfigSection.SECRETS} declares no secret {name!r}: declare "
                f"{ConfigSection.SECRETS}.{name} with where it is kept"
            )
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
    """The secrets a process may open: those of its service, or every one.

    Args:
        names: The secrets the process opens, or ``None`` for every one.
    """

    names: frozenset[str] | None = None

    def admits(self, name: str) -> bool:
        """Whether the process opens secret *name*."""
        return self.names is None or name in self.names


@dataclass(frozen=True)
class ServiceSecrets:
    """The secrets each service of a configuration opens, read as written.

    A service opens the secrets it lists under ``services.<service>.secrets``
    and those that ``stores.<store>``, for each store it opens, reads by name.
    ``stores.settings`` is shared by every store, so it gives no service a
    secret; neither does a value copied from another key.

    Args:
        document: The configuration as written.
    """

    document: Mapping[str, Any]

    @cached_property
    def declared(self) -> dict[str, Mapping[str, Any]]:
        """What each service writes, by name; ``services.defaults`` is no service."""
        services = self.document.get(ConfigSection.SERVICES)
        return {
            str(name): written if isinstance(written, Mapping) else {}
            for name, written in (services.items() if isinstance(services, Mapping) else ())
            if name != SERVICE_DEFAULTS
        }

    def listed(self, service: str) -> tuple[str, ...]:
        """The secrets *service* lists; none for a service that is not declared."""
        names = self.declared.get(service, {}).get(ConfigSection.SECRETS)
        return tuple(map(str, names)) if isinstance(names, list) else ()

    def stores(self, service: str) -> tuple[str, ...]:
        """The stores *service* lists under ``services.<service>.stores``; none when unwritten."""
        listed = self.declared.get(service, {}).get(ConfigSection.STORES)
        if not isinstance(listed, list):
            return ()
        return tuple(store for store in listed if isinstance(store, str))

    def stored(self, service: str) -> frozenset[str]:
        """The secrets that the stores *service* opens read by name."""
        stores = self.document.get(ConfigSection.STORES)
        if not isinstance(stores, Mapping):
            return frozenset()
        return frozenset(
            name
            for store in self.stores(service)
            if store != SETTINGS_KEY
            for _key, name in SecretReads(stores.get(store)).names()
        )

    def grant(self, service: str) -> SecretGrant:
        """The secrets *service* opens: those it lists and those its stores read."""
        return SecretGrant(frozenset(self.listed(service)) | self.stored(service))

    def serving(self, service: str | None) -> SecretGrant:
        """The secrets a process serving *service* opens.

        Those of the :meth:`served` service (:meth:`grant`); every secret when
        it serves none.

        Raises:
            ConfigError: As :meth:`served`.
        """
        name = self.served(service)
        return SecretGrant() if name is None else self.grant(name)

    def entry_grant(self) -> SecretGrant:
        """The secrets of the service ``app.entry`` names, as a deployment sets it.

        When it names no served service, every secret opens. An ``app.entry``
        that names no declared service opens none.

        Raises:
            ConfigError: As :meth:`served`.
        """
        return self.serving(None)

    def served(self, service: str | None) -> str | None:
        """The service a process serving *service* is: that one, else ``app.entry``'s.

        ``None`` without ``app.entry``, without services, or with the FastAPI
        entry, which serves no service.

        Raises:
            ConfigError: When ``app.entry`` is a placeholder, whose service no
                reading as written can know.
        """
        if service is not None:
            return service
        app = self.document.get(ConfigSection.APP)
        entry = app.get("entry") if isinstance(app, Mapping) else None
        if not isinstance(entry, str):
            return None
        if INTERPOLATION in entry:
            raise ConfigError(
                f"app.entry is {entry!r}: write the service it names, or set it with "
                "LOOM__APP__ENTRY"
            )
        if not self.declared or entry == FASTAPI_ENTRY:
            return None
        return entry


class SecretReader(Protocol):
    """Fetches a secret kept outside the configuration, in SSM or Secrets Manager.

    Only :meth:`GrantedSecrets.open` calls it, after the grant admits the
    secret, and keeps what it returns for the process.
    """

    def read(self, source: SecretSource, config: DictConfig) -> object:
        """The value of the secret kept where *source* writes.

        Args:
            source: Where the secret is kept, an ``ssm`` or ``secretsmanager`` entry.
            config: The configuration that declares it, whose ``aws`` section,
                as written, configures the client.

        Raises:
            ConfigError: When fetching it fails.
        """
        ...


class GrantedSecrets:
    """The secrets one configuration context opens: its grant, the catalog and their reader.

    It is the one place a secret's value is read. :meth:`open` checks the
    grant first, then the values already read, then reads from where the
    secret is kept: a ``value`` as written, a ``file`` with ``%VAR%``
    expanded, an ``ssm`` or ``secretsmanager`` entry through the reader. The
    grant never changes; :meth:`serving` gives the secrets of another grant,
    sharing the catalog, the reader and the values read.

    Args:
        config: The configuration the secrets are declared in.
        grant: The secrets it opens.
        catalog: The secrets ``secrets`` declares.
        reader: Fetches the ``ssm`` and ``secretsmanager`` entries; without
            one, opening such an entry fails.
        opened: The values already read, shared with the secrets of other grants.
    """

    __slots__ = ("_config", "_opened", "_reader", "catalog", "grant")

    def __init__(
        self,
        config: DictConfig,
        grant: SecretGrant,
        catalog: SecretCatalog,
        *,
        reader: SecretReader | None = None,
        opened: dict[str, object] | None = None,
    ) -> None:
        self._config = config
        self.grant = grant
        self.catalog = catalog
        self._reader = reader
        self._opened = {} if opened is None else opened

    @classmethod
    def for_service(
        cls, config: DictConfig, service: str | None, *, reader: SecretReader | None = None
    ) -> GrantedSecrets:
        """The secrets *config* opens for *service* (:meth:`ServiceSecrets.serving`).

        Raises:
            ConfigError: When ``secrets`` is invalid or ``app.entry`` is a placeholder.
        """
        from omegaconf import OmegaConf

        written = cast("dict[str, Any]", OmegaConf.to_container(config, resolve=False))
        return cls(
            config,
            ServiceSecrets(written).serving(service),
            SecretCatalog.from_document(written),
            reader=reader,
        )

    def serving(self, grant: SecretGrant) -> GrantedSecrets:
        """The same secrets opened under *grant*, sharing the values already read."""
        return GrantedSecrets(
            self._config, grant, self.catalog, reader=self._reader, opened=self._opened
        )

    def open(self, name: str, kind: Any = Any) -> Any:
        """The value of secret *name*, read once per process, as *kind*.

        Raises:
            SecretNotGranted: When the grant does not admit *name*, before
                anything is read.
            ConfigError: When ``secrets`` does not declare *name*, it is kept
                where no reader fetches from, reading it fails, or its value
                is not a *kind*; the message names the secret, never the value.
        """
        if not self.grant.admits(name):
            raise SecretNotGranted(name)
        if name not in self._opened:
            self._opened[name] = self._read(name, self.catalog.source(name))
        if kind is Any:
            return self._opened[name]
        try:
            return msgspec.convert(self._opened[name], kind, strict=False)
        except msgspec.ValidationError:
            raise ConfigError(
                f"secret {name!r} is not a valid {getattr(kind, '__name__', kind)}"
            ) from None

    def _read(self, name: str, source: SecretSource) -> object:
        """The value of secret *name*, read from where *source* writes.

        Raises:
            ConfigError: Naming the secret and where it is kept, when reading fails.
        """
        try:
            return self._read_source(name, source)
        except Exception as exc:
            raise ConfigError(
                f"secret {name!r} could not be read from {source.origin}: {exc}"
            ) from exc

    def open_granted(self) -> None:
        """Open now every secret the grant names, so one missing permission fails here.

        A grant of every secret names none, so nothing opens.

        Raises:
            ConfigError: As :meth:`open`.
        """
        for name in sorted(self.grant.names or ()):
            self.open(name)

    def bound(self, value: object) -> object:
        """*value* with every secret reference read through these secrets; containers are copies.

        Raises:
            ConfigError: When ``secrets`` does not declare a secret *value* reads.
        """
        if isinstance(value, SecretRef):
            self.catalog.source(value.name)
            return value.bound(self)
        if isinstance(value, dict):
            return {key: self.bound(item) for key, item in value.items()}
        if isinstance(value, list):
            return [self.bound(item) for item in value]
        return value

    def _read_source(self, name: str, source: SecretSource) -> object:
        if source.value is not None:
            return source.value.reveal()
        if source.file is not None:
            return read_file(expand_env_vars(source.file), setting=f"secret {name!r}")
        if self._reader is None:
            raise ConfigError(
                f"secret {name!r} is kept in {source.origin}, and this configuration was "
                "loaded with no reader for it: load it through loom's entry points, or pass "
                "secret_reader=AwsSecretReader()"
            )
        return self._reader.read(source, self._config)


__all__ = [
    "SERVICE_DEFAULTS",
    "GrantedSecrets",
    "SecretCatalog",
    "SecretGrant",
    "SecretOrigin",
    "SecretReader",
    "SecretSource",
    "ServiceSecrets",
]
