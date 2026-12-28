"""Runtime config accessor with typed extraction and binding resolution."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, TypeVar, cast

import msgspec

from loom.core.config.binder import StructBinder
from loom.core.config.configurable import ConfigBinding
from loom.core.config.errors import ConfigError
from loom.core.config.keys import ConfigSection
from loom.core.config.loader import convert_section, load_config, resolved_node
from loom.core.config.retired import (
    retired_database_keys,
    retired_lambda_section,
    retired_persistence_keys,
)
from loom.core.config.secret_reads import SECRET_NAMES
from loom.core.config.secrets import (
    GrantedSecrets,
    SecretCatalog,
    SecretReader,
    ServiceSecrets,
)
from loom.core.errors import InvalidType
from loom.core.model.types import PositiveSeconds

if TYPE_CHECKING:
    from omegaconf import DictConfig

    from loom.core.config.resolver import ConfigResolver
    from loom.core.environment import Environment

T = TypeVar("T")


class ConfigContext:
    """Runtime config accessor backed by a resolved DictConfig.

    Combines typed section extraction with constructor injection so that
    runner and bootstrap code has a single, consistent entry-point for
    reading config — no scattered ``section()`` calls or bespoke binding
    loops across layers.

    Prefer the factory methods for construction:

    - :meth:`from_yaml` — load from one or more YAML files.
    - :meth:`from_dict` — build from a plain Python mapping (tests, code-defined config).
    - Direct ``ConfigContext(DictConfig)`` — when a DictConfig is already available.

    ``${secrets:<name>}`` resolves to a reference, never to the value: reading,
    copying or composing the configuration reads no secret. A section leaves
    the context with each reference bound to the context's secrets
    (:class:`~loom.core.config.secrets.GrantedSecrets`), whose grant is the
    service given to :meth:`for_application`, else the one ``app.entry``
    names as written, else every secret. Only revealing a reference reads the
    value, once the grant admits it. :meth:`serving` gives the same
    configuration under another service's grant.

    Args:
        config: Resolved OmegaConf DictConfig.
        binder: Optional :class:`StructBinder`. Defaults to a non-strict binder.
            Pass ``StructBinder(strict=True)`` to disallow implicit coercion.
        secrets: The secrets the context opens; those ``app.entry`` names,
            with no reader for ``ssm`` and ``secretsmanager``, when omitted.
        environment: The environment the configuration serves; resolved like
            :meth:`~loom.core.environment.Environment.resolve` when omitted. A
            deployed one refuses a secret written into a ``Secret`` field, or
            an address written with its password, when a section decodes.

    Attributes:
        environment: The environment the configuration serves.

    Example::

        ctx = ConfigContext.from_yaml("config.yaml")
        cache = ctx.section("cache", CacheConfig)
        step  = ctx.convert(ReadOrdersStep, path="pipeline.steps.orders")
        dep   = ctx.resolve(MyDep.from_config("services.dep", label="prod"))
    """

    __slots__ = ("_binder", "_config", "_secrets", "_service", "environment")

    def __init__(
        self,
        config: DictConfig,
        *,
        binder: StructBinder | None = None,
        secrets: GrantedSecrets | None = None,
        environment: Environment | str | None = None,
    ) -> None:
        from loom.core.environment import Environment

        SECRET_NAMES.register()
        self._config = config
        self._binder = binder or StructBinder()
        self._secrets = secrets or GrantedSecrets.for_service(config, None)
        self._service: str | None = None
        self.environment = Environment.resolve(environment)

    @classmethod
    def from_yaml(
        cls,
        *paths: str,
        resolvers: Sequence[ConfigResolver] = (),
        keyed_collections: Sequence[str] = (),
        binder: StructBinder | None = None,
        secret_reader: SecretReader | None = None,
        environment: Environment | str | None = None,
    ) -> ConfigContext:
        """Build a :class:`ConfigContext` from one or more YAML files.

        Files are merged left-to-right; later files override earlier ones.
        Accepts local paths and cloud URIs (``s3://``, ``gs://``, …). The
        ``LOOM__*`` variables are not applied: an application's configuration
        loads through :meth:`for_application`.

        Args:
            *paths: One or more local paths or cloud URIs.
            resolvers: Optional custom resolvers for ``${name:key}`` placeholders.
            keyed_collections: Dotted paths of the collections merged by key within an
                ``includes`` composition.
            binder: Optional :class:`StructBinder` override.
            secret_reader: Fetches the secrets kept in ``ssm`` and
                ``secretsmanager`` when they are revealed, such as
                :class:`~loom.connections.aws.AwsSecretReader`.
            environment: The environment the configuration serves; resolved
                like :meth:`~loom.core.environment.Environment.resolve` when ``None``.

        Returns:
            A ready-to-use :class:`ConfigContext`.

        Raises:
            ConfigError: If any file cannot be read or parsed, or a keyed
                collection holds a duplicate key or mixes list and mapping forms.
        """
        config = load_config(*paths, resolvers=resolvers, keyed_collections=keyed_collections)
        return cls(
            config,
            binder=binder,
            secrets=GrantedSecrets.for_service(config, None, reader=secret_reader),
            environment=environment,
        )

    @classmethod
    def for_application(
        cls,
        *paths: str,
        resolvers: Sequence[ConfigResolver] = (),
        keyed_collections: Sequence[str] = (),
        environment: Environment | str | None = None,
        service: str | None = None,
        secret_reader: SecretReader | None = None,
    ) -> ConfigContext:
        """Load an application's configuration files, then apply the ``LOOM__*`` variables.

        Args:
            *paths: Files merged left to right, as :meth:`from_yaml` merges them.
            resolvers: Resolvers for ``${name:key}`` placeholders.
            keyed_collections: Dotted paths of the collections merged by key.
            environment: Environment the configuration serves, deciding which
                keys an override may set and whether a written secret decodes;
                resolved like :meth:`~loom.core.environment.Environment.resolve`
                when ``None``.
            service: The service the process serves, by its name under
                ``services``, whose secrets alone open; the one ``app.entry``
                names when ``None``.
            secret_reader: Fetches the secrets kept in ``ssm`` and
                ``secretsmanager`` when they are revealed.

        Raises:
            ConfigError: When a file cannot be loaded, an override is refused
                (see :meth:`~loom.core.config.overrides.ApplicationOverrides.apply`),
                or the result declares a retired section (``database``,
                ``persistence``, ``lambda``), naming its replacement.
        """
        from loom.core.config.overrides import ApplicationOverrides
        from loom.core.environment import Environment

        resolved = Environment.resolve(environment)
        loaded = load_config(*paths, resolvers=resolvers, keyed_collections=keyed_collections)
        config = ApplicationOverrides.from_process(resolved).apply(loaded)
        context = cls(
            config,
            secrets=GrantedSecrets.for_service(config, service, reader=secret_reader),
            environment=resolved,
        )
        context.reject_retired_sections()
        return context

    @classmethod
    def from_dict(
        cls,
        raw: Mapping[str, Any],
        *,
        binder: StructBinder | None = None,
        environment: Environment | str | None = None,
    ) -> ConfigContext:
        """Build a :class:`ConfigContext` from a plain Python mapping.

        Primarily used in tests and inline config construction. The mapping
        must resolve to a top-level dictionary (not a list or scalar).

        Args:
            raw: Plain Python mapping of config keys to values.
            binder: Optional :class:`StructBinder` override.
            environment: The environment the configuration serves; resolved
                like :meth:`~loom.core.environment.Environment.resolve` when ``None``.

        Returns:
            A ready-to-use :class:`ConfigContext`.

        Raises:
            InvalidType: If *raw* does not produce a DictConfig.
        """
        from omegaconf import DictConfig, OmegaConf

        cfg = OmegaConf.create(dict(raw))
        if not isinstance(cfg, DictConfig):
            raise InvalidType(f"Config must be a mapping, got {type(cfg).__name__}")
        return cls(cfg, binder=binder, environment=environment)

    def has(self, key: str | ConfigSection) -> bool:
        """Return ``True`` if the dot-separated *key* exists in the config.

        Args:
            key: Dot-separated path (e.g. ``"streaming.runtime"``).

        Returns:
            ``True`` when the key resolves to a non-null value.
        """
        from omegaconf import OmegaConf

        return OmegaConf.select(self._config, _key_str(key), default=None) is not None

    def raw(self, key: str | ConfigSection, default: Any = None) -> Any:
        """Return the value at the dot-separated *key* as written, resolving nothing.

        Interpolations stay as their ``${...}`` text and sections come back
        as plain dicts and lists, so reading a key never calls a resolver.

        Args:
            key: Dot-separated path (e.g. ``"app.rest.auth"``).
            default: Returned when the key is absent.

        Returns:
            The value as written, or *default*.
        """
        node: Any = self.document()
        for part in _key_str(key).split("."):
            if not isinstance(node, dict) or part not in node:
                return default
            node = node[part]
        return node

    def document(self) -> dict[str, Any]:
        """Return the whole configuration as written, resolving nothing, as :meth:`raw` reads it."""
        from omegaconf import OmegaConf

        return cast("dict[str, Any]", OmegaConf.to_container(self._config, resolve=False))

    def reject_retired_sections(self) -> None:
        """Fail when the configuration declares a section loom no longer reads.

        ``database``, ``database.<name>`` and ``persistence`` were replaced by the
        ``stores.<name>`` sections and ``stores.settings``. Reading them next to
        ``stores`` would mix two contracts, so every load refuses them and names
        the replacement. ``lambda`` was replaced by ``services``. The sections are
        read as written: no placeholder resolves.

        Raises:
            ConfigError: Naming every retired key found and its replacement.
        """
        persistence = [
            *retired_database_keys(self.raw("database")),
            *retired_persistence_keys(self.raw("persistence")),
        ]
        problems = [f"{'; '.join(persistence)} (ADR 0008)"] if persistence else []
        problems += retired_lambda_section(self.raw("lambda"))
        if problems:
            raise ConfigError("; ".join(problems))

    @property
    def secrets(self) -> SecretCatalog:
        """The secrets ``secrets`` declares, read once as written.

        Raises:
            ConfigError: When ``secrets`` is invalid
                (see :meth:`~loom.core.config.secrets.SecretCatalog.from_document`).
        """
        return self._secrets.catalog

    @property
    def service(self) -> str | None:
        """The service :meth:`serving` gave this context to; ``None`` for a context none did."""
        return self._service

    def serving(self, service: str | None) -> ConfigContext:
        """This configuration as *service* runs it: its secrets and its store logins.

        Itself when it already serves that one; otherwise a context over the same
        configuration whose secrets open under *service*'s grant. This
        context's grant is kept.

        Args:
            service: The service, by its name under ``services``; the one
                ``app.entry`` names when ``None``.

        Raises:
            ConfigError: When ``secrets`` is invalid or does not declare a
                secret *service* lists.
        """
        services = ServiceSecrets(self.document())
        name = services.served(service)
        grant = services.serving(name)
        self.secrets.require_declared(grant)
        unchanged = grant == self._secrets.grant
        if unchanged and name == self._service:
            return self
        served = ConfigContext(
            self._config,
            binder=self._binder,
            secrets=self._secrets if unchanged else self._secrets.serving(grant),
            environment=self.environment,
        )
        served._service = name
        return served

    def opens_as(self, other: ConfigContext) -> bool:
        """Whether this context opens its secrets exactly as *other* does."""
        return self._secrets is other._secrets

    def open_granted_secrets(self) -> None:
        """Open now every secret the service names, so a missing permission fails at start-up.

        A context that opens every secret, serving no service, opens none here.

        Raises:
            ConfigError: When a secret cannot be read, naming it.
        """
        self._secrets.open_granted()

    def section_optional(self, key: str | ConfigSection, target: type[T]) -> T | None:
        """Extract *key* as *target* when present, otherwise return ``None``.

        Args:
            key: Dot-separated path to the section.
            target: Type to convert the section into.

        Returns:
            Validated instance of *target*, or ``None`` if the key is absent.
        """
        from omegaconf import OmegaConf

        if OmegaConf.select(self._config, _key_str(key), default=None) is None:
            return None
        return self.section(key, target)

    def section_or_default(
        self,
        key: str | ConfigSection,
        target: type[T],
        default: T,
    ) -> T:
        """Extract *key* as *target* when present, otherwise return *default*.

        Args:
            key: Dot-separated path to the section.
            target: Type to convert the section into.
            default: Fallback value when the section is absent.

        Returns:
            Validated instance of *target*, or *default* when absent.
        """
        resolved = self.section_optional(key, target)
        return default if resolved is None else resolved

    def positive_seconds(self, key: str, default: float) -> float:
        """Read *key* as a finite number of seconds above zero, or *default* when absent.

        Args:
            key: Dot-separated path to the value.
            default: Seconds when the key is absent.

        Returns:
            The seconds.

        Raises:
            ConfigError: When the value is not a finite number above zero.
        """
        seconds = self.section_or_default(key, float, default)
        try:
            return msgspec.convert(seconds, PositiveSeconds)
        except msgspec.ValidationError as error:
            raise ConfigError(f"{key} must be a finite number above zero, got {seconds}") from error

    def section(self, key: str | ConfigSection, target: type[T]) -> T:
        """Extract and validate a typed config section by dot-path.

        A key naming a scalar leaf (``"api.token"``) converts that value.

        Args:
            key: Dot-separated path (e.g. ``"database"``, ``"services.cache"``
                or ``"api.token"``).
            target: Type to convert the section into.

        Returns:
            Validated instance of *target*.

        Raises:
            ConfigError: If the key is absent or the section fails validation.
            SecretFieldError: When a secret reaches a field that would hold
                it as plain text, naming its key.
        """
        path = _key_str(key)
        return convert_section(self._bound(path), path, target, environment=self.environment)

    def convert(
        self,
        target: type[T],
        *,
        path: str | ConfigSection = "",
        **overrides: object,
    ) -> T:
        """Instantiate *target* from a config section merged with *overrides*.

        *overrides* take precedence over YAML values. Omit *path* to rely
        entirely on *overrides*.

        Args:
            target: Class to instantiate.
            path: Dot-separated config path. Omit for override-only bindings.
            **overrides: Explicit keyword values applied after YAML values.

        Returns:
            Fully constructed instance of *target*.

        Raises:
            ConfigError: If a required field is missing or type conversion fails.
        """
        raw: dict[str, object] = self.section(path, dict) if path else {}
        return self._binder.convert(target, {**raw, **overrides}, environment=self.environment)

    def resolve(self, binding: ConfigBinding) -> object:
        """Materialize a :class:`~loom.core.config.ConfigBinding` into a live object.

        Delegates to :meth:`convert` using the binding's declared path and overrides.
        Compilers and bootstrap code that operate on pre-declared bindings use
        this method rather than calling :meth:`convert` with unpacked fields.

        Args:
            binding: Deferred binding declaration (from
                :meth:`~loom.core.config.Configurable.from_config` or
                :meth:`~loom.core.config.Configurable.configure`).

        Returns:
            Instantiated ``binding.target``.

        Raises:
            ConfigError: If resolution or type conversion fails.
        """
        return self.convert(binding.target, path=binding.config_path, **binding.overrides)

    def _bound(self, key: str) -> Any:
        """The resolved value at *key*, each secret reference bound to this context's secrets."""
        return self._secrets.bound(resolved_node(self._config, key))


def _key_str(key: str | ConfigSection) -> str:
    """Return the canonical dotted path string for a config key."""
    return str(key)


__all__ = ["ConfigContext"]
