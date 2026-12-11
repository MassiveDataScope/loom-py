"""The store catalog: the ``stores.<name>`` sections and the store each model belongs to.

Each ``stores.<name>`` section declares one store: its ``backend``, one of the
names registered in the ``loom.stores.plugins`` entry-point group, and
the connection that the plugin reads. A connection-only store
(:data:`CONNECTION_ONLY_BACKENDS`, ``clickhouse``) is no store plugin:
it serves no model and no repository, never joins a unit of work, and only
hands its connection to the streaming and ETL sinks that name it. A model
declares ``__store__``; without it, it belongs to :data:`DEFAULT_STORE`.

``stores.settings`` is no store: it holds the settings every store shares, one
member of :class:`StoreSetting` per key. A store takes no ``settings`` of its own.

Loading the catalog resolves nothing but each ``backend``: a deploy check or
CI can load it without the secrets the connections name. A store resolves
the rest of its section, and its capabilities, the first time they are read.
"""

from __future__ import annotations

import functools
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final, Generic, NewType, TypeVar, cast

from loom.core.config import (
    ConfigContext,
    ConfigError,
    ConfigSection,
    reject_retired_keys,
    reject_retired_sections,
)
from loom.core.config.loader import convert_section
from loom.core.connections import ConnectionSettings
from loom.core.errors import InvalidType, InvalidValue
from loom.core.model import BaseModel
from loom.core.model.introspection import ModelDeclaration
from loom.core.plugins.entrypoints import (
    EntryPointNotFoundError,
    InstalledEntryPoints,
    MissingDependency,
)
from loom.core.symbols import qualified_name

if TYPE_CHECKING:
    from loom.core.stores.plugin import StorePlugin

T = TypeVar("T")
ModelType = TypeVar("ModelType", bound=type)

PLUGIN_ENTRY_POINT_GROUP: Final = "loom.stores.plugins"
"""Entry point group store plugins register under."""

StoreKey = NewType("StoreKey", str)
"""Name of a store: the ``<name>`` of its ``stores.<name>`` section."""

DEFAULT_STORE: Final = StoreKey("default")
"""The store of every model that declares no ``__store__``."""

DEFAULT_STORE_PATH: Final = f"{ConfigSection.STORES}.{DEFAULT_STORE}"
"""Dotted path of the default store's section, for messages about a store none names."""

BACKEND_KEY: Final = "backend"
"""The key of a store section naming its plugin."""

SETTINGS_KEY: Final = "settings"
"""The reserved store name holding the shared settings, and the key of a store's own settings."""

SQLALCHEMY_BACKEND: Final = "sqlalchemy"
"""The plugin whose stores hold a relational database section."""

CLICKHOUSE_BACKEND: Final = "clickhouse"
"""The connection-only kind of a ClickHouse store."""

NONE_BACKEND: Final = "none"
"""The plugin that persists nothing."""

CONNECTION_ONLY_BACKENDS: Final = frozenset({CLICKHOUSE_BACKEND})
"""Store kinds that only hold a connection: no model, no repository, no unit of work."""

_RETIRED_ATTRIBUTE: Final = "__database__"
_KEY_PATTERN: Final = re.compile(r"[A-Za-z_]\w*", re.ASCII)


class StoreSetting(StrEnum):
    """A key of ``stores.settings``: a setting every store shares.

    Each one is global: no store overrides it.
    """

    CURSORS = "cursors"
    ROLLBACK_TIMEOUT = "rollback_timeout"

    @property
    def path(self) -> str:
        """Dotted path of the key in the configuration."""
        return f"{ConfigSection.STORES_SETTINGS}.{self.value}"

    @classmethod
    def check_section(cls, shared: object) -> None:
        """Fail unless ``stores.settings`` is a mapping of store settings.

        Args:
            shared: The ``stores.settings`` value as written.

        Raises:
            ConfigError: When it is no mapping, or holds a key that is no store
                setting, naming the key; a ``backend`` key says the section is no store.
        """
        if not isinstance(shared, Mapping):
            raise ConfigError(
                f"{ConfigSection.STORES_SETTINGS} must map each store setting to its value"
            )
        known = {setting.value for setting in cls}
        for name in shared:
            if name == BACKEND_KEY:
                raise ConfigError(
                    f"{ConfigSection.STORES_SETTINGS} is reserved for the shared settings and "
                    f"declares no store: remove {BACKEND_KEY!r}, or name the store otherwise"
                )
            if name not in known:
                raise ConfigError(
                    f"{ConfigSection.STORES_SETTINGS}.{name} is not a store setting; "
                    f"the keys are {', '.join(sorted(known))}"
                )


@dataclass(frozen=True, slots=True, kw_only=True)
class StoreCapabilities:
    """Capabilities of a configured store."""

    can_serve_models: bool
    """Whether the store can serve model repositories."""
    is_transactional: bool
    """Whether its unit of work can roll back."""


MODELS_ONLY: Final = StoreCapabilities(can_serve_models=True, is_transactional=False)
"""A store that serves models, without rollback; the conservative default
of a plugin that does not describe itself."""

NO_CAPABILITIES: Final = StoreCapabilities(can_serve_models=False, is_transactional=False)
"""A store that supports none of them: ``none``, or a connection-only kind."""


@dataclass(frozen=True)
class StoreSpec:
    """One declared store.

    Args:
        key: The store's name.
        backend: Name of the store plugin serving it, or of a
            connection-only kind (:data:`CONNECTION_ONLY_BACKENDS`).
        config: The whole configuration, against which the section's
            interpolations resolve.
        installed: The entry points the store's plugin resolves from.
    """

    key: StoreKey
    backend: str
    config: ConfigContext
    installed: InstalledEntryPoints = field(compare=False, repr=False)

    @classmethod
    def _from_config(
        cls, ctx: ConfigContext, key: StoreKey, *, installed: InstalledEntryPoints
    ) -> StoreSpec:
        """Build the spec of store *key*, whose plugin is in *installed* or connection-only.

        Raises:
            ConfigError: When the plugin is missing or not registered, or the
                default store is connection-only.
        """
        path = _path(key)
        if ctx.has(f"{path}.{SETTINGS_KEY}"):
            raise ConfigError(
                f"{path}.{SETTINGS_KEY} is not supported: a store takes no settings of its own, "
                f"the shared ones live under {ConfigSection.STORES_SETTINGS}"
            )
        backend = ctx.section_or_default(f"{path}.{BACKEND_KEY}", str, "")
        if not backend:
            raise ConfigError(f"{path}.{BACKEND_KEY} is missing: name the store's plugin")
        connection_only = backend in CONNECTION_ONLY_BACKENDS
        registered = installed.names(PLUGIN_ENTRY_POINT_GROUP)
        if not connection_only and backend not in registered:
            kinds = ", ".join(sorted(CONNECTION_ONLY_BACKENDS))
            raise ConfigError(
                f"{path}.{BACKEND_KEY}: {cls._describe_unknown_plugin(backend, registered)} "
                f"Connection-only stores: {kinds}."
            )
        if connection_only and key == DEFAULT_STORE:
            raise ConfigError(
                f"{path}.{BACKEND_KEY} is {backend!r}, a connection-only store that "
                "serves no model; declare the application's store plugin there"
            )
        return cls(key=key, backend=backend, config=ctx, installed=installed)

    @staticmethod
    def _describe_unknown_plugin(name: str, registered: tuple[str, ...]) -> str:
        """Say that no store plugin is registered under *name*, listing the *registered* ones."""
        if not registered:
            return f"Unknown store plugin {name!r}. No store plugins are registered."
        return f"Unknown store plugin {name!r}. Registered store plugins: {', '.join(registered)}."

    @staticmethod
    def _resolve_plugin_named(
        name: str, *, installed: InstalledEntryPoints, path: str | None
    ) -> StorePlugin:
        """Build the plugin *installed* registers under *name*, which *path* names when given.

        Raises:
            ConfigError: When no plugin is registered under *name* (the message
                lists the registered names), or the plugin needs a third-party
                module that is not installed, naming *path*, the module and the
                extras that provide it.
            ModuleNotFoundError: When a module of loom itself is missing.
            DuplicateEntryPointError: When several distributions register *name*.
        """
        try:
            target = installed.load(PLUGIN_ENTRY_POINT_GROUP, name, on_duplicate="error")
        except EntryPointNotFoundError as exc:
            raise ConfigError(StoreSpec._describe_unknown_plugin(name, exc.available)) from exc
        except ModuleNotFoundError as exc:
            entry = installed.select(PLUGIN_ENTRY_POINT_GROUP, name, on_duplicate="error")
            missing = None if entry is None else MissingDependency.from_import_error(exc, entry)
            if missing is None:
                raise
            owner = f"{path}: " if path else ""
            raise ConfigError(f"{owner}store plugin {name!r} {missing.describe()}") from exc
        return cast("type[StorePlugin]", target)()

    @property
    def backend_path(self) -> str:
        """Dotted path of the key naming the store's plugin, for error messages."""
        return f"{self.path}.{BACKEND_KEY}"

    def resolve_plugin(self) -> StorePlugin:
        """Build the plugin the store names.

        Raises:
            ConfigError: When no plugin is registered under that name (the
                message lists the registered ones), or it needs a third-party
                module that is not installed, naming the store's path, the
                module and the extras that provide it.
            ModuleNotFoundError: When a module of loom itself is missing.
            DuplicateEntryPointError: When several distributions register the name.
        """
        return self._resolve_plugin_named(
            self.backend, installed=self.installed, path=self.backend_path
        )

    @functools.cached_property
    def capabilities(self) -> StoreCapabilities:
        """What the store supports, asked of its plugin on first read and kept.

        A connection-only store has fixed capabilities; every other store asks
        its plugin's required ``capabilities`` method.

        Raises:
            ConfigError: When the plugin does not implement ``capabilities``.
        """
        if self.backend in CONNECTION_ONLY_BACKENDS:
            return NO_CAPABILITIES
        backend = self.resolve_plugin()
        if not callable(getattr(backend, "capabilities", None)):
            raise ConfigError(
                f"store plugin {self.backend!r} ({type(backend).__qualname__}) serving "
                f"{self.path} does not implement the required method 'capabilities'"
            )
        return backend.capabilities(self)

    @property
    def path(self) -> str:
        """Dotted path of the store's section, for error messages."""
        return _path(self.key)

    @functools.cached_property
    def _resolved(self) -> dict[str, Any]:
        """The section without ``backend``, resolved on first read and kept."""
        resolved = self.config.section(self.path, dict)
        resolved.pop(BACKEND_KEY, None)
        return resolved

    def section(self) -> dict[str, Any]:
        """Return a copy of the resolved section without ``backend``.

        It is what the plugin decodes.

        Raises:
            ConfigError: When an interpolation of the section does not resolve.
        """
        return dict(self._resolved)

    def decode(self, target: type[T]) -> T:
        """Decode :meth:`section` into *target*, as a section of the configuration decodes.

        A connection type's retired keys fail first, naming their replacement.

        Raises:
            ConfigError: When the section holds a retired key, does not
                resolve or fails validation, naming the store's path.
        """
        if isinstance(target, type) and issubclass(target, ConnectionSettings):
            reject_retired_keys(self._resolved, self.path, target)
        return convert_section(self._resolved, self.path, target)


@dataclass(frozen=True, slots=True)
class StoreCatalog:
    """Every store the configuration declares, by key, in declaration order.

    Args:
        specs: The declared stores; empty when there is no ``stores`` section.
        installed: The entry points the store plugins resolve from; every spec holds the same.

    Raises:
        InvalidValue: When a spec resolves from other entry points, naming its store.
    """

    specs: Mapping[StoreKey, StoreSpec]
    installed: InstalledEntryPoints = field(compare=False, repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "specs", MappingProxyType(dict(self.specs)))
        for key, spec in self.specs.items():
            if spec.installed is not self.installed:
                raise InvalidValue(
                    f"store {key!r} resolves its plugin from other entry points than its catalog"
                )

    @classmethod
    def from_config(cls, ctx: ConfigContext, *, installed: InstalledEntryPoints) -> StoreCatalog:
        """Read the ``stores`` section of *ctx* into a catalog.

        A composition loads it once and shares it: the plugins, the sinks and
        the container read that one catalog.

        Args:
            ctx: The application configuration.
            installed: The entry points the store plugins resolve from.

        Returns:
            The declared stores; an empty catalog without a ``stores`` section.

        Raises:
            ConfigError: When the configuration declares a retired persistence
                key (``database``, ``persistence``, ...), ``stores`` or
                one of its entries is not a mapping, a key is not a store key, a store declares
                no ``backend``, or one that is neither a registered store plugin
                nor a connection-only kind, :data:`DEFAULT_STORE` is
                connection-only, ``stores.settings`` holds a key that is no store
                setting, or a store declares its own ``settings``.
        """
        reject_retired_sections(ctx)
        written = ctx.raw(ConfigSection.STORES)
        if written is None:
            return cls(specs={}, installed=installed)
        if not isinstance(written, Mapping):
            raise ConfigError(f"{ConfigSection.STORES} must map each store name to its section")
        specs: dict[StoreKey, StoreSpec] = {}
        for name, section in written.items():
            if name == SETTINGS_KEY:
                StoreSetting.check_section(section)
                continue
            key = _store_key(name, owner=f"{ConfigSection.STORES} key")
            if not isinstance(section, Mapping):
                raise ConfigError(
                    f"{_path(key)} must be a mapping holding the store's backend and connection"
                )
            specs[key] = StoreSpec._from_config(ctx, key, installed=installed)
        return cls(specs=specs, installed=installed)

    def resolve_plugin(self, key: StoreKey, *, default: str) -> StorePlugin:
        """Build the plugin serving store *key*: the one it declares, else *default*.

        Args:
            key: The store's name.
            default: Name of the plugin serving a store the catalog does not declare.

        Raises:
            ConfigError: As :meth:`StoreSpec.resolve_plugin`; for an undeclared
                store the message names no path.
        """
        spec = self.specs.get(key)
        if spec is None:
            return StoreSpec._resolve_plugin_named(default, installed=self.installed, path=None)
        return spec.resolve_plugin()

    def require(self, key: str, *, backend: str | None = None, purpose: str) -> StoreSpec:
        """Return the store *key*, which *purpose* needs, served by *backend* when given.

        Args:
            key: The store's name.
            backend: The plugin the store must declare; ``None`` takes any.
            purpose: Who needs the store, for the message (``"the 'mongo' backend"``).

        Raises:
            ConfigError: When the store is not declared, or declares another plugin.
        """
        spec = self.specs.get(StoreKey(key))
        if spec is None:
            raise ConfigError(f"{purpose} needs {_path(key)}, which is not declared")
        if backend is not None and spec.backend != backend:
            raise ConfigError(
                f"{spec.path}.{BACKEND_KEY} is {spec.backend!r}, but {purpose} needs "
                f"{BACKEND_KEY}: {backend}"
            )
        return spec

    def require_installed(self) -> None:
        """Fail unless the plugin of every declared store can be built.

        A connection-only store has no plugin to build and is left out.

        Raises:
            ConfigError: Naming the first store whose plugin is not
                installed, as :meth:`StoreSpec.resolve_plugin`.
        """
        for spec in self.specs.values():
            if spec.backend not in CONNECTION_ONLY_BACKENDS:
                spec.resolve_plugin()

    def served_by(self, backend: str, key: StoreKey) -> StoreSpec:
        """Return the store *key* that *backend* serves.

        Args:
            backend: The plugin the store must declare.
            key: The store's name; a plugin takes it from ``context.store``.

        Raises:
            ConfigError: As :meth:`require`.
        """
        return self.require(key, backend=backend, purpose=f"the {backend!r} backend")

    def models_by_store(
        self, models: Sequence[type[BaseModel]]
    ) -> dict[StoreKey, tuple[type[BaseModel], ...]]:
        """Group *models* by the store each belongs to.

        Args:
            models: The discovered models.

        Returns:
            :data:`DEFAULT_STORE`, declared or not, then every other store
            that holds a model, in declaration order, each with its models in
            the order given.

        Raises:
            ConfigError: When a model declares the retired ``__database__``,
                or belongs to a store the catalog does not declare or to a
                connection-only store, or a store serves one table from two
                models, naming the models and the store.
        """
        groups: dict[StoreKey, list[type[BaseModel]]] = {DEFAULT_STORE: []}
        for model in models:
            key = store_of(model)
            if key != DEFAULT_STORE:
                spec = self.require(key, purpose=f"model {model.__name__}")
                if not spec.capabilities.can_serve_models:
                    raise ConfigError(
                        f"{model.__name__} belongs to store {key!r}, a connection-only "
                        f"{spec.backend} store that serves no model; {spec.path} only hands "
                        "its connection to the sinks that name it"
                    )
            groups.setdefault(key, []).append(model)
        for key, grouped in groups.items():
            StoreModels(key, grouped).refuse_duplicate_tables()
        return {key: tuple(groups[key]) for key in (DEFAULT_STORE, *self.specs) if key in groups}


@dataclass(frozen=True, slots=True)
class StoreModels(Generic[ModelType]):
    """The models served by one store and their table names."""

    store: StoreKey
    models: Sequence[ModelType]

    def index_by_table(self) -> dict[str, ModelType]:
        """Index the models by table.

        Raises:
            ConfigError: If two distinct models serve the same table.
        """
        by_table: dict[str, ModelType] = {}
        self._index_tables(by_table)
        return by_table

    def refuse_duplicate_tables(self) -> None:
        """Refuse two distinct models serving the same table in this store."""
        self._index_tables({})

    def require_membership(self) -> None:
        """Refuse a model outside this compilation's supplied store."""
        for model in self.models:
            model_store = store_of(model)
            if model_store != self.store:
                raise InvalidType(
                    f"{model.__name__} belongs to store {model_store!r}, "
                    f"but compilation is for store {self.store!r}"
                )

    def _index_tables(self, by_table: dict[str, ModelType]) -> None:
        for model in self.models:
            table = ModelDeclaration(model).table_name
            previous = by_table.setdefault(table, model)
            if previous is not model:
                raise ConfigError(
                    f"Store {self.store!r} serves table {table!r} twice: "
                    f"{qualified_name(previous)} and {qualified_name(model)}"
                )


def store_of(model: type[Any]) -> StoreKey:
    """Return the store *model* belongs to: its ``__store__``, else :data:`DEFAULT_STORE`.

    A use case or job without a main model declares its primary store the same way.

    Raises:
        ConfigError: When the model declares the retired ``__database__``, or
            a ``__store__`` that is not a valid store key.
    """
    if hasattr(model, _RETIRED_ATTRIBUTE):
        raise ConfigError(
            f"{model.__name__} declares {_RETIRED_ATTRIBUTE}, which was removed; "
            f"declare {ModelDeclaration.STORE_ATTRIBUTE} instead"
        )
    declared = getattr(model, ModelDeclaration.STORE_ATTRIBUTE, DEFAULT_STORE)
    return _store_key(declared, owner=f"{model.__name__}.{ModelDeclaration.STORE_ATTRIBUTE}")


def store_binding(binding: type[Any], key: StoreKey) -> object:
    """The DI key of store *key*'s *binding*: *binding* itself for the default store.

    The default store's binding stays injectable by type; another store's is
    keyed by ``(binding, key)``.
    """
    return binding if key == DEFAULT_STORE else (binding, key)


def _path(key: str) -> str:
    """Dotted path of the section of store *key*."""
    return f"{ConfigSection.STORES}.{key}"


def _store_key(value: object, *, owner: str) -> StoreKey:
    """Return *value*, which *owner* declares, when it is a valid store key.

    Raises:
        ConfigError: Naming the owner and the value otherwise.
    """
    if not isinstance(value, str) or not _KEY_PATTERN.fullmatch(value):
        raise ConfigError(
            f"{owner} {value!r} is not a store key: "
            "use letters, digits and underscores, not starting with a digit"
        )
    if value == SETTINGS_KEY:
        raise ConfigError(
            f"{owner} {value!r} is reserved: {ConfigSection.STORES_SETTINGS} holds the shared "
            "settings, so no store can take that name"
        )
    return StoreKey(value)


__all__ = [
    "BACKEND_KEY",
    "CLICKHOUSE_BACKEND",
    "CONNECTION_ONLY_BACKENDS",
    "DEFAULT_STORE",
    "DEFAULT_STORE_PATH",
    "MODELS_ONLY",
    "NO_CAPABILITIES",
    "NONE_BACKEND",
    "PLUGIN_ENTRY_POINT_GROUP",
    "SETTINGS_KEY",
    "SQLALCHEMY_BACKEND",
    "StoreCatalog",
    "StoreCapabilities",
    "StoreKey",
    "StoreModels",
    "StoreSetting",
    "StoreSpec",
    "store_binding",
    "store_of",
]
