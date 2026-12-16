"""``LOOM__SECTION__KEY`` variables: the last layer of an application's configuration.

Precedence, lowest first: defaults in code, ``base.yaml`` (or the first
explicit file), the overlay of the environment (or each later file), then
the ``LOOM__*`` variables. A double underscore separates the levels, as in
ASP.NET Core and pydantic-settings: ``LOOM__OBSERVABILITY__LOG__LEVEL``
sets ``observability.log.level``.

Each level is letters, digits and underscores, and matches the key the
configuration already declares at that place, whatever its case; a level the
configuration does not declare is added in lower case, and a section type
that forbids unknown fields refuses it. The first level must name a section
the configuration declares or loom reads
(:class:`~loom.core.config.keys.ConfigSection`); anything else is a startup error
naming the variable. Two variables for the same key, or for a key and one of
its parents, are refused.

An override sets one leaf value. A value that is a mapping, or a list
holding one at any depth, is refused, and so is a target the files declare
that way, whatever the new value (null, a scalar or a list): an override
cannot replace a structure. Lists of scalars are leaves.

In production and staging an override may set only an allowlisted key: the
operational keys loom lists in :data:`OVERRIDABLE` (log levels, worker and
pool sizes, driver timeouts), plus the keys the reviewed files list under
``config.overridable``. Every other key is a startup error naming the
variable. There ``app.job_service`` refuses a ``module:Class`` reference,
which would import code chosen by the environment. An entry is a dotted
key; ``*`` stands for one level but never the first, and an entry inside
``checks`` or ``config`` is refused: both are read as written, so the files
could not route them to the environment otherwise.
The entries are checked at every load, in any environment and with or
without a variable. In
development and test any leaf may be overridden. ``config`` itself can never
be overridden, in any environment.

After validating ``config.overridable``, the loader reads all override keys
in variable order, then checks for collisions and validates key permissions.
It then parses and merges one value at a time in dotted key order.

An allowlisted key also changes every ``${...}`` placeholder in the files
that references it, so the files are reviewed with that in mind; a key the
files set from ``${oc.env:...}`` is controlled by the process environment
because the files chose so.

Values are literals. They parse as an OmegaConf dotlist (YAML 1.1): ``5`` is
an int, ``false``, ``no`` and ``off`` are booleans, ``[a, b]`` is a list,
``{a: 1}`` a mapping, an empty value is null and `` #`` starts a comment;
quote a value to keep it a string (``'"1.10"'``). A list is replaced whole;
its items cannot be addressed one by one. A value holding ``${`` is refused,
so an override cannot reach another variable or a secret; the value is
parsed first and every string in it is checked, so a YAML escape cannot
smuggle one in.

Do not pass secrets through these variables: one line, at WARNING since it is
written before the logger is configured, names every overridden key. This
module never logs or raises with an override's value.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from functools import cached_property
from typing import TYPE_CHECKING, Any, Final, Self, cast

from loom.core.config.context import ConfigContext
from loom.core.config.errors import ConfigError
from loom.core.config.event import ConfigEvent, ConfigKey
from loom.core.config.keys import INTERPOLATION, ConfigSection
from loom.core.config.loader import config_strings, load_config
from loom.core.config.retired import reject_retired_sections
from loom.core.environment import Environment, override_variables, resolve_environment
from loom.core.environment_variables import OVERRIDE_PREFIX

if TYPE_CHECKING:
    from omegaconf import DictConfig

    from loom.core.config.resolver import ConfigResolver

_logger = logging.getLogger(__name__)

_SEPARATOR: Final = "__"
_LEVEL: Final = re.compile(r"\w+", re.ASCII)
_ENTRY: Final = re.compile(r"(\w+|\*)(\.(\w+|\*))*", re.ASCII)
_ALLOWLIST_SECTION: Final = "config"
_ALLOWLIST_FIELD: Final = "overridable"
_ALLOWLIST_KEY: Final = f"{_ALLOWLIST_SECTION}.{_ALLOWLIST_FIELD}"
_PROTECTED: Final = (
    (_ALLOWLIST_SECTION,),
    ("checks",),
    ("stores", "settings", "cursors"),
    ("aws",),
    ("sqs", "queues"),
    ("lambda", "functions", "*", "trigger"),
    ("lambda", "handler"),
    ("app", "packages"),
    ("app", "entry_points"),
    ("app", "agents"),
)
"""Keys no ``config.overridable`` entry may open, with everything below them; ``*`` is any level.

``config`` and ``checks`` are read as written, so the files cannot route them to
the environment any other way. ``stores.settings.cursors`` decides whether, and with
which key, cursor tokens are signed, ``aws`` and ``sqs.queues`` where AWS calls
and jobs go, a Lambda function's ``trigger`` what invokes it, which job runs
and as whom, ``lambda.handler`` the code every function runs and
``app.packages``, ``app.entry_points`` and ``app.agents`` the code it loads: no
per-deploy variable may change them."""

OVERRIDABLE: Final = (
    "app.entry",
    "app.job_service",
    "observability.log.level",
    "observability.log.named_levels.*",
    "celery.worker_concurrency",
    "celery.worker_max_tasks_per_child",
    "celery.worker_prefetch_multiplier",
    "celery.runtime.shutdown_timeout_ms",
    "streaming.runtime.workers_per_process",
    "streaming.runtime.epoch_interval_ms",
    "streaming.runtime.force_shutdown_timeout_ms",
    "sql.connections.*.pool.size",
    "sql.connections.*.executor_threads",
    "sql.connections.*.connect_timeout",
    "sql.connections.*.read_timeout",
    "stores.*.pool.size",
    "stores.*.pool.max_overflow",
    "stores.*.pool.timeout",
    "stores.*.pool.recycle",
    "stores.*.connect_timeout",
    "stores.*.read_timeout",
    "stores.*.max_attempts",
    "storage.dynamodb.pool.size",
    "storage.dynamodb.connect_timeout",
    "storage.dynamodb.read_timeout",
    "storage.dynamodb.max_attempts",
)
"""Keys a ``LOOM__`` variable may set in production and staging; ``*`` is one level."""
_SHARED_STORE_SETTINGS: Final = tuple(ConfigSection.STORES_SETTINGS.split("."))
_KNOWN_SECTIONS: Final = frozenset(str(key).split(".", 1)[0] for key in ConfigSection)


def load_application_config(
    *paths: str,
    resolvers: Sequence[ConfigResolver] = (),
    keyed_collections: Sequence[str] = (),
    environment: Environment | str | None = None,
) -> ConfigContext:
    """Load an application's configuration files, then apply the ``LOOM__*`` variables.

    Args:
        *paths: Files merged left to right, as :func:`load_config` merges them.
        resolvers: Resolvers for ``${name:key}`` placeholders.
        keyed_collections: Dotted paths of the collections merged by key.
        environment: Environment deciding which keys an override may set,
            resolved like :func:`~loom.core.environment.resolve_environment`
            when ``None``.

    Returns:
        The merged configuration.

    Raises:
        ConfigError: When a file cannot be loaded; when ``config.overridable``
            is not a literal list of dotted keys or an entry opens a protected
            key, checked at every load; or when a ``LOOM__*`` variable names
            no known section, a key off the allowlist in a deployed
            environment or ``config``, has an empty or malformed level,
            collides with another variable, replaces a declared structure,
            reaches inside an interpolated key, holds ``${``, or does not
            parse or merge. The error names the variable, never the value.
            Also when the result declares a retired persistence key
            (``database``, ``persistence``, ...), naming its
            ``stores`` replacement.
    """
    config = load_config(*paths, resolvers=resolvers, keyed_collections=keyed_collections)
    resolved = resolve_environment(environment)
    variables = override_variables()

    from omegaconf import OmegaConf

    written = OmegaConf.to_container(config, resolve=False)
    declared = _declared_allowlist(written)
    overrides = _Overrides.read(written, variables)
    context = ConfigContext(overrides.apply(config, resolved, declared))
    reject_retired_sections(context)
    return context


@dataclass(frozen=True)
class _Override:
    """One environment variable, its configuration key, and its raw value."""

    name: str
    key: str
    value: str = field(repr=False)

    @classmethod
    def read(cls, written: Any, name: str, value: str) -> Self:
        """Find the leaf as declared in the files and keep its value unparsed."""
        levels = name[len(OVERRIDE_PREFIX) :].split(_SEPARATOR)
        if not all(_LEVEL.fullmatch(level) for level in levels):
            raise ConfigError(
                f"{name} has an empty or malformed level; a level is letters, digits and "
                "underscores, separated by '__'"
            )
        keys, node = cls._walk_path(written, name, levels)
        section = keys[0]
        if section not in _KNOWN_SECTIONS and not (
            isinstance(written, dict) and section in written
        ):
            raise ConfigError(
                f"{name} names no known configuration section {section!r}; "
                "check the variable for a typo"
            )
        key = ".".join(keys)
        if _holds_mapping(node):
            raise ConfigError(
                f"{name} targets {key!r}, which the files declare as a structure; an override "
                "sets one leaf value"
            )
        return cls(name=name, key=key, value=value)

    @staticmethod
    def _walk_path(written: Any, name: str, levels: list[str]) -> tuple[list[str], Any]:
        """The keys *levels* name in *written*, cased as declared, and the node they reach."""
        node: Any = written
        keys: list[str] = []
        for level in levels:
            if isinstance(node, str) and INTERPOLATION in node:
                raise ConfigError(
                    f"{name} reaches inside {'.'.join(keys)!r}, which is an interpolation; "
                    "override the whole key in the files instead"
                )
            key = _declared(node, level)
            keys.append(key)
            node = node.get(key) if isinstance(node, dict) else None
        return keys, node

    @cached_property
    def layer(self) -> DictConfig:
        """Parse one override into a dotlist layer holding a single literal leaf."""
        from omegaconf import OmegaConf

        try:
            layer = OmegaConf.from_dotlist([f"{self.key}={self.value}"])
            written = OmegaConf.to_container(layer, resolve=False)
        except Exception:
            raise ConfigError(f"{self.name} does not parse as a value for {self.key!r}") from None
        if any(INTERPOLATION in text for _, text in config_strings(written)):
            raise ConfigError(f"{self.name} holds an interpolation; override values are literals")
        leaf: Any = written
        for level in self.key.split("."):
            leaf = leaf[level]
        if _holds_mapping(leaf):
            raise ConfigError(f"{self.name} is or holds a mapping; an override sets one leaf value")
        return layer

    def require_outside_allowlist(self) -> None:
        """Refuse changes to the section that declares the allowlist."""
        if self.key.split(".", 1)[0].casefold() == _ALLOWLIST_SECTION:
            raise ConfigError(
                f"{self.name} overrides {self.key!r}; {_ALLOWLIST_KEY} is declared only in the "
                "configuration files, where it is reviewed"
            )

    def require_allowlisted(self, allowlist: Sequence[str], environment: Environment) -> None:
        """Refuse a key the deployed environment may not override."""
        levels = self.key.casefold().split(".")
        shared = levels[: len(_SHARED_STORE_SETTINGS)] == list(_SHARED_STORE_SETTINGS)
        for entry in allowlist:
            parts = entry.casefold().split(".")
            matches = len(parts) == len(levels) and all(
                part in ("*", level) for part, level in zip(parts, levels, strict=True)
            )
            if matches and not (shared and parts[1] == "*"):
                return
        reason = (
            f"; {ConfigSection.STORES_SETTINGS} holds the settings every store shares and is no "
            "store, so no 'stores.*' entry opens it"
            if shared
            else ""
        )
        raise ConfigError(
            f"{self.name} sets {self.key!r}, which is not overridable in {str(environment)!r}: "
            f"loom allows its operational keys and those listed under {_ALLOWLIST_KEY} in the "
            f"reviewed configuration files{reason}"
        )

    def require_no_import(self, environment: Environment) -> None:
        """Refuse a deployed job service chosen by an import reference."""
        layer = self.layer
        from omegaconf import OmegaConf

        parsed = config_strings(OmegaConf.to_container(layer, resolve=False))
        if self.key.casefold() == "app.job_service" and any(":" in text for _, text in parsed):
            raise ConfigError(
                f"{self.name} sets {self.key!r} to a module:Class reference, which is refused in "
                f"{str(environment)!r}: set it in the reviewed configuration files"
            )

    def merge_into(self, config: DictConfig) -> DictConfig:
        """Merge this override as the last layer of the configuration."""
        layer = self.layer
        from omegaconf import OmegaConf
        from omegaconf.errors import OmegaConfBaseException

        try:
            return cast("DictConfig", OmegaConf.merge(config, layer))
        except OmegaConfBaseException:
            raise ConfigError(f"{self.name} does not merge into {self.key!r}") from None


@dataclass(frozen=True, slots=True)
class _Overrides:
    """The environment overrides for one configuration load."""

    items: tuple[_Override, ...]

    @classmethod
    def read(cls, written: Any, variables: Mapping[str, str]) -> Self:
        """Read every key in variable order, then refuse collisions."""
        overrides = cls(
            tuple(_Override.read(written, name, value) for name, value in variables.items())
        )
        overrides._refuse_collisions()
        return overrides

    def apply(
        self, config: DictConfig, environment: Environment, declared: Sequence[str]
    ) -> DictConfig:
        """Validate all keys before parsing and merging their values in key order."""
        if not self.items:
            return config
        allowlist = (*OVERRIDABLE, *declared)
        for override in self.items:
            override.require_outside_allowlist()
            if environment.is_deployed:
                override.require_allowlisted(allowlist, environment)
        ordered = sorted(self.items, key=lambda override: override.key)
        merged = config
        for override in ordered:
            if environment.is_deployed:
                override.require_no_import(environment)
            merged = override.merge_into(merged)
        _logger.warning(
            ConfigEvent.KEYS_OVERRIDDEN,
            extra={ConfigKey.KEYS: [override.key for override in ordered]},
        )
        return merged

    def _refuse_collisions(self) -> None:
        """Refuse a second override at the same key or below the first one."""
        ordered = sorted(self.items, key=lambda override: override.key.casefold())
        for first, second in zip(ordered, ordered[1:], strict=False):
            folded, other_folded = first.key.casefold(), second.key.casefold()
            if folded == other_folded or other_folded.startswith(f"{folded}."):
                raise ConfigError(
                    f"{first.name} and {second.name} set the same key or one inside the other"
                )


def _holds_mapping(node: Any) -> bool:
    """Whether *node* is a mapping or a list holding one, at any depth."""
    if isinstance(node, dict):
        return True
    return isinstance(node, list) and any(_holds_mapping(item) for item in node)


def _declared_allowlist(written: Any) -> tuple[str, ...]:
    """Return ``config.overridable`` as the files declare it, a literal list of dotted keys."""
    section = written.get(_ALLOWLIST_SECTION) if isinstance(written, dict) else None
    entries = section.get(_ALLOWLIST_FIELD, []) if isinstance(section, dict) else []
    valid = isinstance(entries, list) and all(
        isinstance(entry, str) and _ENTRY.fullmatch(entry) for entry in entries
    )
    if not valid:
        raise ConfigError(
            f"{_ALLOWLIST_KEY} must be a literal list of dotted keys, '*' standing for one level"
        )
    for entry in entries:
        _refuse_protected(entry)
    return tuple(entries)


def _refuse_protected(entry: str) -> None:
    """Refuse an entry with ``*`` first, or one that can match a key under a protected one."""
    levels = entry.casefold().split(".")
    opens_protected = any(
        len(levels) >= len(protected)
        and all(
            part == "*" or level in ("*", part)
            for level, part in zip(levels, protected, strict=False)
        )
        for protected in _PROTECTED
    )
    if levels[0] == "*" or opens_protected:
        raise ConfigError(
            f"{_ALLOWLIST_KEY} entry {entry!r} opens a key no override may set: '*' as the "
            "first level, checks, config, stores.settings.cursors, aws, sqs.queues, "
            "lambda.functions.*.trigger, lambda.handler or app.packages"
        )


def _declared(node: Any, level: str) -> str:
    """Return the declared spelling of a level, or lowercase for a new key."""
    if isinstance(node, dict):
        for key in node:
            if str(key).casefold() == level.casefold():
                return str(key)
    return level.lower()


__all__ = ["OVERRIDABLE", "load_application_config"]
