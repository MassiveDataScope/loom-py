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

In a deployed environment an override may set only an allowlisted key: the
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
local and test any leaf may be overridden. ``config`` itself can never
be overridden, in any environment.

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
from collections.abc import Sequence
from dataclasses import dataclass, field
from operator import attrgetter
from typing import TYPE_CHECKING, Any, Final, Self

from loom.core.config.errors import ConfigError
from loom.core.config.event import ConfigEvent, ConfigKey
from loom.core.config.keys import INTERPOLATION, ConfigSection
from loom.core.config.loader import config_strings
from loom.core.environment import Environment, process_variables
from loom.core.environment_variables import OVERRIDE_PREFIX

if TYPE_CHECKING:
    from omegaconf import DictConfig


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
    ("stores", "settings", "encryption"),
    ("aws",),
    ("sqs", "queues"),
    (ConfigSection.SERVICES, "*", "trigger"),
    (ConfigSection.SERVICES, "*", "stores"),
    (ConfigSection.SERVICES, "*", "secrets"),
    (ConfigSection.SECRETS,),
    (ConfigSection.SERVICES, "defaults", "lambda", "handler"),
    ("app", "packages"),
    ("app", "entry_points"),
    ("app", "agents"),
)
"""Keys no ``config.overridable`` entry may open, with everything below them; ``*`` is any level.

``config`` and ``checks`` are read as written, so the files cannot route them to
the environment any other way. ``stores.settings.cursors`` decides whether, and with
which key, cursor tokens are signed, ``stores.settings.encryption`` which keys seal
encrypted fields, ``aws`` and ``sqs.queues`` where AWS calls and jobs go, a
service's ``trigger`` what invokes it, which job runs and as whom, its ``stores``
and ``secrets`` what it is given access to, ``secrets`` where each secret is kept,
``services.defaults.lambda.handler`` the code every service runs and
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
"""Keys a ``LOOM__`` variable may set in a deployed environment; ``*`` is one level."""
_SHARED_STORE_SETTINGS: Final = tuple(ConfigSection.STORES_SETTINGS.split("."))
_KNOWN_SECTIONS: Final = frozenset(str(key).split(".", 1)[0] for key in ConfigSection)


@dataclass(frozen=True, slots=True)
class ApplicationOverrides:
    """The ``LOOM__*`` variables of the process and the environment deciding what they set."""

    environment: Environment
    variables: dict[str, str] = field(repr=False)

    @classmethod
    def from_process(cls, environment: Environment | str | None = None) -> Self:
        """Read the override variables of the running process.

        Args:
            environment: Environment deciding which keys an override may set,
                resolved like :meth:`~loom.core.environment.Environment.resolve`
                when ``None``.
        """
        return cls(Environment.resolve(environment), process_variables.override_variables())

    def apply(self, config: DictConfig) -> DictConfig:
        """Merge the variables into *config*, loaded from the files as written.

        Raises:
            ConfigError: When ``config.overridable`` is not a literal list of
                dotted keys or an entry opens a protected key, checked at every
                load; or when a ``LOOM__*`` variable names no known section, a
                key off the allowlist in a deployed environment or ``config``,
                has an empty or malformed level, collides with another variable,
                replaces a declared structure, reaches inside an interpolated
                key, holds ``${``, or does not parse or merge. The error names
                the variable, never the value.
        """
        from omegaconf import OmegaConf

        written = OmegaConf.to_container(config, resolve=False)
        allowlist = _Allowlist.declared_in(written)
        overrides = [
            _VariableOverride.from_variable(name, value, written)
            for name, value in self.variables.items()
        ]
        _VariableOverride.refuse_collisions(overrides)
        for override in overrides:
            if override.sets_allowlist:
                raise ConfigError(
                    f"{override.name} overrides {override.key!r}; {_ALLOWLIST_KEY} is declared "
                    "only in the configuration files, where it is reviewed"
                )
            if self.environment.is_deployed:
                allowlist.require(override, self.environment)
        ordered = sorted(overrides, key=attrgetter("key"))
        for override in ordered:
            if self.environment.is_deployed:
                override.refuse_import(self.environment)
            config = override.merge_into(config)
        if ordered:
            _logger.warning(
                ConfigEvent.KEYS_OVERRIDDEN,
                extra={ConfigKey.KEYS: [override.key for override in ordered]},
            )
        return config


@dataclass(frozen=True, slots=True)
class _VariableOverride:
    """One environment variable and the configuration leaf it sets."""

    name: str
    key: str
    value: str = field(repr=False)

    @classmethod
    def from_variable(cls, name: str, value: str, written: Any) -> Self:
        """Resolve the variable against the configuration files as written."""
        levels = cls._parse_override_levels(name)
        keys, node = cls._walk_override_path(written, name, levels)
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
        return cls(name, key, value)

    @staticmethod
    def _parse_override_levels(name: str) -> list[str]:
        """The levels of the variable *name*, each letters, digits and underscores."""
        levels = name[len(OVERRIDE_PREFIX) :].split(_SEPARATOR)
        if not all(_LEVEL.fullmatch(level) for level in levels):
            raise ConfigError(
                f"{name} has an empty or malformed level; a level is letters, digits and "
                "underscores, separated by '__'"
            )
        return levels

    @staticmethod
    def _walk_override_path(written: Any, name: str, levels: list[str]) -> tuple[list[str], Any]:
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

    @classmethod
    def refuse_collisions(cls, overrides: Sequence[Self]) -> None:
        """Refuse overrides that name the same key or a key and its ancestor."""
        ordered = sorted(overrides, key=lambda override: override.key.casefold())
        for first, second in zip(ordered, ordered[1:], strict=False):
            folded, other_folded = first.key.casefold(), second.key.casefold()
            if folded == other_folded or other_folded.startswith(f"{folded}."):
                raise ConfigError(
                    f"{first.name} and {second.name} set the same key or one inside the other"
                )

    @property
    def sets_allowlist(self) -> bool:
        """Whether the override targets the section that declares the allowlist."""
        return self.key.split(".", 1)[0].casefold() == _ALLOWLIST_SECTION

    @property
    def layer(self) -> DictConfig:
        """The dotlist layer holding this override's single literal leaf.

        Raises:
            ConfigError: When the value does not parse, holds an interpolation or sets a mapping.
        """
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

    def refuse_import(self, environment: Environment) -> None:
        """Refuse a job service import reference in a deployed environment."""
        layer = self.layer
        from omegaconf import OmegaConf

        parsed = config_strings(OmegaConf.to_container(layer, resolve=False))
        if self.key.casefold() == "app.job_service" and any(":" in text for _, text in parsed):
            raise ConfigError(
                f"{self.name} sets {self.key!r} to a module:Class reference, which is refused in "
                f"{str(environment)!r}: set it in the reviewed configuration files"
            )

    def merge_into(self, config: DictConfig) -> DictConfig:
        """Merge this override into the configuration."""
        from omegaconf import OmegaConf
        from omegaconf.errors import OmegaConfBaseException

        layer = self.layer
        try:
            merged: Any = OmegaConf.merge(config, layer)
        except OmegaConfBaseException:
            raise ConfigError(f"{self.name} does not merge into {self.key!r}") from None
        result: DictConfig = merged
        return result


@dataclass(frozen=True, slots=True)
class _Allowlist:
    """The keys environment variables may set in a deployed environment."""

    entries: tuple[str, ...]

    @classmethod
    def declared_in(cls, written: Any) -> Self:
        """Validate the written allowlist and extend the built-in operational keys."""
        section = written.get(_ALLOWLIST_SECTION) if isinstance(written, dict) else None
        entries = section.get(_ALLOWLIST_FIELD, []) if isinstance(section, dict) else []
        valid = isinstance(entries, list) and all(
            isinstance(entry, str) and _ENTRY.fullmatch(entry) for entry in entries
        )
        if not valid:
            raise ConfigError(
                f"{_ALLOWLIST_KEY} must be a literal list of dotted keys, "
                "'*' standing for one level"
            )
        for entry in entries:
            cls._refuse_protected(entry)
        return cls((*OVERRIDABLE, *entries))

    @staticmethod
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
                "first level, checks, config, stores.settings.cursors, "
                "stores.settings.encryption, aws, sqs.queues, "
                "services.*.trigger, services.*.stores, services.defaults.lambda.handler or "
                "app.packages"
            )

    def require(self, override: _VariableOverride, environment: Environment) -> None:
        """Refuse an override absent from the effective allowlist."""
        levels = override.key.casefold().split(".")
        shared = levels[: len(_SHARED_STORE_SETTINGS)] == list(_SHARED_STORE_SETTINGS)
        for entry in self.entries:
            parts = entry.casefold().split(".")
            if len(parts) == len(levels) and all(
                part in ("*", level) for part, level in zip(parts, levels, strict=True)
            ):
                if shared and parts[1] == "*":
                    continue
                return
        reason = (
            f"; {ConfigSection.STORES_SETTINGS} holds the settings every store shares and is no "
            "store, so no 'stores.*' entry opens it"
            if shared
            else ""
        )
        raise ConfigError(
            f"{override.name} sets {override.key!r}, which is not overridable in "
            f"{str(environment)!r}: loom allows its operational keys and those listed under "
            f"{_ALLOWLIST_KEY} in the "
            f"reviewed configuration files{reason}"
        )


def _holds_mapping(node: Any) -> bool:
    """Whether *node* is a mapping or a list holding one, at any depth."""
    if isinstance(node, dict):
        return True
    return isinstance(node, list) and any(_holds_mapping(item) for item in node)


def _declared(node: Any, level: str) -> str:
    if isinstance(node, dict):
        for key in node:
            if str(key).casefold() == level.casefold():
                return str(key)
    return level.lower()


__all__ = ["OVERRIDABLE", "ApplicationOverrides"]
