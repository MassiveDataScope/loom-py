"""Configuration loader backed by omegaConf.

omegaConf is the single source of truth for configuration.  It reads and
merges YAML files, resolves ``${oc.env:VAR}`` interpolations, and returns a
live :class:`omegaconf.DictConfig`.  The framework does **not** impose any
particular shape on the config — the user owns the structure.

For sections that benefit from strict typing, use
:meth:`~loom.core.config.ConfigContext.section` to
extract and validate a subtree into a user-defined struct or dataclass via
``msgspec.convert``.

Cloud URIs
----------
:meth:`~loom.core.config.ConfigContext.from_yaml` accepts cloud storage URIs (``s3://``, ``gs://``,
``abfss://``, ``r2://`` …) in addition to local filesystem paths.  Cloud
files are fetched via ``fsspec`` at parse time, which means the config is
always resolved against the current state of object storage — no baking
into images or wheels.

Cloud files honour the ``includes`` directive exactly like local files:
relative entries resolve against the including URI, and entries may point
to any scheme.

Custom resolvers
----------------
Pass :class:`~loom.core.config.resolver.ConfigResolver` implementations to
resolve ``${prefix:key}`` placeholders at parse time::

    config = ConfigContext.from_yaml("s3://bucket/prod.yaml", resolvers=[RegionResolver()])

A secret is not read with a resolver of its own: it is declared under
``secrets`` and read by its name, ``${secrets:<name>}`` (see
:mod:`loom.core.config.secret_reads`). Every file is held to that as written,
before its ``includes`` resolve.

YAML ``includes`` directive
---------------------------
A config file may declare a top-level ``includes`` list to merge other
files before its own values.  Entries are resolved relative to the declaring
file, on any scheme, and may be globs (``*``, ``?``, ``[``); glob matches
are merged in lexicographic order of their resolved path.  The declaring
file always takes precedence over its includes.  Includes are resolved
recursively; circular references and entries matching no file raise
:class:`ConfigError`.

Example::

    includes:
      - base.yaml
      - tables/*.yaml
      - s3://bucket/shared.yaml

    app:
      name: my-service

Load explicit layers left-to-right::

    config = ConfigContext.from_yaml("config/base.yaml", "config/production.yaml")

Typed sections
--------------
:meth:`~loom.core.config.ConfigContext.section` binds a subtree to a user-defined type::

    class DatabaseConfig(msgspec.Struct, kw_only=True):
        url: str
        pool_size: int = 5

    db = config.section("database", DatabaseConfig)

Keyed collections
-----------------
``keyed_collections=`` names dotted paths whose mapping form merges by key across the
files of an ``includes`` composition.  A key declared by two files of the
same composition, or a list form mixed with a mapping form, raises
:class:`ConfigError` naming the files involved.  Explicit layers passed to
:meth:`~loom.core.config.ConfigContext.from_yaml` override keys as usual; only the form mismatch is
reported across them::

    config = ConfigContext.from_yaml("config/app.yaml", keyed_collections=("storage.tables",))
"""

from __future__ import annotations

import inspect
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, NamedTuple, TypeVar, cast

import msgspec

from loom.core.config._includes import (
    canonical_key,
    expand_include,
    failure_detail,
    is_cloud_uri,
    parse_failure_detail,
    read_text,
    resolve_include,
)
from loom.core.config._interpolations import config_strings as config_strings
from loom.core.config.convert import convert_config
from loom.core.config.errors import ConfigError, SecretFieldError
from loom.core.config.keys import INTERPOLATION, ConfigSection
from loom.core.config.secret_reads import INCLUDES_KEY, SECRET_NAMES, SecretReads

if TYPE_CHECKING:
    from omegaconf import DictConfig

    from loom.core.config.resolver import ConfigResolver
    from loom.core.environment import Environment

T = TypeVar("T")

Provenance = dict[str, dict[str, str]]
"""Keyed path -> key -> file declaring that key."""


class _Layer(NamedTuple):
    """One loaded file: its label, config and the provenance of its keyed entries."""

    label: str
    cfg: Any
    provenance: Provenance


class _LoadState:
    """Load one configuration, sharing a cache across its files and includes."""

    def __init__(self, keyed_collections: Sequence[str]) -> None:
        self.omega_conf = self.require_omegaconf()
        self.keyed_collections = keyed_collections
        self.cache: dict[str, _Layer] = {}

    @classmethod
    def load(
        cls,
        config_files: Sequence[str],
        resolvers: Sequence[ConfigResolver],
        keyed_collections: Sequence[str],
    ) -> DictConfig:
        """Register resolvers, load the explicit layers, and merge them in order.

        Across explicit layers, later declarations of the same key override
        earlier ones. Each keyed collection must use one form throughout.
        """
        if not config_files:
            raise ConfigError("load_config requires at least one config file.")

        state = cls(keyed_collections)
        state._register_resolvers(resolvers)
        layers = [state._load_file(path, path, set()) for path in config_files]
        for path in state.keyed_collections:
            state._check_form(path, layers)
        return cast("DictConfig", state._merge_layers(layers))

    def _load_file(self, uri: str, label: str, seen: set[str]) -> _Layer:
        """Load a YAML file from any scheme, resolving its ``includes`` recursively.

        Args:
            uri: Local path or cloud URI of the YAML file.
            label: Text naming the file in error messages: the path as passed to
                :func:`load_config`, or the include entry as written in YAML.
            seen: Canonical keys of the files already in the call stack, used to
                detect circular references.

        Returns:
            The file label, its merged :class:`omegaconf.DictConfig` (includes
            merged in, ``includes`` key stripped) and the provenance of every
            keyed entry reachable from it.

        Raises:
            ConfigError: On missing file, fetch failure, parse error, unmatched
                include, circular include, duplicate keyed entry, or mixed
                list and mapping forms of a keyed collection.
        """
        key = canonical_key(uri)
        if key in seen:
            raise ConfigError(f"Circular include detected: {label!r} is already being loaded.")
        if key in self.cache:
            return self.cache[key]

        entries, own = self._read_document(uri, label)
        layers = self._load_includes(key, label, entries, seen | {key})
        layers.append(_Layer(label, own, self._own_provenance(label, own)))
        provenance = self._check_keyed(layers)
        self.cache[key] = _Layer(label, self._merge_layers(layers), provenance)
        return self.cache[key]

    def _read_document(self, uri: str, label: str) -> tuple[list[tuple[str, str]], Any]:
        """Read the include entries and the file's own mapping with safe diagnostics.

        The file is held to :meth:`SecretReads.require_by_name` as written,
        before any entry of its ``includes`` resolves.

        Raises:
            ConfigError: Naming the file, when it does not parse, its
                ``includes`` is no list, or it reads a secret other than by
                its name.
        """
        omega_conf = self.omega_conf
        cfg = (
            self._parse_cloud_file(uri, label)
            if is_cloud_uri(uri)
            else self._parse_local_file(uri, label)
        )
        try:
            SecretReads(omega_conf.to_container(cfg, resolve=False)).require_by_name()
            return (
                self._read_include_entries(omega_conf.select(cfg, INCLUDES_KEY, default=None)),
                omega_conf.masked_copy(cfg, [k for k in cfg if k != INCLUDES_KEY]),
            )
        except ConfigError as exc:
            failure = str(exc)
            del cfg
        except Exception as exc:
            failure = parse_failure_detail(exc)
            del cfg
        raise ConfigError(f"Failed to load configuration file {label!r}: {failure}")

    def _load_includes(
        self,
        base: str,
        label: str,
        entries: Sequence[tuple[str, str]],
        seen: set[str],
    ) -> list[_Layer]:
        """Load every file designated by the ``includes`` entries of one file.

        Args:
            base: Canonical key of the file declaring the entries.
            label: Label of the file declaring the entries.
            entries: ``(literal, resolved)`` include entries.
            seen: Canonical keys of the files in the call stack, including the
                declaring file.

        Returns:
            One loaded layer per matched file, in include order and, within a
            glob, in lexicographic order of resolved path.

        Raises:
            ConfigError: Any loading error, naming the entry per :meth:`_expand_include`
                and suffixed with the declaring file's label.
        """
        layers: list[_Layer] = []
        for literal, resolved in entries:
            pattern = resolve_include(base, resolved)
            try:
                for match, match_label in self._expand_include(literal, pattern):
                    layers.append(self._load_file(match, match_label, seen))
            except ConfigError as exc:
                raise ConfigError(f"{exc} (included from {label!r})") from exc
        return layers

    def _parse_cloud_file(self, uri: str, label: str) -> Any:
        """Fetch and parse a YAML file from a cloud URI.

        Args:
            uri: Cloud storage URI.
            label: Text naming the file in error messages.

        Returns:
            Parsed :class:`omegaconf.DictConfig`.

        Raises:
            ConfigError: On fetch failure or parse error.
        """
        try:
            return self.omega_conf.create(self._fetch_cloud_content(uri, label))
        except ConfigError:
            raise
        except Exception as exc:
            failure = parse_failure_detail(exc)
        raise ConfigError(f"Failed to parse config from {label!r}: {failure}")

    def _parse_local_file(self, path: str, label: str) -> Any:
        """Parse a YAML file from the local filesystem.

        Args:
            path: Absolute or relative local path to the YAML file.
            label: Text naming the file in error messages.

        Returns:
            Parsed :class:`omegaconf.DictConfig`.

        Raises:
            ConfigError: On missing file or parse error.
        """
        try:
            return self.omega_conf.load(path)
        except FileNotFoundError as exc:
            raise ConfigError(f"Configuration file not found: {label!r}") from exc
        except Exception as exc:
            failure = parse_failure_detail(exc)
        raise ConfigError(f"Failed to parse configuration file {label!r}: {failure}")

    def _merge_layers(self, layers: Sequence[_Layer]) -> Any:
        """Merge the configs of ``layers`` left-to-right.

        An entry of ``secrets`` is replaced whole by a later layer that
        declares the same secret, never merged key by key: a ``value`` in
        ``local.yaml`` replaces the ``ssm`` of ``base.yaml``.

        Args:
            layers: Loaded layers in precedence order, later overriding earlier.

        Returns:
            The merged :class:`omegaconf.DictConfig`.
        """
        merged = self.omega_conf.create()
        for layer in layers:
            replaced = self._written_mapping(layer.label, layer.cfg, ConfigSection.SECRETS)
            kept = self._written_mapping(layer.label, merged, ConfigSection.SECRETS)
            for name in replaced.keys() & kept.keys():
                del merged[ConfigSection.SECRETS][name]
            merged = self.omega_conf.merge(merged, layer.cfg)
        return merged

    def _own_provenance(self, label: str, cfg: Any) -> Provenance:
        """Record ``label`` as the declaring file of every keyed entry ``cfg`` holds.

        Args:
            label: Label of the file whose own keys are recorded.
            cfg: Config of that file without its includes.

        Returns:
            Provenance covering the keyed paths present as mappings in ``cfg``.
        """
        provenance: Provenance = {}
        for path in self.keyed_collections:
            node = self._select_keyed(label, cfg, path)
            if isinstance(node, dict):
                provenance[path] = dict.fromkeys((str(k) for k in node), label)
        return provenance

    def _check_keyed(self, layers: Sequence[_Layer]) -> Provenance:
        """Validate the keyed collections across the layers of one composition.

        Args:
            layers: Included layers in order, followed by the declaring file.

        Returns:
            The union of the layers' provenance.

        Raises:
            ConfigError: When a key is declared by two files, or the collection
                is a list in one layer and a mapping in another.
        """
        provenance: Provenance = {}
        for path in self.keyed_collections:
            self._check_form(path, layers)
            provenance[path] = self._check_duplicates(path, layers)
        return provenance

    def _check_form(self, path: str, layers: Sequence[_Layer]) -> None:
        """Reject ``path`` being a list in one layer and a mapping in another.

        Args:
            path: Dotted path of the keyed collection.
            layers: Layers to inspect.

        Raises:
            ConfigError: Naming the first file using each form.
        """
        list_file: str | None = None
        mapping_file: str | None = None
        for layer in layers:
            node = self._select_keyed(layer.label, layer.cfg, path)
            if list_file is None and isinstance(node, list):
                list_file = layer.label
            if mapping_file is None and isinstance(node, dict):
                mapping_file = layer.label
        if list_file is None or mapping_file is None:
            return
        raise ConfigError(
            f"{path} is a list in {list_file!r} and a mapping in {mapping_file!r}; "
            "use one form within a composition"
        )

    def _select_keyed(self, label: str, cfg: Any, path: str) -> Any:
        """Select the node at keyed ``path`` in ``cfg`` as written, or ``None`` when absent.

        Raises:
            ConfigError: As :meth:`_written_node`, naming the keyed collection.
        """
        try:
            return self._written_node(cfg, path)
        except ConfigError as exc:
            raise ConfigError(
                f"Cannot read keyed collection {path!r} in {label!r}: {exc}"
            ) from None

    def _written_mapping(self, label: str, cfg: Any, path: str) -> dict[str, Any]:
        """The mapping at ``path`` in ``cfg`` as written; empty when there is none.

        Raises:
            ConfigError: As :meth:`_written_node`, naming the file.
        """
        try:
            node = self._written_node(cfg, path)
        except ConfigError as exc:
            raise ConfigError(f"Cannot read {path!r} in {label!r}: {exc}") from None
        return node if isinstance(node, dict) else {}

    def _written_node(self, cfg: Any, path: str) -> Any:
        """The node at dotted ``path`` in ``cfg`` as plain data, nothing resolved.

        Files load before any service's secrets open, so no value of theirs
        may resolve while they merge.

        Returns:
            The node, or ``None`` when the path is absent.

        Raises:
            ConfigError: When a parent is no mapping, or the node or a parent
                is a placeholder, which no reading as written can follow.
        """
        node: Any = self.omega_conf.to_container(cfg, resolve=False)
        walked: list[str] = []
        for part in path.split("."):
            if node is None:
                return None
            if not isinstance(node, dict):
                raise ConfigError(f"{'.'.join(walked) or 'the file'} is no mapping")
            node = node.get(part)
            walked.append(part)
            if isinstance(node, str) and INTERPOLATION in node:
                raise ConfigError(f"{'.'.join(walked)} is a placeholder: write it as it is")
        return node

    @staticmethod
    def _check_duplicates(path: str, layers: Sequence[_Layer]) -> dict[str, str]:
        """Reject a key of ``path`` declared by two files across ``layers``.

        The same file reached through several include branches counts as one
        declaration.

        Args:
            path: Dotted path of the keyed collection.
            layers: Layers whose provenance is merged.

        Returns:
            Key to declaring file across every layer.

        Raises:
            ConfigError: Naming the key and both declaring files.
        """
        declared: dict[str, str] = {}
        for layer in layers:
            for key, declaring in layer.provenance.get(path, {}).items():
                if declared.get(key, declaring) != declaring:
                    raise ConfigError(
                        f"{path}[{key!r}] is declared in {declared[key]!r} and in {declaring!r}"
                    )
                declared[key] = declaring
        return declared

    def _register_resolvers(self, resolvers: Sequence[ConfigResolver]) -> None:
        """Register the given resolvers with OmegaConf before parsing.

        Each resolver replaces any earlier registration of the same name.
        OmegaConf caches no resolver that receives the configuration root
        (``_root_``); such a resolver keeps its own cache.

        Args:
            resolvers: Sequence of :class:`~loom.core.config.resolver.ConfigResolver`
                implementations.
        """
        for resolver in resolvers:
            if resolver.name == SECRET_NAMES.name:
                raise ConfigError(
                    f"a resolver may not be named {SECRET_NAMES.name!r}: ${{secrets:<name>}} "
                    f"reads a secret declared under {SECRET_NAMES.name}, by its name"
                )
            has_root = "_root_" in inspect.signature(resolver.resolve).parameters
            self.omega_conf.register_new_resolver(
                resolver.name, resolver.resolve, replace=True, use_cache=not has_root
            )
        SECRET_NAMES.register()

    @staticmethod
    def require_omegaconf() -> Any:
        """Import OmegaConf or raise a clear ConfigError."""
        try:
            from omegaconf import OmegaConf

            return OmegaConf
        except ImportError as exc:
            raise ConfigError(
                "omegaconf is required for load_config. "
                "Install it with: pip install loom-kernel[config]"
            ) from exc

    @staticmethod
    def _fetch_cloud_content(uri: str, label: str) -> str:
        """Fetch raw YAML text from a cloud URI via fsspec.

        Args:
            uri: Cloud storage URI (``s3://``, ``gs://``, ``abfss://``, …).
            label: Text naming the file in error messages.

        Returns:
            Raw YAML string.

        Raises:
            ConfigError: When the fetch fails.
        """
        try:
            return read_text(uri)
        except UnicodeDecodeError as exc:
            failure = parse_failure_detail(exc)
        except Exception as exc:
            raise ConfigError(
                f"Failed to fetch config from {label!r}: {failure_detail(exc, label)}"
            ) from exc
        raise ConfigError(f"Failed to fetch config from {label!r}: {failure}")

    def _read_include_entries(self, raw_includes: Any) -> list[tuple[str, str]]:
        """Pair every ``includes`` entry as written with its resolved text.

        Args:
            raw_includes: The ``includes`` node of a parsed file, or ``None``.

        Returns:
            ``(literal, resolved)`` per entry, in declaration order.  The literal
            keeps interpolations such as ``${oc.env:X}`` unexpanded so error
            messages can name the entry without echoing resolved values.
        """
        if raw_includes is None:
            return []
        literals = self.omega_conf.to_container(raw_includes, resolve=False)
        if not isinstance(literals, list):
            raise ConfigError("includes must be a list of paths")
        return [(str(literal), str(raw_includes[index])) for index, literal in enumerate(literals)]

    @staticmethod
    def _expand_include(literal: str, pattern: str) -> list[tuple[str, str]]:
        """Expand one include entry and pick the label of each matched file.

        An entry holding an interpolation (``${``) is named by its literal text
        everywhere, so a resolved secret never reaches an error message.  A
        plain entry is named by its resolved path, and each glob match by its
        own path.

        Args:
            literal: Include entry as written in YAML.
            pattern: The entry resolved and joined to the declaring file.

        Returns:
            ``(matched path, label)`` per matched file.

        Raises:
            ConfigError: When the entry matches no file or cannot be listed.
        """
        if INTERPOLATION in literal:
            return [(match, literal) for match in expand_include(pattern, literal)]
        return [(match, match) for match in expand_include(pattern, pattern)]


def load_config(
    *config_files: str,
    resolvers: Sequence[ConfigResolver] = (),
    keyed_collections: Sequence[str] = (),
) -> DictConfig:
    """Load and merge one or more YAML config files into a DictConfig.

    Accepts local filesystem paths and cloud storage URIs
    (``s3://``, ``gs://``, ``abfss://``, ``r2://`` …).  Cloud files are
    fetched via ``fsspec`` at call time.

    Files are merged **left-to-right**: values in later files override those
    in earlier ones.  ``${oc.env:VAR}`` interpolations are resolved by
    OmegaConf.  Custom ``resolvers`` are registered before parsing so their
    ``${name:key}`` placeholders resolve during the same pass.

    Any file may declare a top-level ``includes`` list to pull in
    additional files before its own values.  Entries are relative to the
    declaring file, may live on any scheme, and may be globs.  Circular
    includes and entries matching no file raise :class:`ConfigError`.

    ``keyed_collections`` names collections whose mapping form merges by key within an
    ``includes`` composition: a key declared by two files of the same
    composition raises :class:`ConfigError`, as does mixing a list form
    with a mapping form.  Explicit ``config_files`` layers override keys
    left-to-right; only the form mismatch is reported across them.

    This is the internal YAML loader behind
    :meth:`~loom.core.config.ConfigContext.from_yaml`, the public YAML entry
    point. The context provides typed section extraction.

    Args:
        *config_files: One or more local paths or cloud URIs.
        resolvers: Optional sequence of
            :class:`~loom.core.config.resolver.ConfigResolver` instances.
            Each resolver registers a ``${name:key}`` placeholder resolved
            at parse time (e.g. from AWS SSM or Azure Key Vault).
        keyed_collections: Dotted paths (e.g. ``"storage.tables"``) of the collections
            merged by key.

    Returns:
        Merged :class:`omegaconf.DictConfig` with interpolation support.

    Raises:
        ConfigError: If no files are provided, a file is not found, parsing
            fails, an include matches no file, a circular include is detected,
            a keyed collection holds a duplicate key or mixes list and mapping
            forms, a file reads a secret other than by its name, omegaconf is
            not installed, or a cloud URI fetch fails.

    Example — single local file with inline includes::

        config = ConfigContext.from_yaml("config.yaml")

    Example — explicit multi-file composition::

        config = ConfigContext.from_yaml("config/base.yaml", "config/production.yaml")
        db_url = config.section("database.url", str)

    Example — cloud URI::

        config = ConfigContext.from_yaml("s3://my-bucket/config/prod.yaml")

    Example — with custom resolver::

        config = ConfigContext.from_yaml("config/prod.yaml", resolvers=[RegionResolver()])

    Example — keyed collections::

        config = ConfigContext.from_yaml(
            "config/app.yaml", keyed_collections=("storage.tables", "storage.files")
        )
    """
    return _LoadState.load(config_files, resolvers, keyed_collections)


def section(
    cfg: DictConfig, key: str, target_type: type[T], *, environment: Environment | None
) -> T:
    """Extract and validate a config section as a typed object.

    Navigates ``cfg`` by ``key`` (dot-notation supported, e.g.
    ``"database.primary"``), resolves omegaConf interpolations, and converts
    the result to ``target_type`` via ``msgspec.convert``.

    Works with any type supported by ``msgspec.convert``: ``msgspec.Struct``
    subclasses, ``dataclasses``, ``TypedDict``, plain dicts, etc.  A key that
    names a scalar leaf (``"api.token"``) converts that value, e.g. to ``str``.

    Args:
        cfg: Root :class:`omegaconf.DictConfig` already available to the caller.
        key: Dot-separated path to the desired section or scalar leaf (e.g.
            ``"database"`` or ``"services.cache"``).
        target_type: Type to convert the section into.
        environment: The environment the configuration serves (see
            :func:`~loom.core.config.convert.convert_config`).

    Returns:
        Validated instance of ``target_type``.

    Raises:
        ConfigError: If the key is absent, the section cannot be resolved,
            or ``msgspec`` validation fails.

    Example — extracting a section from a YAML-backed context::

        class DatabaseConfig(msgspec.Struct, kw_only=True):
            url: str
            pool_size: int = 5

        config = ConfigContext.from_yaml("config.yaml")
        db = config.section("database", DatabaseConfig)
    """
    return convert_section(resolved_node(cfg, key), key, target_type, environment=environment)


def resolved_node(cfg: DictConfig, key: str) -> Any:
    """The value at the dotted *key* of *cfg*, its interpolations resolved, as builtins.

    A ``${secrets:<name>}`` resolves to an unbound
    :class:`~loom.core.model.redaction.SecretRef`.

    Raises:
        ConfigError: If the key is absent or the section cannot be resolved.
    """
    omega_conf = _LoadState.require_omegaconf()

    node: Any = cfg
    for part in key.split("."):
        try:
            node = node[part]
        except Exception as exc:
            raise ConfigError(
                f"Config section not found: {key!r}  (failed at segment {part!r})"
            ) from exc

    if not omega_conf.is_config(node):
        return node
    try:
        return omega_conf.to_container(node, resolve=True)
    except Exception as exc:
        raise ConfigError(
            f"Failed to resolve config section {key!r} "
            f"(check ${{oc.env:VAR}} interpolations): {exc}"
        ) from exc


def convert_section(
    data: Any, key: str, target_type: type[T], *, environment: Environment | None
) -> T:
    """Convert resolved section data, read from *key*, to ``target_type`` leniently.

    *environment* is the one the configuration serves, as its owner resolved
    it (see :func:`~loom.core.config.convert.convert_config`).

    Raises:
        ConfigError: When ``msgspec`` validation fails.
        SecretFieldError: When a secret reaches a field that would hold it as
            plain text, naming its key.
    """
    try:
        return convert_config(data, target_type, strict=False, environment=environment)
    except SecretFieldError as exc:
        raise exc.under(key) from None
    except msgspec.ValidationError as exc:
        raise ConfigError(
            f"Config section {key!r} failed validation as {target_type.__name__!r}: {exc}"
        ) from exc
