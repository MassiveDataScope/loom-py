"""Unified ETL storage configuration.

Defines one canonical ``storage:`` model for both Spark and Polars runtimes.
Logical table names remain stable in pipelines while this config resolves each
name to either a catalog reference or a physical Delta path.
"""

from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Final, Literal, cast
from urllib.parse import urlparse

from loom.core.config import ConfigError

if TYPE_CHECKING:
    from loom.core.environment import Environment
    from loom.etl.lineage._records import WriteContext
    from loom.etl.storage._catalogs import Catalogs
    from loom.etl.storage._file_locator import MappingFileLocator

import msgspec

from loom.core.config.convert import convert_config
from loom.core.connections import (
    AwsClientConfig,
    ClickHouseConnection,
    ConnectionSettings,
    MongoConnection,
)
from loom.core.errors import InvalidUse
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Dsn, RedactedMap, Secret, reveal_for_driver
from loom.etl._uri import is_cloud_path
from loom.etl.schema import ColumnSchema, LoomDtype
from loom.etl.storage._location import DeltaWriteOptions, PathLocation, TableLocation

STORAGE_KEYED_COLLECTIONS: Final = ("storage.tables", "storage.files", "storage.profiles")
_DriverOptions = dict[str, str]
"""Dotted paths of the ``storage:`` collections merged by key across ``includes``."""


class StorageEngine(StrEnum):
    """Execution engine guardrail declared in the storage config."""

    POLARS = "polars"
    SPARK = "spark"


class MissingTablePolicy(StrEnum):
    """Policy used when a TABLE target does not exist at write time."""

    SCHEMA_MODE = "schema_mode"
    CREATE = "create"
    ERROR = "error"


class CatalogConnection(LoomFrozenStruct, frozen=True, forbid_unknown_fields=True):
    """Catalog connection settings.

    Args:
        provider: Catalog provider. Currently ``"unity"``.
        workspace: Databricks workspace URL for Unity Catalog.
        token: Databricks access token.
    """

    provider: Literal["unity"] = "unity"
    workspace: Dsn | None = None
    token: Secret[str] | None = None


class StorageProfile(LoomFrozenStruct, frozen=True, forbid_unknown_fields=True):
    """Named partial physical-path settings shared by routes through ``profile:``.

    A profile never carries ``uri``. Table routes and ``defaults.table_path``
    take every field; file routes take ``storage_options`` only.

    Args:
        storage_options: Object-store credentials/options.
        writer: Delta writer properties.
        target_file_size: Optional target output file size in bytes.
        delta_config: Delta table properties.
        commit: Delta commit metadata.
    """

    storage_options: RedactedMap = msgspec.field(default_factory=RedactedMap.empty)
    writer: dict[str, Any] = {}
    target_file_size: int | None = None
    delta_config: dict[str, str | None] = {}
    commit: dict[str, Any] = {}


class TablePathConfig(LoomFrozenStruct, frozen=True, forbid_unknown_fields=True):
    """Physical Delta path settings for table storage.

    Args:
        uri: Root Delta path/URI.
        storage_options: Object-store credentials/options.
        writer: Delta writer properties.
        target_file_size: Optional target output file size in bytes.
        delta_config: Delta table properties.
        commit: Delta commit metadata.
    """

    uri: Dsn | None = None
    storage_options: RedactedMap = msgspec.field(default_factory=RedactedMap.empty)
    writer: dict[str, Any] = {}
    target_file_size: int | None = None
    delta_config: dict[str, str | None] = {}
    commit: dict[str, Any] = {}

    def validate(self, *, context: str) -> None:
        """Validate path config and delta-rs option dictionaries."""
        if self.uri is None:
            raise ConfigError(f"storage.{context}.uri must be a non-empty string")
        _validate_writer(self.writer, context=f"{context}.writer")
        _validate_target_file_size(self.target_file_size, context=f"{context}.target_file_size")
        _validate_commit(self.commit, context=f"{context}.commit")

    def to_location(self) -> PathLocation:
        """The location at :attr:`uri`, with these credentials and write options."""
        return PathLocation(
            uri="" if self.uri is None else self.uri.reveal(),
            storage_options=self.storage_options,
            write_options=DeltaWriteOptions(
                writer=self.writer,
                commit=self.commit,
                table_properties=self.delta_config,
                target_file_size=self.target_file_size,
            ),
        )


class FilePathConfig(LoomFrozenStruct, frozen=True, forbid_unknown_fields=True):
    """Physical path settings for FILE sources/targets.

    Args:
        uri: Output/input file URI template.
        storage_options: Object-store credentials/options.
    """

    uri: Dsn | None = None
    storage_options: RedactedMap = msgspec.field(default_factory=RedactedMap.empty)

    def validate(self, *, context: str) -> None:
        """Validate file path config."""
        if self.uri is None:
            raise ConfigError(f"storage.{context}.uri must be a non-empty string")


_ROUTE_PROFILE_FIELDS: Final[dict[str, frozenset[str]]] = {
    "tables": frozenset(TablePathConfig.__struct_fields__) - {"uri"},
    "files": frozenset(FilePathConfig.__struct_fields__) - {"uri"},
}
"""Route collections normalised by key, each with the profile fields it takes."""


class StorageDefaults(LoomFrozenStruct, frozen=True, forbid_unknown_fields=True):
    """Default resolution settings used when no per-name override is declared."""

    table_path: TablePathConfig | None = None


class TempConfig(LoomFrozenStruct, frozen=True, forbid_unknown_fields=True):
    """Temporary storage settings."""

    root: Dsn | None = None
    storage_options: RedactedMap = msgspec.field(default_factory=RedactedMap.empty)

    def validate(self) -> None:
        if self.root is not None and not _is_cloud_uri(self.root.reveal()):
            raise ConfigError(
                "storage.temp.root must be a cloud URI (s3://, gs://, abfss://, ...). "
                "Local temp roots are not supported."
            )


class TableRoute(LoomFrozenStruct, frozen=True, forbid_unknown_fields=True):
    """Route one logical table name to a catalog ref, a physical path or a store.

    Args:
        name: Logical table name used by the pipeline (e.g. ``"sys.customers"``).
        ref: Catalog reference. Supported forms:
            * ``"catalog.schema.table"``
            * ``"schema.table"`` (uses ``catalog`` or ``default``)
        catalog: Catalog connection key used with 2-part refs.
        path: Physical Delta path route.
        store: Name of the ``stores.<name>`` section that holds the table. The table
            is not a Delta table then.
    """

    name: str
    ref: str = ""
    catalog: str = ""
    path: TablePathConfig | None = None
    store: str = ""

    def validate(self, *, catalogs: dict[str, CatalogConnection], context: str) -> None:
        """Validate route syntax and exclusivity constraints."""
        if not self.name.strip():
            raise ConfigError(f"storage.{context}.name must be a non-empty string")

        has_ref = bool(self.ref.strip())
        if sum((has_ref, self.path is not None, bool(self.store.strip()))) != 1:
            raise ConfigError(
                f"storage.{context} must define exactly one destination: 'ref', 'path' or 'store'"
            )

        if has_ref and self.catalog and self.catalog not in catalogs:
            raise ConfigError(f"storage.{context}.catalog is not defined in storage.catalogs")

        if self.path is not None:
            self.path.validate(context=f"{context}.path")

    def to_location(self, catalogs: Catalogs) -> TableLocation:
        """The Delta location of this route: its path, else its catalog table.

        A store route has none. The catalog table is named through *catalogs*.

        Raises:
            ConfigError: The catalog table cannot be placed (see
                :meth:`~loom.etl.storage.Catalogs.route_location`).
        """
        if self.path is not None:
            return self.path.to_location()
        return catalogs.route_location(self.ref, self.catalog)


class FileRoute(LoomFrozenStruct, frozen=True, forbid_unknown_fields=True):
    """Route one logical file name to a physical file URI.

    Args:
        name: Logical file name used by the pipeline.
        path: Physical path configuration.
    """

    name: str
    path: FilePathConfig

    def validate(self, *, context: str) -> None:
        """Validate file route fields."""
        if not self.name.strip():
            raise ConfigError(f"storage.{context}.name must be a non-empty string")
        self.path.validate(context=f"{context}.path")


_STANDARD_AUDIT_COLUMNS: Final = (
    ("run_id", LoomDtype.UTF8),
    ("step", LoomDtype.UTF8),
    ("attempt", LoomDtype.INT32),
    ("process_run_id", LoomDtype.UTF8),
)


class CustomColumnDef(LoomFrozenStruct, frozen=True, forbid_unknown_fields=True):
    """Definition of one custom audit column injected at write time.

    Exactly one of ``value`` or ``from_param`` must be set.

    Args:
        name:       Column name to add to the written frame.
        value:      Literal string value (static, same for every row/run).
        from_param: Attribute name on the params instance; resolved at
                    runtime via ``str(getattr(params, from_param))``.
    """

    name: str
    value: str | None = None
    from_param: str | None = None

    def value_of(self, params_instance: Any) -> str:
        """The literal value, else the string of the params attribute named by ``from_param``."""
        if self.value is not None:
            return self.value
        return str(getattr(params_instance, cast(str, self.from_param)))


class AuditConfig(LoomFrozenStruct, frozen=True, forbid_unknown_fields=True):
    """Configuration for automatic audit columns injected at write time.

    When ``enabled=True`` the writer stamps each written frame with
    ``{prefix}run_id``, ``{prefix}step``, ``{prefix}attempt``, and
    ``{prefix}process_run_id`` (only when not ``None``).  Additional
    custom columns are appended afterwards.

    Args:
        enabled: Activate audit-column injection.  Defaults to ``False``.
        prefix:  Column name prefix for the standard loom columns.
                 Defaults to ``"_loom_"``.
        custom:  Extra columns to append, resolved from a literal value or
                 a params attribute at runtime.
    """

    enabled: bool = False
    prefix: str = "_loom_"
    custom: tuple[CustomColumnDef, ...] = ()

    @property
    def columns(self) -> tuple[ColumnSchema, ...]:
        """The columns a write stamps with the types they are stored as; none when disabled."""
        if not self.enabled:
            return ()
        standard = tuple(
            ColumnSchema(f"{self.prefix}{name}", dtype) for name, dtype in _STANDARD_AUDIT_COLUMNS
        )
        return standard + tuple(ColumnSchema(column.name, LoomDtype.UTF8) for column in self.custom)

    def stamps(
        self, write_ctx: WriteContext, params_instance: Any
    ) -> tuple[tuple[ColumnSchema, str | int], ...]:
        """Each column a write stamps with its value; ``process_run_id`` only when it is set."""
        if not self.enabled:
            return ()
        values = (
            *(getattr(write_ctx, name) for name, _ in _STANDARD_AUDIT_COLUMNS),
            *(column.value_of(params_instance) for column in self.custom),
        )
        return tuple(
            (column, value)
            for column, value in zip(self.columns, values, strict=True)
            if value is not None
        )


class MaintenanceVacuumConfig(LoomFrozenStruct, frozen=True, forbid_unknown_fields=True):
    """Vacuum settings for the config-driven maintenance block.

    Args:
        retention_hours: Files older than this are eligible for deletion.
            ``None`` uses the table's ``delta.deletedFileRetentionDuration``
            (default 168 h / 7 days).
        dry_run: When ``True`` (default), lists files without deleting.
            Set ``dry_run=False`` explicitly for production runs.
        full: When ``True``, also deletes every file under the table
            directory that the Delta log does not reference and that is
            older than the retention, whoever wrote it; only names starting
            with an underscore are kept.  ``False`` (default) deletes only
            the files the log records as removed.
    """

    retention_hours: int | None = None
    dry_run: bool = True
    full: bool = False


class MaintenanceConfig(LoomFrozenStruct, frozen=True, forbid_unknown_fields=True):
    """Config-driven Delta table maintenance settings.

    Declaring this section in the storage YAML allows :meth:`MaintenanceRunner.run_from_config`
    to execute maintenance without any Python class::

        maintenance:
          schemas:
            - raw
            - staging
          vacuum:
            retention_hours: 168
            dry_run: false
          compact: true
          checkpoint: true
          clean_log: true

    Args:
        schemas: Schema prefixes to discover tables from (e.g. ``["raw", "staging"]``).
            Matches all ``StorageConfig.tables`` routes whose name starts with
            ``{schema}.``.  An empty list means all configured tables.
        vacuum: Vacuum settings to apply to all discovered tables.
            ``None`` skips vacuum.
        compact: When ``True``, run compaction on all discovered tables.
            Mutually exclusive with ``z_order_by``.
        z_order_by: Columns to Z-Order by.  Empty tuple skips Z-Order.
            Mutually exclusive with ``compact``.
        checkpoint: When ``True``, write a Delta log checkpoint of each table
            after the other ops; unrelated to :attr:`StorageConfig.temp_root`,
            where ETL runs keep their intermediate results.
        clean_log: When ``True``, delete the log entries older than the
            table's ``delta.logRetentionDuration`` (30 days by default) last.
            Only entries a checkpoint covers are deleted, and a table with
            ``delta.enableExpiredLogCleanup = false`` keeps its log.
    """

    schemas: tuple[str, ...] = ()
    vacuum: MaintenanceVacuumConfig | None = None
    compact: bool = False
    z_order_by: tuple[str, ...] = ()
    checkpoint: bool = False
    clean_log: bool = False


class StorageConfig(LoomFrozenStruct, frozen=True, forbid_unknown_fields=True):
    """Canonical storage configuration used by ETL runner/factory.

    Args:
        engine: Engine guardrail.
        missing_table_policy: First-run policy for missing destination tables.
        catalogs: Catalog connection map.
        defaults: Default path settings.
        temp: Temporary storage settings.
        tables: Per-logical-table routes.
        files: Per-logical-file routes.
        profiles: Named partial path settings referenced by ``profile:`` in YAML.
            Applied by :func:`normalise_storage_section`; direct struct
            construction does not apply them.
        clickhouse: ClickHouse connection of the ClickHouse sources and targets;
            omitted, they are not available.
        mongo: MongoDB connection of the Mongo sources; omitted, they are not
            available.
        dynamodb: AWS client of the DynamoDB sources; omitted, they are not
            available.
        audit: Audit-column injection settings.
    """

    engine: Literal["polars", "spark"] = "polars"
    missing_table_policy: MissingTablePolicy = MissingTablePolicy.SCHEMA_MODE
    catalogs: dict[str, CatalogConnection] = {}
    defaults: StorageDefaults = StorageDefaults()
    temp: TempConfig = TempConfig()
    tables: tuple[TableRoute, ...] = ()
    files: tuple[FileRoute, ...] = ()
    profiles: dict[str, StorageProfile] = {}
    clickhouse: ClickHouseConnection | None = None
    mongo: MongoConnection | None = None
    dynamodb: AwsClientConfig | None = None
    audit: AuditConfig = AuditConfig()
    maintenance: MaintenanceConfig = MaintenanceConfig()

    @property
    def store_routes(self) -> dict[str, str]:
        """The store of each table routed to one, by logical table name."""
        return {route.name: route.store for route in self.tables if route.store}

    def validate(self, engine: StorageEngine | None = None) -> None:
        """Validate structural constraints, option dictionaries and every table location.

        Args:
            engine: The engine that reads the tables; the declared :attr:`engine` when omitted.

        Raises:
            ConfigError: A constraint fails, or *engine* cannot open a ``storage.tables`` entry.
        """
        _ensure_unique_names(
            (route.name for route in self.tables),
            context="storage.tables",
        )
        _ensure_unique_names(
            (route.name for route in self.files),
            context="storage.files",
        )

        if self.defaults.table_path is not None:
            self.defaults.table_path.validate(context="defaults.table_path")
        self.temp.validate()

        for idx, table_route in enumerate(self.tables):
            table_route.validate(catalogs=self.catalogs, context=f"tables[{idx}]")
        for idx, file_route in enumerate(self.files):
            file_route.validate(context=f"files[{idx}]")
        from loom.etl.storage._locator import StorageLocator

        StorageLocator.from_config(self, engine or StorageEngine(self.engine))

    def run_engine(self, spark: Any) -> StorageEngine:
        """The engine of a run: Spark when a session is given, else the declared one.

        Raises:
            InvalidUse: The config declares Spark and no session is given.
        """
        if spark is not None:
            return StorageEngine.SPARK
        if self.engine == StorageEngine.SPARK.value:
            raise InvalidUse(
                "A SparkSession is required when storage.engine='spark'. "
                "Pass spark=<session> to ETLRunner.from_yaml() or ETLRunner.from_config()."
            )
        return StorageEngine(self.engine)

    @property
    def temp_root(self) -> str:
        """Temp root URI."""
        return "" if self.temp.root is None else self.temp.root.reveal()

    @property
    def temp_storage_options(self) -> _DriverOptions:
        """Temp storage options."""
        return cast(_DriverOptions, reveal_for_driver(self.temp.storage_options))

    def to_file_locator(self) -> MappingFileLocator | None:
        """Build a :class:`~loom.etl.storage._file_locator.MappingFileLocator`
        from the declared ``storage.files`` routes, or ``None`` when no file
        routes are configured.

        Returns:
            Locator mapping each ``files[].name`` to its physical
            :class:`~loom.etl.storage._file_locator.FileLocation`, or
            ``None`` when ``storage.files`` is empty.
        """
        from loom.etl.storage._file_locator import FileLocation, MappingFileLocator

        if not self.files:
            return None
        mapping = {
            route.name: FileLocation(
                uri_template="" if route.path.uri is None else route.path.uri.reveal(),
                storage_options=cast(_DriverOptions, reveal_for_driver(route.path.storage_options)),
            )
            for route in self.files
        }
        return MappingFileLocator(mapping)


def convert_storage_config(
    raw: dict[str, Any], *, environment: Environment | None
) -> StorageConfig:
    """Convert a resolved plain dict into :class:`StorageConfig`.

    Args:
        raw: The ``storage:`` section, resolved.
        environment: The environment the configuration serves (see
            :func:`~loom.core.config.convert.convert_config`).
    """
    return convert_config(raw, StorageConfig, strict=True, environment=environment)


def normalise_storage_section(raw: Mapping[str, Any]) -> dict[str, Any]:
    """Normalise a raw ``storage:`` section into the shape :class:`StorageConfig` binds to.

    ``tables`` and ``files`` given as a mapping keyed by logical name become a
    list of routes carrying ``name``; the list form is returned unchanged.
    A ``path`` block carrying ``profile: <name>`` is completed with the fields
    of ``profiles[<name>]`` it does not set itself and loses the ``profile``
    key. Values that are not mappings are left untouched so that conversion
    reports them.

    Args:
        raw: Resolved ``storage:`` section.

    Returns:
        A new dict ready for :func:`convert_storage_config`.

    Raises:
        ConfigError: When an engine section (``dynamodb``, ``mongo``,
            ``clickhouse``) holds a retired key, naming its replacement.
        ConfigError: When a mapping entry carries a ``name`` different from its
            key, when a ``profile`` is not declared in ``profiles``, or when a
            profile carries ``uri``. Other fields unknown to
            :class:`StorageProfile` are reported by :func:`convert_storage_config`.
    """
    _refuse_retired_keys(raw)
    normalised = dict(raw)
    for collection in _ROUTE_PROFILE_FIELDS:
        if collection in normalised:
            normalised[collection] = normalise_routes(normalised[collection], collection)
    profiles = normalised.get("profiles")
    return _StorageProfiles(profiles if isinstance(profiles, Mapping) else {}).apply(normalised)


_ENGINE_SECTIONS: Final[Mapping[str, type[ConnectionSettings]]] = {
    "dynamodb": AwsClientConfig,
    "mongo": MongoConnection,
    "clickhouse": ClickHouseConnection,
}


def _refuse_retired_keys(raw: Mapping[str, Any]) -> None:
    """Name the replacement of a key the engine sections no longer take."""
    for section, connection in _ENGINE_SECTIONS.items():
        connection.reject_retired(raw.get(section), f"storage.{section}")
    dynamodb = raw.get("dynamodb")
    if isinstance(dynamodb, Mapping) and "enabled" in dynamodb:
        raise ConfigError(
            "storage.dynamodb.enabled was removed: declaring storage.dynamodb enables "
            "DynamoDB sources and omitting it disables them; remove the key"
        )


class _StorageProfiles:
    """Apply named storage profiles to routes and default table paths."""

    def __init__(self, profiles: Mapping[str, Any]) -> None:
        self._profiles = profiles

    def apply(self, normalised: dict[str, Any]) -> dict[str, Any]:
        result = dict(normalised)
        for collection, fields in _ROUTE_PROFILE_FIELDS.items():
            if isinstance(result.get(collection), list):
                result[collection] = [
                    self._route_with_profile(
                        route, f"storage.{collection}[{_route_key(route, idx)}]", fields
                    )
                    for idx, route in enumerate(result[collection])
                ]
        defaults = result.get("defaults")
        if isinstance(defaults, Mapping) and isinstance(defaults.get("table_path"), Mapping):
            table_path = self._path_with_profile(
                defaults["table_path"],
                "storage.defaults.table_path",
                _ROUTE_PROFILE_FIELDS["tables"],
            )
            result["defaults"] = {**defaults, "table_path": table_path}
        return result

    def _route_with_profile(
        self,
        route: Any,
        context: str,
        fields: frozenset[str],
    ) -> Any:
        if not isinstance(route, Mapping) or not isinstance(route.get("path"), Mapping):
            return route
        return {**route, "path": self._path_with_profile(route["path"], f"{context}.path", fields)}

    def _path_with_profile(
        self,
        path: Mapping[str, Any],
        context: str,
        fields: frozenset[str],
    ) -> dict[str, Any]:
        if "profile" not in path:
            return dict(path)
        own = {key: value for key, value in path.items() if key != "profile"}
        profile = self._resolve_profile(path["profile"], context)
        inherited = {key: value for key, value in profile.items() if key in fields}
        return {**inherited, **own}

    def _resolve_profile(self, name: Any, context: str) -> dict[str, Any]:
        if name not in self._profiles:
            raise ConfigError(f"{context}.profile is not defined in storage.profiles")
        declared = self._profiles[name]
        if not isinstance(declared, Mapping):
            return {}
        if "uri" in declared:
            raise ConfigError("storage.profiles entries must not define uri")
        return dict(declared)


def _route_key(route: Any, idx: int) -> str:
    if isinstance(route, Mapping) and "name" in route:
        return repr(route["name"])
    return str(idx)


def normalise_routes(routes: Any, collection: str) -> Any:
    """The entries of ``storage.<collection>`` as a list, its mapping form given their ``name``.

    Raises:
        ConfigError: When a mapping entry carries a ``name`` other than its key.
    """
    if not isinstance(routes, Mapping):
        return routes
    return [_route_from_entry(key, value, collection) for key, value in routes.items()]


def _route_from_entry(key: Any, value: Any, collection: str) -> Any:
    if not isinstance(value, Mapping):
        return value
    inner_name = value.get("name", key)
    if inner_name != key:
        raise ConfigError(
            f"storage.{collection} entries must not declare a name other than their mapping key; "
            "the mapping key is the route name"
        )
    return {"name": key, **value}


def _ensure_unique_names(names: Any, *, context: str) -> None:
    seen: set[str] = set()
    for name in names:
        if name in seen:
            raise ConfigError(f"{context} contains a duplicate name")
        seen.add(name)


def _is_cloud_uri(path: str) -> bool:
    return is_cloud_path(path) and bool(urlparse(path).netloc.strip())


def _validate_writer(writer: dict[str, Any], *, context: str) -> None:
    if not writer:
        return
    from deltalake import WriterProperties

    try:
        WriterProperties(**writer)
    except TypeError as exc:
        raise ConfigError(f"Invalid key in storage.{context}") from exc


def _validate_target_file_size(target_file_size: int | None, *, context: str) -> None:
    if target_file_size is None:
        return
    if target_file_size <= 0:
        raise ConfigError(f"storage.{context} must be a positive integer when set")


def _validate_commit(commit: dict[str, Any], *, context: str) -> None:
    if not commit:
        return
    from deltalake import CommitProperties

    try:
        CommitProperties(**commit)
    except TypeError as exc:
        raise ConfigError(f"Invalid key in storage.{context}") from exc
