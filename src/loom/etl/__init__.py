"""Loom ETL — declarative, compile-time-validated ETL framework.

Public API
----------

Authoring::

    from loom.etl import (
        ETLParams,
        ETLStep,
        ETLProcess,
        ETLPipeline,
        Sources,
        SourceSet,
        FromTable,
        FromFile,
        FromConfig,
        WithAgent,
        IntoTable,
        IntoFile,
        Format,
        TableRef,
        col,
        params,
    )

I/O protocols::

    from loom.etl import TableDiscovery, SourceReader, TargetWriter

Compilation::

    from loom.etl.compiler import ETLCompiler, ETLCompilationError

Testing stubs::

    from loom.etl.testing import InMemoryCatalog, InMemorySourceReader, InMemoryTargetWriter

Namespaced API (discoverable by bounded context)::

    from loom.etl import declarative, pipeline, runner, schema, storage, ports

Internal modules (``_*.py``) and ``loom.etl.compiler._*`` are not part of
the public API and may change without notice.
"""

from loom.core.observability.config import OtelConfig
from loom.etl._run_attempt import RunAttempt
from loom.etl.checkpoint import (
    CheckpointScope,
    CheckpointStore,
    FsspecTempCleaner,
)
from loom.etl.compiler import ConfigValueError, InvalidStageError
from loom.etl.declarative import (
    CsvReadOptions,
    CsvWriteOptions,
    DeletePolicy,
    EmptyReplaceError,
    ExcelReadOptions,
    Format,
    FromConfig,
    FromFile,
    FromTable,
    FromTemp,
    HistorifyDateCollisionError,
    HistorifyDeleteMarkerError,
    HistorifyInputMode,
    HistorifyKeyConflictError,
    HistorifyRepairReport,
    HistorifySpec,
    HistorifyTemporalConflictError,
    HistoryDateType,
    IntoFile,
    IntoHistory,
    IntoTable,
    IntoTemp,
    JsonReadOptions,
    JsonWriteOptions,
    ParquetReadOptions,
    ParquetWriteOptions,
    ReadOptions,
    SchemaMode,
    Sources,
    SourceSet,
    UnsupportedUpsertDeleteFlagError,
    UpsertDeleteFlagError,
    WithAgent,
    WriteOptions,
)
from loom.etl.declarative._errors import UnsupportedFormatError
from loom.etl.declarative.expr import TableRef, col
from loom.etl.declarative.source import FromClickHouse, FromDynamoDB, FromMongo
from loom.etl.declarative.target._clickhouse import IntoClickHouse
from loom.etl.declarative.target._client import IntoClient
from loom.etl.executor import AgentMapper
from loom.etl.lineage._config import ETLObservabilityConfig, LineageConfig
from loom.etl.maintenance import (
    DeltaTableMaintainer,
    LogResult,
    MaintainSchema,
    MaintainTable,
    MaintenanceError,
    MaintenanceReport,
    MaintenanceRunner,
    MaintenanceStep,
    OptimizeResult,
    TableMaintenanceResult,
    VacuumResult,
)
from loom.etl.pipeline import (
    ClientStep,
    ETLParams,
    ETLPipeline,
    ETLProcess,
    ETLStep,
    ParamExpr,
    StepSQL,
    params,
)
from loom.etl.ports.contracts import (
    AgentBatchRunner,
    ClientCommandExecutor,
    SourceReader,
    TableDiscovery,
    TargetWriter,
)
from loom.etl.runner import ETLRunner
from loom.etl.schema import (
    ArrayType,
    CategoricalType,
    ColumnSchema,
    DatetimeType,
    DecimalType,
    DurationType,
    EnumType,
    FrameType,
    JsonMismatch,
    ListType,
    LoomDtype,
    SchemaError,
    SchemaNotFoundError,
    StructField,
    StructType,
)
from loom.etl.storage import (
    CatalogConnection,
    FilePathConfig,
    FileRoute,
    MaintenanceConfig,
    MaintenanceVacuumConfig,
    StorageConfig,
    StorageDefaults,
    StorageEngine,
    StorageLocator,
    TableLocation,
    TablePathConfig,
    TableRoute,
)

__all__ = [
    "ETLParams",
    "ETLStep",
    "StepSQL",
    "ClientStep",
    "ETLProcess",
    "ETLPipeline",
    "ETLRunner",
    "RunAttempt",
    "InvalidStageError",
    "ConfigValueError",
    "Sources",
    "SourceSet",
    "FromTable",
    "FromFile",
    "FromTemp",
    "FromConfig",
    "WithAgent",
    "AgentMapper",
    "FromClickHouse",
    "FromMongo",
    "FromDynamoDB",
    "IntoTable",
    "IntoFile",
    "IntoTemp",
    "IntoClickHouse",
    "IntoClient",
    "IntoHistory",
    "HistorifyInputMode",
    "DeletePolicy",
    "HistoryDateType",
    "HistorifySpec",
    "HistorifyRepairReport",
    "HistorifyKeyConflictError",
    "HistorifyDateCollisionError",
    "HistorifyDeleteMarkerError",
    "HistorifyTemporalConflictError",
    "EmptyReplaceError",
    "UpsertDeleteFlagError",
    "UnsupportedUpsertDeleteFlagError",
    "FsspecTempCleaner",
    "CheckpointScope",
    "CheckpointStore",
    "Format",
    "ReadOptions",
    "CsvReadOptions",
    "JsonReadOptions",
    "ExcelReadOptions",
    "ParquetReadOptions",
    "WriteOptions",
    "CsvWriteOptions",
    "JsonWriteOptions",
    "ParquetWriteOptions",
    "TableRef",
    "col",
    "params",
    "ParamExpr",
    "TableDiscovery",
    "SourceReader",
    "TargetWriter",
    "ClientCommandExecutor",
    "AgentBatchRunner",
    "TableLocation",
    "StorageLocator",
    "StorageEngine",
    "StorageConfig",
    "StorageDefaults",
    "CatalogConnection",
    "TablePathConfig",
    "TableRoute",
    "FilePathConfig",
    "FileRoute",
    "MaintenanceConfig",
    "MaintenanceVacuumConfig",
    "MaintenanceStep",
    "MaintainTable",
    "MaintainSchema",
    "MaintenanceRunner",
    "MaintenanceReport",
    "MaintenanceError",
    "VacuumResult",
    "OptimizeResult",
    "LogResult",
    "TableMaintenanceResult",
    "DeltaTableMaintainer",
    "ETLObservabilityConfig",
    "LineageConfig",
    "OtelConfig",
    "SchemaMode",
    "JsonMismatch",
    "ColumnSchema",
    "LoomDtype",
    "FrameType",
    "SchemaNotFoundError",
    "SchemaError",
    "UnsupportedFormatError",
    "ListType",
    "ArrayType",
    "StructType",
    "StructField",
    "DecimalType",
    "DatetimeType",
    "DurationType",
    "CategoricalType",
    "EnumType",
]
