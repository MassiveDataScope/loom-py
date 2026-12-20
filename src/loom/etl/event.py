"""The names of what the ETL package logs: its events, their field keys and the schema drifts."""

from __future__ import annotations

from enum import StrEnum

from loom.core.log_names import LogEvent, LogKey, ValueKind


class EtlEvent(LogEvent):
    """The events the ETL compiler, executor, engines, sources and targets log."""

    CHECKPOINT_MISSED = "loom.etl.checkpoint_missed"
    CHECKPOINT_HIT = "loom.etl.checkpoint_hit"
    CHECKPOINT_WRITTEN = "loom.etl.checkpoint_written"
    CHECKPOINT_CLEANED = "loom.etl.checkpoint_cleaned"
    CHECKPOINT_OPTIONS_IGNORED = "loom.etl.checkpoint_options_ignored"
    CHECKPOINT_ENCRYPTION_IGNORED = "loom.etl.checkpoint_encryption_ignored"
    CHECKPOINT_CLEANUP_FAILED = "loom.etl.checkpoint_cleanup_failed"

    PIPELINE_COMPILED = "loom.etl.pipeline_compiled"
    STEP_COMPILED = "loom.etl.step_compiled"
    COMPILE_CACHE_HIT = "loom.etl.compile_cache_hit"
    APPEND_TARGET_COMPILED = "loom.etl.append_target_compiled"
    HISTORIFY_SCOPE_MISSING = "loom.etl.historify_scope_missing"
    HISTORIFY_RERUN_UNSCOPED = "loom.etl.historify_rerun_unscoped"
    HISTORIFY_TRACK_INFERRED = "loom.etl.historify_track_inferred"
    MODEL_RESOLVED = "loom.etl.model_resolved"
    MODEL_REFUSED = "loom.etl.model_refused"
    MODEL_SCHEMA_APPLIED = "loom.etl.model_schema_applied"

    YAML_LOADED = "loom.etl.yaml_loaded"
    PLAN_FILTERED = "loom.etl.plan_filtered"
    PIPELINE_STARTED = "loom.etl.pipeline_started"
    PROCESS_STARTED = "loom.etl.process_started"
    STEP_STARTED = "loom.etl.step_started"
    SOURCE_READ_STARTED = "loom.etl.source_read_started"
    TEMP_SOURCE_READ_STARTED = "loom.etl.temp_source_read_started"
    TARGET_WRITE_STARTED = "loom.etl.target_write_started"
    TEMP_TARGET_WRITE_STARTED = "loom.etl.temp_target_write_started"

    MERGE_PARTITIONS_UNDECLARED = "loom.etl.merge_partitions_undeclared"
    MERGE_PARTITIONS_FOUND = "loom.etl.merge_partitions_found"
    HISTORIFY_RERUN_REQUIRED = "loom.etl.historify_rerun_required"
    WRITE_PRODUCED_NO_ROWS = "loom.etl.write_produced_no_rows"
    DELTA_WRITE_STARTED = "loom.etl.delta_write_started"
    DELTA_WRITE_COMMITTED = "loom.etl.delta_write_committed"
    DELTA_COMMIT_UNREADABLE = "loom.etl.delta_commit_unreadable"
    DELTA_MERGE_UNCHANGED = "loom.etl.delta_merge_unchanged"
    REPLACE_PARTITIONS_EMPTY = "loom.etl.replace_partitions_empty"
    CREATE_SKIPPED_EMPTY = "loom.etl.create_skipped_empty"
    UNITY_CATALOG_CREATE_UNREGISTERED = "loom.etl.unity_catalog_create_unregistered"
    PINNED_ROWS_RELEASE_FAILED = "loom.etl.pinned_rows_release_failed"
    FILE_STREAM_WRITE_STARTED = "loom.etl.file_stream_write_started"

    SOURCE_QUERY_STARTED = "loom.etl.source_query_started"
    SOURCE_READ_COMPLETED = "loom.etl.source_read_completed"
    SOURCE_SCHEMA_INFERRED = "loom.etl.source_schema_inferred"
    SOURCE_BATCH_READ = "loom.etl.source_batch_read"
    SOURCE_READ_DEGRADED = "loom.etl.source_read_degraded"
    SOURCE_VALUE_UNSERIALISABLE = "loom.etl.source_value_unserialisable"
    SOURCE_TYPE_STRINGIFIED = "loom.etl.source_type_stringified"
    SOURCE_ROW_FLAGGED = "loom.etl.source_row_flagged"
    SOURCE_SUBFIELDS_DROPPED = "loom.etl.source_subfields_dropped"
    SOURCE_CAST_SKIPPED = "loom.etl.source_cast_skipped"
    SOURCE_SCHEMA_DRIFTED = "loom.etl.source_schema_drifted"
    SOURCE_STRING_FIELDS_SERIALISED = "loom.etl.source_string_fields_serialised"
    SOURCE_UNDECLARED_FIELDS_SERIALISED = "loom.etl.source_undeclared_fields_serialised"
    SOURCE_CONFLICT_DEFERRED = "loom.etl.source_conflict_deferred"
    SOURCE_FRAME_BUILD_FELL_BACK = "loom.etl.source_frame_build_fell_back"
    DYNAMODB_SEGMENT_FAILED = "loom.etl.dynamodb_segment_failed"
    BSON_TYPE_UNKNOWN = "loom.etl.bson_type_unknown"
    BSON_MAPPING_UNKNOWN = "loom.etl.bson_mapping_unknown"
    BSON_MAPPING_FAILED = "loom.etl.bson_mapping_failed"

    CLICKHOUSE_TABLE_TRUNCATED = "loom.etl.clickhouse_table_truncated"
    CLICKHOUSE_INSERT_STARTED = "loom.etl.clickhouse_insert_started"

    RUN_PROGRESS_LOAD_FAILED = "loom.etl.run_progress_load_failed"
    RUN_PROGRESS_SAVE_FAILED = "loom.etl.run_progress_save_failed"
    RUN_PROGRESS_DELETE_FAILED = "loom.etl.run_progress_delete_failed"

    MAINTENANCE_NOT_CONFIGURED = "loom.etl.maintenance_not_configured"
    MAINTENANCE_TABLE_SKIPPED = "loom.etl.maintenance_table_skipped"
    MAINTENANCE_FAILED = "loom.etl.maintenance_failed"
    TABLE_VACUUMED = "loom.etl.table_vacuumed"
    TABLE_COMPACTED = "loom.etl.table_compacted"
    TABLE_Z_ORDERED = "loom.etl.table_z_ordered"
    TABLE_CHECKPOINTED = "loom.etl.table_checkpointed"
    TABLE_LOG_CLEANED = "loom.etl.table_log_cleaned"
    TABLE_LOG_CLEANUP_DISABLED = "loom.etl.table_log_cleanup_disabled"


class EtlKey(LogKey):
    """The fields of an ETL record."""

    PIPELINE = "loom.etl.pipeline"
    PROCESS = "loom.etl.process"
    STEP = "loom.etl.step"
    RUN_ID = "loom.etl.run_id"
    RUN_KEY = "loom.etl.run_key"
    CHECKPOINT = "loom.etl.checkpoint"
    SCOPE = "loom.etl.scope"
    OPTION_KEYS = "loom.etl.option_keys", ValueKind.ARRAY

    TABLE = "loom.etl.table"
    MODEL = "loom.etl.model"
    FIELD = "loom.etl.field"
    REASON = "loom.etl.reason"
    URI = "loom.etl.uri"
    MODE = "loom.etl.mode"
    KIND = "loom.etl.kind"
    VERSION = "loom.etl.version", ValueKind.NUMBER
    PREDICATES = "loom.etl.predicates", ValueKind.NUMBER
    COLUMNS = "loom.etl.columns", ValueKind.ARRAY
    RERUN_DATES = "loom.etl.rerun_dates", ValueKind.ARRAY

    ROWS = "loom.etl.rows", ValueKind.NUMBER
    BATCHES = "loom.etl.batches", ValueKind.NUMBER
    FILES = "loom.etl.files", ValueKind.NUMBER
    PARTITIONS = "loom.etl.partitions", ValueKind.NUMBER
    REFUSED_VALUES = "loom.etl.refused_values", ValueKind.NUMBER
    SERIALIZATION_FAILURES = "loom.etl.serialization_failures", ValueKind.NUMBER
    SEGMENT = "loom.etl.segment", ValueKind.NUMBER

    VALUE_TYPE = "loom.etl.value_type"
    ISSUES = "loom.etl.issues", ValueKind.ARRAY
    SHAPE = "loom.etl.shape", ValueKind.ARRAY
    DRIFT = "loom.etl.drift"


class SchemaDrift(StrEnum):
    """How a source batch differed from its schema: the value of :attr:`EtlKey.DRIFT`."""

    FIELDS_APPEARED = "fields_appeared"
    FIELDS_ABSENT = "fields_absent"
    FIELDS_DROPPED = "fields_dropped"
    UNDECLARED_FIELDS_DROPPED = "undeclared_fields_dropped"
    TYPES_CONFLICTED = "types_conflicted"
    NESTED_TYPES_CONFLICTED = "nested_types_conflicted"
