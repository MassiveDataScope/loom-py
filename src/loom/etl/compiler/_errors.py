"""ETL compilation error types.

``ETLErrorCode``
    Machine-readable catalogue of every validation failure the compiler can
    raise. Each member carries the template of its issue, and
    ``ETLErrorCode.X.issue(...)`` builds it.

``ETLCompilationError``
    Structured exception carrying ``code``, ``component``, ``field``, and a
    human-readable message. The compiler raises one per failure, built from
    an issue with :meth:`ETLCompilationError.from_issue`.

``ConfigValueError``
    A ``FromConfig`` value a step cannot receive, with its
    ``ConfigValueFailure``. The executor raises it when the step runs; at
    compile time its message is the reason of an ``ETLCompilationError``.
"""

from __future__ import annotations

from enum import StrEnum, unique
from typing import Any, Final

from loom.core.config import ConfigError
from loom.core.errors import InvalidUse, InvalidValue
from loom.core.errors.codes import CompileIssue, IssueCode, Template
from loom.etl.declarative.source._from_config import type_label

_ALIAS: Final = "{alias}"
_NAME: Final = "{name}"
_FIELD: Final = "{field}"
_ALIAS_REASON: Final = Template("{component}.{alias}: {reason}", field=_ALIAS)
"""Issue of a step attribute (a ``FromConfig`` key or a ``WithAgent``) with its reason."""


@unique
class ETLErrorCode(IssueCode):
    """Catalogue of every compiler validation failure and the issue it renders."""

    INVALID_PARAMS_TYPE = (
        "INVALID_PARAMS_TYPE",
        Template(
            "{component}.execute: first parameter must be 'params: {expected}'", field="params"
        ),
    )
    INVALID_PARAMS_NAME = (
        "INVALID_PARAMS_NAME",
        Template(
            "{component}.execute: first parameter must be named 'params', got '{got}'",
            field="{got}",
        ),
    )
    MISSING_SOURCE_PARAMS = (
        "MISSING_SOURCE_PARAMS",
        Template(
            "{component}.execute: source(s) {missing} declared in sources but missing as "
            "keyword-only parameter(s) after '*'"
        ),
    )
    EXTRA_SOURCE_PARAMS = (
        "EXTRA_SOURCE_PARAMS",
        Template(
            "{component}.execute: parameter(s) {extra} declared after '*' but not found in "
            "sources or FromConfig values"
        ),
    )
    MISSING_PARAMS_FIELDS = (
        "MISSING_PARAMS_FIELDS",
        Template("{component} requires params fields {missing} not present in {context}"),
    )
    UNKNOWN_SOURCE_TABLE = (
        "UNKNOWN_SOURCE_TABLE",
        Template(
            "{component}: source '{alias}' references unknown table '{table_ref}'", field=_ALIAS
        ),
    )
    UNKNOWN_TARGET_TABLE = (
        "UNKNOWN_TARGET_TABLE",
        Template("{component}: target references unknown table '{table_ref}'"),
    )
    STORE_WITHOUT_CONNECTOR = (
        "STORE_WITHOUT_CONNECTOR",
        Template(
            "{component}: table '{table_ref}' is routed to store '{store}', and the engine of "
            "the run has no connector for backend '{backend}'"
        ),
    )
    STORE_ROW_SCOPED = (
        "STORE_ROW_SCOPED",
        Template(
            "{component}: table '{table_ref}' is routed to store '{store}' and its model is "
            "RowScoped, which the ETL does not read or write yet"
        ),
    )
    STORE_WRITE_UNSUPPORTED = (
        "STORE_WRITE_UNSUPPORTED",
        Template(
            "{component}: table '{table_ref}' is routed to store '{store}', which does not "
            "accept this write; the ETL only reads it"
        ),
    )
    STORE_MODEL_REFUSED = (
        "STORE_MODEL_REFUSED",
        Template("{component}: table '{table_ref}' {place}: {reason}"),
    )
    TEMP_NOT_PRODUCED = (
        "TEMP_NOT_PRODUCED",
        Template(
            "{component}: source '{alias}' references FromTemp({temp_name!r}) but no prior "
            "IntoTemp({temp_name!r}) found in the plan",
            field=_ALIAS,
        ),
    )
    UPSERT_NO_KEYS = (
        "UPSERT_NO_KEYS",
        Template(
            "{component}: {method}() requires at least one key column. "
            'Pass keys=("col",) to identify rows uniquely.'
        ),
    )
    UPSERT_UPDATE_COLUMNS_CONFLICT = (
        "UPSERT_UPDATE_COLUMNS_CONFLICT",
        Template(
            "{component}: {method}() never_update= and update_only= are mutually exclusive. "
            "Use one or the other, not both."
        ),
    )
    UPSERT_KEY_IN_NEVER_UPDATE = (
        "UPSERT_KEY_IN_NEVER_UPDATE",
        Template(
            "{component}: {method}() never_update={overlap} overlaps with {method} keys — key "
            "columns are never updated."
        ),
    )
    UPDATE_EMPTY_UPDATE_SET = (
        "UPDATE_EMPTY_UPDATE_SET",
        Template(
            "{component}: {method}() update_only={update_only} is fully covered by "
            "keys/partitions, which are always excluded from UPDATE SET — the MERGE would "
            "update no columns and the write would be a guaranteed no-op. List at least one "
            "non-key, non-partition column."
        ),
    )
    UPSERT_DELETE_FLAG_CONFLICT = (
        "UPSERT_DELETE_FLAG_CONFLICT",
        Template(
            "{component}: {method}() delete_flag={delete_flag!r} conflicts with {conflict}. "
            "The flag column is not written to the target.",
            field="delete_flag",
        ),
    )
    MISSING_GENERIC_PARAM = (
        "MISSING_GENERIC_PARAM",
        Template("{component}: missing generic parameter — use {kind}[YourParams] not bare {kind}"),
    )
    MISSING_TARGET = (
        "MISSING_TARGET",
        Template("{component}: 'target' is required but not declared"),
    )
    INVALID_TARGET_TYPE = (
        "INVALID_TARGET_TYPE",
        Template("{component}: 'target' must be IntoTable(...), IntoFile(...), or IntoTemp(...)"),
    )
    INVALID_PROCESS_ITEM = (
        "INVALID_PROCESS_ITEM",
        Template("{component}.processes: expected ETLProcess subclass or list thereof, got {item}"),
    )
    INVALID_STEP_ITEM = (
        "INVALID_STEP_ITEM",
        Template("{component}.steps: expected ETLStep subclass or list thereof, got {item}"),
    )
    DUPLICATE_TEMP_NAME = (
        "DUPLICATE_TEMP_NAME",
        Template(
            "{component}: IntoTemp({name!r}) already written by a prior step. Use is_fan_in=True "
            "on all writers to enable fan-in, or choose a unique name for each intermediate.",
            field=_NAME,
        ),
    )
    INVALID_TEMP_FAN_IN_MIX = (
        "INVALID_TEMP_FAN_IN_MIX",
        Template(
            "{component}: IntoTemp({name!r}) mixes is_fan_in=True and is_fan_in=False. All writers "
            "for the same intermediate must use the same mode.",
            field=_NAME,
        ),
    )
    INVALID_TEMP_SCOPE_MIX = (
        "INVALID_TEMP_SCOPE_MIX",
        Template(
            "{component}: IntoTemp({name!r}) mixes the scopes {first} and {second}. All writers "
            "for the same intermediate must use the same scope.",
            field=_NAME,
        ),
    )
    DUPLICATE_FAN_IN_WRITER = (
        "DUPLICATE_FAN_IN_WRITER",
        Template(
            "{component}: another step with this name already writes IntoTemp({name!r}). Each "
            "fan-in writer keeps its part under its step name; give the steps names that differ "
            "in more than upper case.",
            field=_NAME,
        ),
    )
    UNKNOWN_PARAM_FIELD = (
        "UNKNOWN_PARAM_FIELD",
        Template(
            "{component}: params expression references unknown field '{field_name}' on "
            "{params_type}",
            field="{field_name}",
        ),
    )
    UNKNOWN_TEMPLATE_FIELD = (
        "UNKNOWN_TEMPLATE_FIELD",
        Template(
            "{component}: file path template {path!r} references unknown field "
            "'{field_name}' on {params_type}",
            field="{field_name}",
        ),
    )
    MISSING_CONFIG_PARAMS = (
        "MISSING_CONFIG_PARAMS",
        Template(
            "{component}.execute: {marker} value(s) {missing} declared on the step but "
            "missing as keyword-only parameter(s) after '*'"
        ),
    )
    CONFIG_ALIAS_CONFLICT = (
        "CONFIG_ALIAS_CONFLICT",
        Template(
            "{component}: {marker} value(s) {aliases} share their name with a source alias "
            "or the injected 'client'; rename the attribute"
        ),
    )
    UNSUPPORTED_CONFIG_VALUE = (
        "UNSUPPORTED_CONFIG_VALUE",
        Template(
            "{component}: a StepSQL renders SQL and never calls execute(), so it cannot "
            "receive {marker} values"
        ),
    )
    UNRESOLVED_CONFIG_VALUE = "UNRESOLVED_CONFIG_VALUE", _ALIAS_REASON
    AGENT_NOT_FOUND = "AGENT_NOT_FOUND", _ALIAS_REASON
    AGENT_RUNNER_NOT_CONFIGURED = (
        "AGENT_RUNNER_NOT_CONFIGURED",
        Template(
            "{component}.{alias}: no agent runner is configured; declare an 'ai:' section "
            "in the runner config",
            field=_ALIAS,
        ),
    )
    AGENT_COMPILATION_FAILED = "AGENT_COMPILATION_FAILED", _ALIAS_REASON
    AGENT_OUTPUT_MISMATCH = "AGENT_OUTPUT_MISMATCH", _ALIAS_REASON
    AGENT_UNPRICED_BUDGET = "AGENT_UNPRICED_BUDGET", _ALIAS_REASON
    AGENT_BUDGET_UNENFORCEABLE = "AGENT_BUDGET_UNENFORCEABLE", _ALIAS_REASON
    AGENT_UNSUPPORTED_ENGINE = "AGENT_UNSUPPORTED_ENGINE", _ALIAS_REASON
    AGENT_COLUMN_COLLISION = "AGENT_COLUMN_COLLISION", _ALIAS_REASON

    HISTORIFY_KEYS_EMPTY = (
        "HISTORIFY_KEYS_EMPTY",
        Template(
            "{component}: IntoHistory 'keys' must contain at least one column name.",
            field="keys",
        ),
    )
    HISTORIFY_KEYS_TRACK_OVERLAP = (
        "HISTORIFY_KEYS_TRACK_OVERLAP",
        Template(
            "{component}: IntoHistory 'keys' and 'track' must not overlap. "
            "Conflicting columns: {overlap}",
            field="track",
        ),
    )
    HISTORIFY_EFFECTIVE_DATE_IN_TRACK = (
        "HISTORIFY_EFFECTIVE_DATE_IN_TRACK",
        Template(
            "{component}: IntoHistory 'effective_date' column {effective_date!r} cannot "
            "appear in 'track'. The effective_date is a temporal axis, not a dimension "
            "being tracked.",
            field="effective_date",
        ),
    )
    HISTORIFY_BOUNDARY_IN_KEYS = (
        "HISTORIFY_BOUNDARY_IN_KEYS",
        Template(
            "{component}: IntoHistory boundary columns {overlap} cannot appear in 'keys'.",
            field="valid_from",
        ),
    )
    HISTORIFY_BOUNDARY_IN_TRACK = (
        "HISTORIFY_BOUNDARY_IN_TRACK",
        Template(
            "{component}: IntoHistory boundary columns {overlap} cannot appear in 'track'.",
            field="track",
        ),
    )
    HISTORIFY_LOG_EFFECTIVE_DATE_NOT_COLUMN = (
        "HISTORIFY_LOG_EFFECTIVE_DATE_NOT_COLUMN",
        Template(
            "{component}: IntoHistory LOG mode requires 'effective_date' to be a column name "
            "(str), not a ParamExpr. In LOG mode each row carries its own timestamp.",
            field="effective_date",
        ),
    )
    HISTORIFY_DELETE_MARKER_REQUIRES_LOG = (
        "HISTORIFY_DELETE_MARKER_REQUIRES_LOG",
        Template(
            "{component}: IntoHistory 'delete_marker' requires LOG mode. "
            "SNAPSHOT deletions are governed by 'delete_policy'.",
            field="delete_marker",
        ),
    )
    HISTORIFY_DELETE_MARKER_DECLARED_COLUMN = (
        "HISTORIFY_DELETE_MARKER_DECLARED_COLUMN",
        Template(
            "{component}: IntoHistory 'delete_marker' {marker!r} must not name a key, track, "
            "overwrite, effective_date, boundary or partition_scope column.",
            field="delete_marker",
        ),
    )
    HISTORIFY_PARTITION_SCOPE_NOT_IN_KEYS = (
        "HISTORIFY_PARTITION_SCOPE_NOT_IN_KEYS",
        Template(
            "{component}: IntoHistory 'partition_scope' columns {columns} must be in 'keys'. "
            "An entity can move to another partition, and a run reads only the partitions of "
            "the incoming rows, so its earlier rows would stay open. Add a column to 'keys' "
            "only if it identifies the entity; otherwise remove it from 'partition_scope'.",
            field="partition_scope",
        ),
    )
    MODEL_COLUMN_TYPE_REFUSED = (
        "MODEL_COLUMN_TYPE_REFUSED",
        Template(
            "{component}: model {model} (table {table!r}) cannot be a lake table. {reason}",
            field=_FIELD,
        ),
    )
    JSON_LEAF_UNSUPPORTED = (
        "JSON_LEAF_UNSUPPORTED",
        Template(
            "{component}: {where} declares {reason}. "
            "Declare the leaf with a type a JSON value can hold (a list, array or struct "
            "needs its inner type or fields), or read the column as text and decode it "
            "in the step.",
            field="{path}",
        ),
    )
    MODEL_COLUMN_UNKNOWN = (
        "MODEL_COLUMN_UNKNOWN",
        Template(
            "{component}: {role} names column {field!r}, which model {model} does not "
            "declare for table {table!r}. Use one of {known}, or add the field to {model}.",
            field=_FIELD,
        ),
    )
    MODEL_PARTITION_UNKNOWN = (
        "MODEL_PARTITION_UNKNOWN",
        Template(
            "{component}: {method}() names partition column {field!r}, but model {model} "
            "(table {table!r}) declares __partition_by__ {partitions}. Use those columns, or "
            "change __partition_by__.",
            field=_FIELD,
        ),
    )
    MODEL_KEY_NOT_IN_FRAME = (
        "MODEL_KEY_NOT_IN_FRAME",
        Template(
            "{component}: model {model} (table {table!r}) {reason}, so its key cannot come "
            "from the frame and no default keys exist. Pass keys=(...) naming columns the "
            "frame carries; surrogate keys supplied by the frame are not supported yet.",
            field=_FIELD,
        ),
    )
    MODEL_SCHEMA_MODE_UNSUPPORTED = (
        "MODEL_SCHEMA_MODE_UNSUPPORTED",
        Template(
            "{component}: model {model} (table {table!r}) is written with schema mode "
            "{mode}, but a model target only allows STRICT. Use schema_mode=SchemaMode.STRICT; "
            "EVOLVE and OVERWRITE are not supported on a model target yet.",
            field=_FIELD,
        ),
    )
    MODEL_BOUNDARY_NOT_TEMPORAL = (
        "MODEL_BOUNDARY_NOT_TEMPORAL",
        Template(
            "{component}: model {model} (table {table!r}) declares valid_from column "
            "{field!r} with a type that holds no dates. Declare it as a date or a datetime.",
            field=_FIELD,
        ),
    )
    MODEL_DATE_TYPE_MISMATCH = (
        "MODEL_DATE_TYPE_MISMATCH",
        Template(
            "{component}: IntoHistory date_type={declared!r} contradicts model {model} "
            "(table {table!r}), whose {column!r} column holds {actual!r} values. Drop "
            "date_type= to follow the model, or change the column type.",
            field=_FIELD,
        ),
    )


class ETLCompilationError(InvalidUse):
    """Raised when an ETL class fails structural validation.

    Attributes:
        code:      Machine-readable :class:`ETLErrorCode`.
        component: Qualified name of the step or component that failed.
        field:     Optional name of the specific field or parameter involved.

    Example::

        raise ETLCompilationError.from_issue(ETLErrorCode.MISSING_TARGET.issue(component=MyStep))
    """

    def __init__(
        self,
        code: ETLErrorCode,
        component: str,
        message: str,
        *,
        field: str | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.component = component
        self.field = field

    @classmethod
    def from_issue(cls, issue: CompileIssue[ETLErrorCode]) -> ETLCompilationError:
        """Return the error that reports *issue*."""
        return cls(
            code=issue.code, component=issue.component, message=issue.message, field=issue.field
        )


class ConfigValueFailure(StrEnum):
    """Why a config value could not be supplied."""

    MISSING = "is not set"
    UNRESOLVED = "cannot be resolved (check its interpolations and resolvers)"
    INVALID = "does not validate as"


class ConfigValueError(ConfigError):
    """A declared config value is missing, unresolvable or of the wrong type.

    The message names the key and the expected type only; neither the value
    nor the exception that rejected it is attached.

    Attributes:
        key: Dot-separated config path.
        failure: Why the value could not be supplied.
    """

    def __init__(self, key: str, value_type: object, failure: ConfigValueFailure) -> None:
        reason = failure.value
        if failure is ConfigValueFailure.INVALID:
            reason = f"{reason} {type_label(value_type)!r}"
        super().__init__(f"Config key {key!r} {reason}")
        self.key = key
        self.failure = failure


class InvalidStageError(InvalidValue):
    """Raised when a selection names a step or process absent from the compiled plan.

    Args:
        unknown: The selected names that match no step or process.

    Attributes:
        unknown: The selected names that match no step or process.
    """

    def __init__(self, unknown: frozenset[str]) -> None:
        self.unknown = frozenset(unknown)
        super().__init__(
            f"Unknown step or process names: {sorted(self.unknown)!r}. "
            "Check that the names match the class names of your ETLStep or ETLProcess subclasses."
        )

    def __reduce__(self) -> tuple[type[InvalidStageError], tuple[frozenset[str]], dict[str, Any]]:
        return type(self), (self.unknown,), self.__dict__
