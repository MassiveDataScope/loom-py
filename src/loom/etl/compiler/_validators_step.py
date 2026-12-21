"""Step-level compile-time validators."""

from __future__ import annotations

import inspect
import logging
from dataclasses import dataclass
from typing import Any, Protocol, cast

import msgspec

from loom.etl.compiler._errors import ETLCompilationError, ETLErrorCode
from loom.etl.compiler._plan import (
    AgentBinding,
    ConfigValueBinding,
    SourceBinding,
    TargetBinding,
)
from loom.etl.compiler._validators_json import validate_json_shapes
from loom.etl.compiler._validators_model import validate_model_sources, validate_model_target
from loom.etl.declarative._declared_table import ModelBoundSpec
from loom.etl.declarative._path_template import PathTemplate
from loom.etl.declarative.expr._params import ParamExpr
from loom.etl.declarative.source import FileSourceSpec
from loom.etl.declarative.target import MergeSpec, TargetSpec
from loom.etl.declarative.target._file import FileSpec
from loom.etl.event import ETLEvent, ETLKey
from loom.etl.pipeline._step_client import ClientStep
from loom.etl.pipeline._step_sql import StepSQL

_log = logging.getLogger(__name__)


class _HistorifySpecLike(Protocol):
    keys: tuple[str, ...]
    effective_date: Any
    mode: Any
    track: tuple[str, ...] | None
    overwrite: tuple[str, ...] | None
    valid_from: str
    valid_to: str
    deleted_at: str
    partition_scope: tuple[str, ...] | None
    allow_temporal_rerun: bool
    delete_marker: str | None


@dataclass(frozen=True)
class StepCompilationContext:
    """Carries resolved step data required by per-step validators."""

    step_type: type[Any]
    params_type: type[Any]
    source_bindings: tuple[SourceBinding, ...]
    target_binding: TargetBinding
    config_bindings: tuple[ConfigValueBinding, ...] = ()
    agent_bindings: tuple[AgentBinding, ...] = ()


def validate_step(ctx: StepCompilationContext) -> None:
    """Validate signature, models, merge, history, param expressions, then file paths."""
    validate_execute_signature(
        ctx.step_type,
        ctx.params_type,
        ctx.source_bindings,
        ctx.config_bindings,
        ctx.agent_bindings,
    )
    validate_model_sources(ctx.step_type, (binding.spec for binding in ctx.source_bindings))
    validate_model_target(ctx.step_type, ctx.target_binding.spec)
    validate_json_shapes(ctx.step_type, ctx.source_bindings, ctx.target_binding)
    validate_merge_spec(ctx.step_type, ctx.target_binding.spec)
    validate_historify_spec(ctx.step_type, ctx.target_binding.spec)
    validate_param_exprs(ctx.step_type, ctx.params_type, ctx.source_bindings, ctx.target_binding)
    validate_file_path_templates(
        ctx.step_type, ctx.params_type, ctx.source_bindings, ctx.target_binding
    )


def validate_execute_signature(
    step_type: type[Any],
    params_type: type[Any],
    source_bindings: tuple[SourceBinding, ...],
    config_bindings: tuple[ConfigValueBinding, ...] = (),
    agent_bindings: tuple[AgentBinding, ...] = (),
) -> None:
    """Validate execute() params and keyword-only source, config and agent bindings."""
    sig = inspect.signature(step_type.execute)
    params = list(sig.parameters.values())
    _validate_params_arg(step_type, params, params_type)
    config_aliases = {b.alias for b in config_bindings}
    agent_aliases = {b.alias for b in agent_bindings}
    if _is_sql_step_type(step_type):
        _check_no_injected_values(step_type, config_aliases, agent_aliases)
        return
    kw_only = _collect_kw_only_frames(params)
    if _is_client_step_type(step_type):
        _check_injected_params(step_type, config_aliases, agent_aliases, kw_only, taken={"client"})
        return
    source_aliases = {b.alias for b in source_bindings}
    _check_injected_params(step_type, config_aliases, agent_aliases, kw_only, taken=source_aliases)
    _check_missing_frames(step_type, source_aliases, kw_only)
    _check_extra_frames(step_type, source_aliases | config_aliases | agent_aliases, kw_only)


def validate_params_compat(
    component_type: type[Any],
    component_params: type[Any],
    context_params: type[Any],
) -> None:
    """Raise if component_params requires fields absent from context_params."""
    if component_params is context_params:
        return
    if issubclass(context_params, component_params):
        return
    component_fields = {f.name for f in msgspec.structs.fields(component_params)}
    context_fields = {f.name for f in msgspec.structs.fields(context_params)}
    missing = component_fields - context_fields
    if missing:
        raise ETLCompilationError.from_issue(
            ETLErrorCode.MISSING_PARAMS_FIELDS.issue(
                component=component_type,
                missing=str(sorted(missing)),
                context=context_params.__name__,
            )
        )


def _validate_params_arg(
    step_type: type[Any],
    params: list[inspect.Parameter],
    params_type: type[Any],
) -> None:
    positional_kinds = {
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
        inspect.Parameter.POSITIONAL_ONLY,
    }
    positional = [p for p in params if p.kind in positional_kinds and p.name != "self"]
    if not positional:
        raise ETLCompilationError.from_issue(
            ETLErrorCode.INVALID_PARAMS_TYPE.issue(
                component=step_type, expected=params_type.__name__
            )
        )
    first = positional[0]
    if first.name != "params":
        raise ETLCompilationError.from_issue(
            ETLErrorCode.INVALID_PARAMS_NAME.issue(component=step_type, got=first.name)
        )


def _collect_kw_only_frames(params: list[inspect.Parameter]) -> dict[str, inspect.Parameter]:
    return {p.name: p for p in params if p.kind is inspect.Parameter.KEYWORD_ONLY}


def _is_sql_step_type(step_type: type[Any]) -> bool:
    return issubclass(step_type, StepSQL)


def _is_client_step_type(step_type: type[Any]) -> bool:
    return issubclass(step_type, ClientStep)


def _check_no_injected_values(
    step_type: type[Any], config_aliases: set[str], agent_aliases: set[str]
) -> None:
    if config_aliases:
        raise ETLCompilationError.from_issue(
            ETLErrorCode.UNSUPPORTED_CONFIG_VALUE.issue(component=step_type, marker="FromConfig")
        )
    if agent_aliases:
        raise ETLCompilationError.from_issue(
            ETLErrorCode.UNSUPPORTED_CONFIG_VALUE.issue(component=step_type, marker="WithAgent")
        )


def _check_injected_params(
    step_type: type[Any],
    config_aliases: set[str],
    agent_aliases: set[str],
    kw_only: dict[str, inspect.Parameter],
    *,
    taken: set[str],
) -> None:
    _check_config_params(step_type, config_aliases, kw_only, taken=taken)
    _check_config_params(step_type, agent_aliases, kw_only, taken=taken, marker="WithAgent")


def _check_config_params(
    step_type: type[Any],
    aliases: set[str],
    kw_only: dict[str, inspect.Parameter],
    *,
    taken: set[str],
    marker: str = "FromConfig",
) -> None:
    conflict = aliases & taken
    if conflict:
        raise ETLCompilationError.from_issue(
            ETLErrorCode.CONFIG_ALIAS_CONFLICT.issue(
                component=step_type, marker=marker, aliases=str(sorted(conflict))
            )
        )
    missing = aliases - set(kw_only)
    if missing:
        raise ETLCompilationError.from_issue(
            ETLErrorCode.MISSING_CONFIG_PARAMS.issue(
                component=step_type, marker=marker, missing=str(sorted(missing))
            )
        )


def _check_missing_frames(
    step_type: type[Any],
    source_aliases: set[str],
    kw_only: dict[str, inspect.Parameter],
) -> None:
    missing = source_aliases - set(kw_only)
    if missing:
        raise ETLCompilationError.from_issue(
            ETLErrorCode.MISSING_SOURCE_PARAMS.issue(
                component=step_type, missing=str(sorted(missing))
            )
        )


def _check_extra_frames(
    step_type: type[Any],
    source_aliases: set[str],
    kw_only: dict[str, inspect.Parameter],
) -> None:
    extra = set(kw_only) - source_aliases
    if extra:
        raise ETLCompilationError.from_issue(
            ETLErrorCode.EXTRA_SOURCE_PARAMS.issue(component=step_type, extra=str(sorted(extra)))
        )


def validate_param_exprs(
    step_type: type[Any],
    params_type: type[Any],
    source_bindings: tuple[SourceBinding, ...],
    target_binding: TargetBinding,
) -> None:
    """Raise when any ParamExpr references an undeclared params field.

    A reference is declared when it is a struct field of *params_type* or a
    public ``property`` on the class — computed read-only params resolve
    through the same ``getattr`` chain at runtime as plain fields.
    """
    exprs = [expr for binding in source_bindings for expr in binding.spec.declared_params]
    target_spec = target_binding.spec
    if isinstance(target_spec, ModelBoundSpec):
        exprs.extend(target_spec.declared_params)

    known = _known_fields(params_type)
    if known is None:
        return
    known = known | _class_properties(params_type)

    for expr in exprs:
        field_name = expr.path[0]
        if field_name not in known:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.UNKNOWN_PARAM_FIELD.issue(
                    component=step_type, field_name=field_name, params_type=params_type.__name__
                )
            )


def validate_file_path_templates(
    step_type: type[Any],
    params_type: type[Any],
    source_bindings: tuple[SourceBinding, ...],
    target_binding: TargetBinding,
) -> None:
    """Raise when a literal file path template references an undeclared field.

    Only non-alias paths are validated: alias URIs live in environment
    config (``storage.files``) and are resolved — and template-checked —
    at runtime.  As in :func:`validate_param_exprs`, public ``property``
    names on the params class count as known fields — template resolution
    uses the same ``getattr`` at runtime.
    """
    known = _known_fields(params_type)
    if known is None:
        return
    known = known | _class_properties(params_type)

    paths: list[str] = []
    for binding in source_bindings:
        spec = binding.spec
        if isinstance(spec, FileSourceSpec) and not spec.is_alias:
            paths.append(spec.path)
    target_spec = target_binding.spec
    if isinstance(target_spec, FileSpec) and not target_spec.is_alias:
        paths.append(target_spec.path)

    for path in paths:
        for field_name in PathTemplate(path).fields:
            if field_name not in known:
                raise ETLCompilationError.from_issue(
                    ETLErrorCode.UNKNOWN_TEMPLATE_FIELD.issue(
                        component=step_type,
                        field_name=field_name,
                        path=path,
                        params_type=params_type.__name__,
                    )
                )


def _known_fields(params_type: type[Any]) -> frozenset[str] | None:
    try:
        if not (isinstance(params_type, type) and issubclass(params_type, msgspec.Struct)):
            return None
        return frozenset(f.name for f in msgspec.structs.fields(params_type))
    except Exception:
        return None


def _class_properties(params_type: type[Any]) -> frozenset[str]:
    """Public ``property`` names declared on *params_type* (class inspection).

    Only properties count — methods and private names stay unknown.
    """
    return frozenset(
        name
        for name, member in inspect.getmembers(params_type)
        if isinstance(member, property) and not name.startswith("_")
    )


def _is_historify_like(spec: object) -> bool:
    return (
        isinstance(getattr(spec, "keys", None), tuple)
        and hasattr(spec, "effective_date")
        and hasattr(spec, "table_ref")
    )


def validate_merge_spec(step_type: type[Any], spec: TargetSpec) -> None:
    """Validate the merge constraints of an upsert or update spec; other specs pass.

    Raises:
        ETLCompilationError: The keys, never_update, update_only or delete flag break a
            merge rule.
    """
    if not isinstance(spec, MergeSpec):
        return
    rules: tuple[tuple[bool, ETLErrorCode, dict[str, object]], ...] = (
        (not spec.keys, ETLErrorCode.UPSERT_NO_KEYS, {}),
        (
            bool(spec.never_update and spec.update_only),
            ETLErrorCode.UPSERT_UPDATE_COLUMNS_CONFLICT,
            {},
        ),
        (
            bool(spec.never_updated_keys),
            ETLErrorCode.UPSERT_KEY_IN_NEVER_UPDATE,
            {"overlap": str(sorted(spec.never_updated_keys))},
        ),
        (
            spec.delete_flag_conflict is not None,
            ETLErrorCode.UPSERT_DELETE_FLAG_CONFLICT,
            {"delete_flag": spec.delete_flag, "conflict": spec.delete_flag_conflict},
        ),
        (
            spec.is_no_op,
            ETLErrorCode.UPDATE_EMPTY_UPDATE_SET,
            {"update_only": str(sorted(spec.update_only))},
        ),
    )
    for broken, code, details in rules:
        if broken:
            raise ETLCompilationError.from_issue(
                code.issue(component=step_type, method=spec.method, **details)
            )


def validate_historify_spec(step_type: type[Any], spec: TargetSpec) -> None:
    """Validate IntoHistory-specific constraints at compile time.

    Belt-and-suspenders check: :class:`~loom.etl.declarative.target.IntoHistory` already
    validates these constraints at construction time, but this validator
    runs again at compile time to catch any directly-constructed
    :class:`~loom.etl.declarative.target.HistorifySpec` instances that bypassed the builder.

    Args:
        step_type: The step class being compiled (used in error messages).
        spec:      Compiled target spec to inspect.
    """
    if not _is_historify_like(spec):
        return
    historify = cast(_HistorifySpecLike, spec)
    _check_historify_keys_non_empty(step_type, historify)
    _check_historify_keys_track_disjoint(step_type, historify)
    _check_historify_effective_date_not_in_track(step_type, historify)
    _check_historify_boundary_cols_disjoint(step_type, historify)
    _check_historify_log_mode_not_param_expr(step_type, historify)
    _check_historify_delete_marker(step_type, historify)
    _warn_historify_no_partition_scope(step_type, historify)
    _warn_historify_rerun_without_scope(step_type, historify)
    _warn_historify_track_none(step_type, historify)


def _check_historify_keys_non_empty(step_type: type[Any], spec: _HistorifySpecLike) -> None:
    if not spec.keys:
        raise ETLCompilationError.from_issue(
            ETLErrorCode.HISTORIFY_KEYS_EMPTY.issue(component=step_type)
        )


def _check_historify_keys_track_disjoint(step_type: type[Any], spec: _HistorifySpecLike) -> None:
    if spec.track is None:
        return
    overlap = frozenset(spec.keys) & frozenset(spec.track)
    if overlap:
        raise ETLCompilationError.from_issue(
            ETLErrorCode.HISTORIFY_KEYS_TRACK_OVERLAP.issue(
                component=step_type, overlap=str(sorted(overlap))
            )
        )


def _check_historify_effective_date_not_in_track(
    step_type: type[Any], spec: _HistorifySpecLike
) -> None:
    """Raise if effective_date column name appears in track."""
    if spec.track is None or not isinstance(spec.effective_date, str):
        return
    if spec.effective_date in spec.track:
        raise ETLCompilationError.from_issue(
            ETLErrorCode.HISTORIFY_EFFECTIVE_DATE_IN_TRACK.issue(
                component=step_type, effective_date=spec.effective_date
            )
        )


def _check_historify_boundary_cols_disjoint(step_type: type[Any], spec: _HistorifySpecLike) -> None:
    """Raise if valid_from / valid_to / deleted_at clash with keys or track."""
    boundary = {spec.valid_from, spec.valid_to, spec.deleted_at}
    overlap_keys = boundary & frozenset(spec.keys)
    if overlap_keys:
        raise ETLCompilationError.from_issue(
            ETLErrorCode.HISTORIFY_BOUNDARY_IN_KEYS.issue(
                component=step_type, overlap=str(sorted(overlap_keys))
            )
        )
    if spec.track is not None:
        overlap_track = boundary & frozenset(spec.track)
        if overlap_track:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.HISTORIFY_BOUNDARY_IN_TRACK.issue(
                    component=step_type, overlap=str(sorted(overlap_track))
                )
            )


def _check_historify_log_mode_not_param_expr(
    step_type: type[Any], spec: _HistorifySpecLike
) -> None:
    """Raise if LOG mode uses a ParamExpr as effective_date (must be a column name)."""
    if str(spec.mode) != "log":
        return
    if isinstance(spec.effective_date, ParamExpr):
        raise ETLCompilationError.from_issue(
            ETLErrorCode.HISTORIFY_LOG_EFFECTIVE_DATE_NOT_COLUMN.issue(component=step_type)
        )


def _check_historify_delete_marker(step_type: type[Any], spec: _HistorifySpecLike) -> None:
    """Raise if delete_marker is set outside LOG mode or names a declared column."""
    marker = spec.delete_marker
    if marker is None:
        return
    if str(spec.mode) != "log":
        raise ETLCompilationError.from_issue(
            ETLErrorCode.HISTORIFY_DELETE_MARKER_REQUIRES_LOG.issue(component=step_type)
        )
    declared = {
        *spec.keys,
        *(spec.track or ()),
        *(spec.overwrite or ()),
        str(spec.effective_date),
        spec.valid_from,
        spec.valid_to,
        spec.deleted_at,
        *(spec.partition_scope or ()),
    }
    if marker in declared:
        raise ETLCompilationError.from_issue(
            ETLErrorCode.HISTORIFY_DELETE_MARKER_DECLARED_COLUMN.issue(
                component=step_type, marker=marker
            )
        )


def _warn_historify_no_partition_scope(step_type: type[Any], spec: _HistorifySpecLike) -> None:
    if spec.partition_scope is None:
        _log.warning(ETLEvent.HISTORIFY_SCOPE_MISSING, extra={ETLKey.STEP: step_type.__qualname__})


def _warn_historify_rerun_without_scope(step_type: type[Any], spec: _HistorifySpecLike) -> None:
    if spec.allow_temporal_rerun and spec.partition_scope is None:
        _log.warning(ETLEvent.HISTORIFY_RERUN_UNSCOPED, extra={ETLKey.STEP: step_type.__qualname__})


def _warn_historify_track_none(step_type: type[Any], spec: _HistorifySpecLike) -> None:
    if spec.track is None:
        _log.warning(ETLEvent.HISTORIFY_TRACK_INFERRED, extra={ETLKey.STEP: step_type.__qualname__})


__all__ = [
    "StepCompilationContext",
    "validate_execute_signature",
    "validate_historify_spec",
    "validate_param_exprs",
    "validate_params_compat",
    "validate_step",
    "validate_merge_spec",
]
