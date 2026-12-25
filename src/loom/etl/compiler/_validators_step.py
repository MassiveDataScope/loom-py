"""Step-level compile-time validators."""

from __future__ import annotations

import inspect
import logging
from dataclasses import dataclass
from functools import cached_property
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
from loom.etl.compiler._validators_model import ModelCheck
from loom.etl.declarative._declared_table import ModelBoundSpec
from loom.etl.declarative._path_template import PathTemplate
from loom.etl.declarative.expr._params import ParamExpr
from loom.etl.declarative.source import FileSourceSpec, TableSourceSpec
from loom.etl.declarative.target import AppendSpec, MergeSpec, TableSpec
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
class ExecuteSignature:
    """The ``execute`` signature of a step and the aliases it must receive."""

    step_type: type[Any]
    params_type: type[Any]
    source_aliases: frozenset[str] = frozenset()
    config_aliases: frozenset[str] = frozenset()
    agent_aliases: frozenset[str] = frozenset()

    @cached_property
    def _parameters(self) -> list[inspect.Parameter]:
        """Parameters of ``execute``; none when it is not callable."""
        execute = self.step_type.execute
        return list(inspect.signature(execute).parameters.values()) if callable(execute) else []

    @cached_property
    def _kw_only(self) -> dict[str, inspect.Parameter]:
        """Keyword-only parameters of ``execute`` by name."""
        return {p.name: p for p in self._parameters if p.kind is inspect.Parameter.KEYWORD_ONLY}

    @property
    def _is_sql(self) -> bool:
        """Whether the step is a SQL step."""
        return issubclass(self.step_type, StepSQL)

    @property
    def _is_client(self) -> bool:
        """Whether the step is a client step."""
        return issubclass(self.step_type, ClientStep)

    def check(self) -> None:
        """Validate execute() params and keyword-only source, config and agent bindings."""
        self._check_params_arg()
        if self._is_sql:
            self._check_no_injected_values()
            return
        if self._is_client:
            self._check_injected_params(taken=frozenset({"client"}))
            return
        self._check_injected_params(taken=self.source_aliases)
        self._check_missing_frames()
        self._check_extra_frames()

    def _check_params_arg(self) -> None:
        positional_kinds = {
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.POSITIONAL_ONLY,
        }
        positional = [
            p for p in self._parameters if p.kind in positional_kinds and p.name != "self"
        ]
        if not positional:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.INVALID_PARAMS_TYPE.issue(
                    component=self.step_type, expected=self.params_type.__name__
                )
            )
        first = positional[0]
        if first.name != "params":
            raise ETLCompilationError.from_issue(
                ETLErrorCode.INVALID_PARAMS_NAME.issue(component=self.step_type, got=first.name)
            )

    def _check_no_injected_values(self) -> None:
        if self.config_aliases:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.UNSUPPORTED_CONFIG_VALUE.issue(
                    component=self.step_type, marker="FromConfig"
                )
            )
        if self.agent_aliases:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.UNSUPPORTED_CONFIG_VALUE.issue(
                    component=self.step_type, marker="WithAgent"
                )
            )

    def _check_injected_params(self, *, taken: frozenset[str]) -> None:
        self._check_config_params(self.config_aliases, taken=taken)
        self._check_config_params(self.agent_aliases, taken=taken, marker="WithAgent")

    def _check_config_params(
        self, aliases: frozenset[str], *, taken: frozenset[str], marker: str = "FromConfig"
    ) -> None:
        conflict = aliases & taken
        if conflict:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.CONFIG_ALIAS_CONFLICT.issue(
                    component=self.step_type, marker=marker, aliases=str(sorted(conflict))
                )
            )
        missing = aliases - set(self._kw_only)
        if missing:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.MISSING_CONFIG_PARAMS.issue(
                    component=self.step_type, marker=marker, missing=str(sorted(missing))
                )
            )

    def _check_missing_frames(self) -> None:
        missing = self.source_aliases - set(self._kw_only)
        if missing:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.MISSING_SOURCE_PARAMS.issue(
                    component=self.step_type, missing=str(sorted(missing))
                )
            )

    def _check_extra_frames(self) -> None:
        allowed = self.source_aliases | self.config_aliases | self.agent_aliases
        extra = set(self._kw_only) - allowed
        if extra:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.EXTRA_SOURCE_PARAMS.issue(
                    component=self.step_type, extra=str(sorted(extra))
                )
            )


@dataclass(frozen=True)
class HistorifyRules:
    """Compile-time constraints of an IntoHistory target spec."""

    step_type: type[Any]
    spec: _HistorifySpecLike

    @staticmethod
    def applies_to(spec: object) -> bool:
        """Whether *spec* is a historify spec these rules can check."""
        return (
            isinstance(getattr(spec, "keys", None), tuple)
            and hasattr(spec, "effective_date")
            and hasattr(spec, "table_ref")
        )

    def check(self) -> None:
        """Raise on a broken constraint and warn on risky defaults, in a fixed order."""
        self._check_keys_non_empty()
        self._check_keys_track_disjoint()
        self._check_effective_date_not_in_track()
        self._check_boundary_cols_disjoint()
        self._check_log_mode_not_param_expr()
        self._check_delete_marker()
        self._check_partition_scope_in_keys()
        self._warn_no_partition_scope()
        self._warn_rerun_without_scope()
        self._warn_track_none()

    def _check_keys_non_empty(self) -> None:
        if not self.spec.keys:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.HISTORIFY_KEYS_EMPTY.issue(component=self.step_type)
            )

    def _check_keys_track_disjoint(self) -> None:
        if self.spec.track is None:
            return
        overlap = frozenset(self.spec.keys) & frozenset(self.spec.track)
        if overlap:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.HISTORIFY_KEYS_TRACK_OVERLAP.issue(
                    component=self.step_type, overlap=str(sorted(overlap))
                )
            )

    def _check_effective_date_not_in_track(self) -> None:
        """Raise if effective_date column name appears in track."""
        spec = self.spec
        if spec.track is None or not isinstance(spec.effective_date, str):
            return
        if spec.effective_date in spec.track:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.HISTORIFY_EFFECTIVE_DATE_IN_TRACK.issue(
                    component=self.step_type, effective_date=spec.effective_date
                )
            )

    def _check_boundary_cols_disjoint(self) -> None:
        """Raise if valid_from / valid_to / deleted_at clash with keys or track."""
        spec = self.spec
        boundary = {spec.valid_from, spec.valid_to, spec.deleted_at}
        overlap_keys = boundary & frozenset(spec.keys)
        if overlap_keys:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.HISTORIFY_BOUNDARY_IN_KEYS.issue(
                    component=self.step_type, overlap=str(sorted(overlap_keys))
                )
            )
        if spec.track is not None:
            overlap_track = boundary & frozenset(spec.track)
            if overlap_track:
                raise ETLCompilationError.from_issue(
                    ETLErrorCode.HISTORIFY_BOUNDARY_IN_TRACK.issue(
                        component=self.step_type, overlap=str(sorted(overlap_track))
                    )
                )

    def _check_log_mode_not_param_expr(self) -> None:
        """Raise if LOG mode uses a ParamExpr as effective_date (must be a column name)."""
        if str(self.spec.mode) != "log":
            return
        if isinstance(self.spec.effective_date, ParamExpr):
            raise ETLCompilationError.from_issue(
                ETLErrorCode.HISTORIFY_LOG_EFFECTIVE_DATE_NOT_COLUMN.issue(component=self.step_type)
            )

    def _check_delete_marker(self) -> None:
        """Raise if delete_marker is set outside LOG mode or names a declared column."""
        spec = self.spec
        marker = spec.delete_marker
        if marker is None:
            return
        if str(spec.mode) != "log":
            raise ETLCompilationError.from_issue(
                ETLErrorCode.HISTORIFY_DELETE_MARKER_REQUIRES_LOG.issue(component=self.step_type)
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
                    component=self.step_type, marker=marker
                )
            )

    def _check_partition_scope_in_keys(self) -> None:
        outside_keys = frozenset(self.spec.partition_scope or ()) - frozenset(self.spec.keys)
        if outside_keys:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.HISTORIFY_PARTITION_SCOPE_NOT_IN_KEYS.issue(
                    component=self.step_type, columns=str(sorted(outside_keys))
                )
            )

    def _warn_no_partition_scope(self) -> None:
        if self.spec.partition_scope is None:
            _log.warning(
                ETLEvent.HISTORIFY_SCOPE_MISSING, extra={ETLKey.STEP: self.step_type.__qualname__}
            )

    def _warn_rerun_without_scope(self) -> None:
        if self.spec.allow_temporal_rerun and self.spec.partition_scope is None:
            _log.warning(
                ETLEvent.HISTORIFY_RERUN_UNSCOPED, extra={ETLKey.STEP: self.step_type.__qualname__}
            )

    def _warn_track_none(self) -> None:
        if self.spec.track is None:
            _log.warning(
                ETLEvent.HISTORIFY_TRACK_INFERRED, extra={ETLKey.STEP: self.step_type.__qualname__}
            )


@dataclass(frozen=True)
class StepCompilationContext:
    """Carries resolved step data required by per-step validators."""

    step_type: type[Any]
    params_type: type[Any]
    source_bindings: tuple[SourceBinding, ...]
    target_binding: TargetBinding
    config_bindings: tuple[ConfigValueBinding, ...] = ()
    agent_bindings: tuple[AgentBinding, ...] = ()

    @property
    def execute_signature(self) -> ExecuteSignature:
        """The execute() signature rules of this step."""
        return ExecuteSignature(
            step_type=self.step_type,
            params_type=self.params_type,
            source_aliases=frozenset(b.alias for b in self.source_bindings),
            config_aliases=frozenset(b.alias for b in self.config_bindings),
            agent_aliases=frozenset(b.alias for b in self.agent_bindings),
        )

    @property
    def _declared_param_names(self) -> frozenset[str] | None:
        """Struct fields and public properties of the params class; ``None`` when not a struct."""
        params_type = self.params_type
        try:
            if not (isinstance(params_type, type) and issubclass(params_type, msgspec.Struct)):
                return None
            fields = frozenset(f.name for f in msgspec.structs.fields(params_type))
        except Exception:
            return None
        properties = frozenset(
            name
            for name, member in inspect.getmembers(params_type)
            if isinstance(member, property) and not name.startswith("_")
        )
        return fields | properties

    def warn_append_target(self) -> None:
        """Log a warning when the step appends to its target table."""
        spec = self.target_binding.spec
        if isinstance(spec, AppendSpec):
            _log.warning(
                ETLEvent.APPEND_TARGET_COMPILED,
                extra={ETLKey.STEP: self.step_type.__name__, ETLKey.TABLE: spec.table_ref.ref},
            )

    def validate(self) -> None:
        """Validate signature, models, merge, history, param expressions, then file paths."""
        self.execute_signature.check()
        self.check_models()
        validate_json_shapes(self.step_type, self.source_bindings, self.target_binding)
        self.check_merge_spec()
        self.check_historify()
        self.check_param_exprs()
        self.check_file_path_templates()

    def check_models(self) -> None:
        """Check each table source declared with a model, then such a table target.

        Raises:
            ETLCompilationError: A source or target breaks a rule of its model.
        """
        for binding in self.source_bindings:
            if isinstance(binding.spec, TableSourceSpec) and binding.spec.model is not None:
                ModelCheck(self.step_type, binding.spec).run()
        target = self.target_binding.spec
        if isinstance(target, TableSpec) and target.model is not None:
            ModelCheck(self.step_type, target).run()

    def check_merge_spec(self) -> None:
        """Validate the merge constraints of an upsert or update target; other specs pass.

        Raises:
            ETLCompilationError: The keys, never_update, update_only or delete flag break a
                merge rule.
        """
        spec = self.target_binding.spec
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
                    code.issue(component=self.step_type, method=spec.method, **details)
                )

    def check_historify(self) -> None:
        """Validate IntoHistory constraints on the target; other specs pass."""
        spec = self.target_binding.spec
        if HistorifyRules.applies_to(spec):
            HistorifyRules(self.step_type, cast(_HistorifySpecLike, spec)).check()

    def check_param_exprs(self) -> None:
        """Raise when any ParamExpr references an undeclared params field.

        A reference is declared when it is a struct field of the params type or a
        public ``property`` on the class — computed read-only params resolve
        through the same ``getattr`` chain at runtime as plain fields.
        """
        exprs = [expr for binding in self.source_bindings for expr in binding.spec.declared_params]
        target_spec = self.target_binding.spec
        if isinstance(target_spec, ModelBoundSpec):
            exprs.extend(target_spec.declared_params)

        known = self._declared_param_names
        if known is None:
            return

        for expr in exprs:
            field_name = expr.path[0]
            if field_name not in known:
                raise ETLCompilationError.from_issue(
                    ETLErrorCode.UNKNOWN_PARAM_FIELD.issue(
                        component=self.step_type,
                        field_name=field_name,
                        params_type=self.params_type.__name__,
                    )
                )

    def check_file_path_templates(self) -> None:
        """Raise when a literal file path template references an undeclared field.

        Only non-alias paths are validated: alias URIs live in environment
        config (``storage.files``) and are resolved — and template-checked —
        at runtime.  As in :meth:`check_param_exprs`, public ``property``
        names on the params class count as known fields — template resolution
        uses the same ``getattr`` at runtime.
        """
        known = self._declared_param_names
        if known is None:
            return

        paths: list[str] = []
        for binding in self.source_bindings:
            spec = binding.spec
            if isinstance(spec, FileSourceSpec) and not spec.is_alias:
                paths.append(spec.path)
        target_spec = self.target_binding.spec
        if isinstance(target_spec, FileSpec) and not target_spec.is_alias:
            paths.append(target_spec.path)

        for path in paths:
            for field_name in PathTemplate(path).fields:
                if field_name not in known:
                    raise ETLCompilationError.from_issue(
                        ETLErrorCode.UNKNOWN_TEMPLATE_FIELD.issue(
                            component=self.step_type,
                            field_name=field_name,
                            path=path,
                            params_type=self.params_type.__name__,
                        )
                    )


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


__all__ = [
    "ExecuteSignature",
    "HistorifyRules",
    "StepCompilationContext",
    "validate_params_compat",
]
