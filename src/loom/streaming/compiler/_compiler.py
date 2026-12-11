"""Streaming flow compiler: validates and compiles StreamFlow into CompiledPlan."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from loom.core.config import ConfigContext
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.catalog import StoreCatalog
from loom.streaming.compiler._bindings import resolve_flow_bindings
from loom.streaming.compiler._errors import CompilationIssue
from loom.streaming.compiler._plan import CompilationError, CompiledPlan
from loom.streaming.compiler.phases.build_plan import build_plan
from loom.streaming.compiler.phases.validate import (
    validate_delivery,
    validate_kafka,
    validate_mongo,
    validate_outputs,
    validate_resources,
    validate_shapes,
    validate_storage_sinks,
)
from loom.streaming.graph._flow import StreamFlow


def compile_flow(
    flow: StreamFlow[Any, Any],
    *,
    config: ConfigContext | Mapping[str, Any],
    installed: InstalledEntryPoints | None = None,
) -> CompiledPlan:
    """Compile a flow into an immutable plan.

    Args:
        flow: User-declared streaming flow.
        config: Canonical runtime config context used for binding
            resolution and Kafka settings extraction.
        installed: The entry points plugins resolve from; read from the environment when
            omitted. Add entries with ``InstalledEntryPoints.read().with_entries(...)``.
            An ``InstalledEntryPoints(...)`` built by hand is the whole set: loom's own
            store plugins and check sets are entry points too and are not added.
            Each call without it reads the environment: a process that calls this
            repeatedly, such as a warm Lambda, reads once and passes ``installed``.

    Returns:
        Immutable :class:`CompiledPlan` ready for adapter wiring.

    Raises:
        CompilationError: If binding resolution or any validation phase fails.
    """
    if installed is None:
        installed = InstalledEntryPoints.read()
    return _Compiler().compile(flow, _ensure_config_context(config), installed=installed)


class _Compiler:
    """Validates a StreamFlow and produces a CompiledPlan.

    Each validator is a pure function that returns a list of
    :class:`CompilationIssue` values; the compiler accumulates them and raises
    a single :class:`CompilationError` per phase gate.
    """

    def compile(
        self, flow: StreamFlow[Any, Any], ctx: ConfigContext, *, installed: InstalledEntryPoints
    ) -> CompiledPlan:
        """Run all validation phases then build the compiled plan."""
        errors: list[CompilationIssue] = []

        resolved_flow, binding_errors = resolve_flow_bindings(flow, ctx)
        errors.extend(binding_errors)
        if errors:
            raise CompilationError(errors)

        catalog = StoreCatalog.from_config(ctx, installed=installed)
        errors.extend(validate_kafka(resolved_flow, ctx))
        errors.extend(validate_delivery(resolved_flow, ctx))
        errors.extend(validate_mongo(resolved_flow, ctx))
        errors.extend(validate_storage_sinks(resolved_flow, ctx, catalog))
        errors.extend(validate_resources(resolved_flow))
        errors.extend(validate_shapes(resolved_flow))
        errors.extend(validate_outputs(resolved_flow))

        if errors:
            raise CompilationError(errors)

        return build_plan(resolved_flow, ctx, catalog)


def _ensure_config_context(
    source: ConfigContext | Mapping[str, Any],
) -> ConfigContext:
    """Normalize supported config inputs to a :class:`ConfigContext`."""
    if isinstance(source, ConfigContext):
        return source
    return ConfigContext.from_dict(source)
