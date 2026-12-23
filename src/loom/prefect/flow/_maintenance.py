"""Prefect flow factory for MaintenanceStep — mirrors etl_flow() structure."""

from __future__ import annotations

from typing import Any

import msgspec

from loom.core.checks import CheckRun, CheckScope
from loom.core.environment import Environment, process_variables
from loom.core.environment_variables import STORAGE_CONFIG_VARIABLE
from loom.core.observability import Observability, Scope
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.etl.deployment._params import resolve_run_params
from loom.etl.maintenance._runner import MaintenanceRunner
from loom.etl.maintenance._step import MaintenanceStep
from loom.etl.runner.config_loader import ETLConfig
from loom.prefect._meta import FlowIdentity
from loom.prefect._summary import set_run_summary
from loom.prefect.flow._assemble import FlowSettings
from loom.prefect.flow._common import prefect_run_anchor
from loom.prefect.flow._kind import FlowKind
from loom.prefect.flow._params import record_run_params
from loom.prefect.flow._signature import ENV_SOURCE, synthesise_flow_signature


def maintenance_flow(
    *,
    name: str,
    step: type[MaintenanceStep[Any]],
    params_type: type[msgspec.Struct],
    config_path: str,
    source_file: str,
    storage_config_path: str = "/app/config.yaml",
    deployment: str | None = None,
) -> Any:
    """Build a Prefect flow for a :class:`~loom.etl.maintenance.MaintenanceStep`.

    Mirrors :func:`~loom.prefect.etl_flow` so the deployment machinery
    (schedule, tags, notifications, work-pool config) works identically.

    Maintenance flows do not support retries at the Prefect level (vacuum and
    compaction are idempotent but long-running; retries should be triggered
    manually by the operator if needed).  They also do not use a
    ``RunProgressStore`` — each run starts fresh.

    Args:
        name: Logical flow name shown in the Prefect UI.
        step: :class:`~loom.etl.maintenance.MaintenanceStep` subclass to run.
        params_type: ``msgspec.Struct`` whose fields become typed flow kwargs.
        config_path: Path to the per-flow YAML (schedule, params, tags, …).
        source_file: ``__file__`` of the calling module (needed by Prefect
            ``from_source`` to locate the flow on disk).
        storage_config_path: Path to the loom storage YAML read at runtime
            inside the container. Defaults to ``/app/config.yaml``.
        deployment: Prefect deployment name, when several deployments group
            under the flow ``name``; ``None`` names it ``name``.

    Returns:
        A ``@prefect.flow``-decorated callable with ``__loom_etl_meta__``
        attached for the deployer.

    Raises:
        ConfigError: When the YAML sets ``retry`` or ``run_key_field``, which a
            maintenance flow does not take.
    """
    settings = FlowSettings.from_yaml(config_path, FlowKind.MAINTENANCE)

    def _flow_body(**kwargs: Any) -> None:
        environment = Environment.confirm(kwargs.pop("env", None), source=ENV_SOURCE)
        params = resolve_run_params(kwargs, params_type, anchor=prefect_run_anchor())
        decoded = msgspec.structs.asdict(params)
        record_run_params(decoded)
        actual_path = (
            process_variables.loom_variable(STORAGE_CONFIG_VARIABLE) or storage_config_path
        )
        config = ETLConfig.from_yaml(actual_path, environment=environment)
        storage_config, observability_config = config.parse_sections()
        observability = Observability.from_config(observability_config, environment=environment)
        installed = InstalledEntryPoints.read()
        CheckRun(config.context, installed, environment).enforce(CheckScope.without_rest())
        with observability.span(Scope.MAINTENANCE, step.__name__):
            report = MaintenanceRunner.from_config(storage_config).run(step, params=params)
            set_run_summary(_maintenance_summary(report, decoded))
            report.raise_if_errors()

    return settings.assemble(
        identity=FlowIdentity.named(name, deployment),
        body=_flow_body,
        signature=synthesise_flow_signature(params_type),
        params_type=params_type,
        config_path=config_path,
        source_file=source_file,
    )


def _maintenance_summary(report: Any, params: dict[str, Any]) -> str:
    """Format a one-line summary from a MaintenanceReport.

    Examples:
        ``5 tables — vacuum ✓  compact ✓  dry_run: false``
        ``3/5 tables failed: raw.events, staging.snapshots``
    """
    from loom.etl.maintenance._runner import MaintenanceReport  # noqa: PLC0415

    if not isinstance(report, MaintenanceReport):
        return ""

    total = len(report.results)
    failed = [r for r in report.results if not r.ok]

    dry_run = params.get("dry_run")
    dry_run_tag = f"  dry_run: {str(dry_run).lower()}" if dry_run is not None else ""

    if failed:
        refs = ", ".join(r.table_ref for r in failed)
        return f"{len(failed)}/{total} tables failed: {refs}{dry_run_tag}"

    op_names: list[str] = []
    seen: set[str] = set()
    for result in report.results:
        for op_name in result.op_results:
            if op_name not in seen:
                op_names.append(op_name)
                seen.add(op_name)
    ops_str = "  ".join(f"{n} ✓" for n in op_names) if op_names else "no ops"
    return f"{total} tables — {ops_str}{dry_run_tag}"


__all__ = ["maintenance_flow"]
