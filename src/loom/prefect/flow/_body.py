"""Runtime body of the per-ETL Prefect flow."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import msgspec

from loom.core.environment import Environment, process_variables
from loom.core.environment_variables import STORAGE_CONFIG_VARIABLE
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.etl.compiler import flatten_step_names
from loom.etl.compiler._plan import PipelinePlan, iter_processes, iter_steps_in_process
from loom.etl.pipeline import ETLPipeline
from loom.etl.runner import ETLRunner
from loom.prefect._ctx import FlowCtx
from loom.prefect._meta import FlowIdentity
from loom.prefect._summary import set_run_summary
from loom.prefect.flow._common import prefect_flow_run_id, prefect_run_anchor
from loom.prefect.flow._params import record_run_params, resolve_run_params
from loom.prefect.flow._run_name import compute_correlation_id
from loom.prefect.flow._runtime import (
    build_observers,
    load_or_init_manifest,
    maybe_delete_manifest,
)
from loom.prefect.flow._signature import ENV_SOURCE
from loom.prefect.flow._stages import known_process_names, validate_stage_names
from loom.prefect.manifest import ManifestStore, RunManifest, completed_steps


@dataclass(frozen=True, slots=True, kw_only=True)
class EtlFlowBody:
    """Runtime inputs and execution of one deployment's ETL flow."""

    identity: FlowIdentity
    pipeline: type[ETLPipeline[Any]]
    params_type: type[msgspec.Struct]
    plan: PipelinePlan
    correlation_field: str | None
    storage_config_path: str
    manifest_store: ManifestStore | None

    def run(self, **kwargs: Any) -> None:
        """Resume and execute the pending steps of one deployment run."""
        flow_run_id = prefect_flow_run_id()
        environment = Environment.confirm(kwargs.pop("env", None), source=ENV_SOURCE)
        explicit_correlation = kwargs.pop("correlation_id", None)
        processes = validate_stage_names(
            kwargs.pop("processes", None), known_process_names(self.plan)
        )
        params_obj = resolve_run_params(kwargs, self.params_type, anchor=prefect_run_anchor())
        decoded = msgspec.structs.asdict(params_obj)
        record_run_params(decoded)
        ctx = FlowCtx(
            correlation_id=(
                explicit_correlation
                or compute_correlation_id(self.identity.key, self.correlation_field, decoded)
            ),
            run_id=f"{self.identity.key}-{uuid4().hex[:8]}",
            processes=processes,
        )

        actual_config_path = (
            process_variables.loom_variable(STORAGE_CONFIG_VARIABLE) or self.storage_config_path
        )

        manifest = load_or_init_manifest(self.manifest_store, ctx.correlation_id)
        pending = self._resolve_pending(ctx.processes, manifest)

        if not pending:
            maybe_delete_manifest(self.manifest_store, ctx.correlation_id)
            return

        observers = build_observers(flow_run_id, self.manifest_store, manifest)
        self._invoke_runner(actual_config_path, params_obj, pending, ctx, observers, environment)
        set_run_summary(self._etl_summary(pending))
        maybe_delete_manifest(self.manifest_store, ctx.correlation_id)

    def _resolve_pending(
        self,
        processes: tuple[str, ...] | None,
        manifest: RunManifest,
    ) -> list[str]:
        done = completed_steps(manifest)
        all_step_names = flatten_step_names(self.plan, processes)
        return [s for s in all_step_names if s not in done]

    def _invoke_runner(
        self,
        config_path: str,
        params_obj: Any,
        pending: list[str],
        ctx: FlowCtx,
        observers: list[Any],
        environment: Environment,
    ) -> None:
        import prefect  # noqa: PLC0415

        runner = ETLRunner.from_yaml(
            config_path,
            extra_observers=observers,
            environment=environment,
            installed=InstalledEntryPoints.read(),
        )
        pending_set = set(pending)

        for proc in iter_processes(self.plan):
            proc_step_names = [s.step_type.__name__ for s in iter_steps_in_process(proc)]
            proc_pending = [s for s in proc_step_names if s in pending_set]
            if not proc_pending:
                continue

            @prefect.task(name=proc.process_type.__name__)
            def _run_proc(steps: list[str] = proc_pending) -> None:
                runner.run(
                    self.pipeline,
                    params_obj,
                    include=steps,
                    run_id=ctx.run_id,
                    correlation_id=ctx.correlation_id,
                )

            _run_proc()

    def _etl_summary(self, pending: list[str]) -> str:
        """Build a one-line completion summary from the pipeline plan.

        Example: ``StagingProcess → 3 steps ✓   PreparedProcess → 3 steps ✓``
        """
        pending_set = set(pending)
        parts = []
        for proc in iter_processes(self.plan):
            step_names = [s.step_type.__name__ for s in iter_steps_in_process(proc)]
            total = len(step_names)
            ran = sum(1 for s in step_names if s not in pending_set)
            mark = "✓" if ran == total else f"{ran}/{total}"
            parts.append(f"{proc.process_type.__name__} → {total} steps {mark}")
        return "   ".join(parts)


__all__ = ["EtlFlowBody"]
