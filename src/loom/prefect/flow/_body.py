"""Runtime body of the per-ETL Prefect flow."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import msgspec

from loom.core.environment import Environment, process_variables
from loom.core.environment_variables import STORAGE_CONFIG_VARIABLE
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.etl._run_attempt import RunAttempt
from loom.etl.compiler import PipelinePlan
from loom.etl.pipeline import ETLPipeline
from loom.etl.runner import ETLRunner
from loom.prefect._meta import FlowIdentity
from loom.prefect._summary import set_run_summary
from loom.prefect.flow._common import prefect_flow_run_id, prefect_run_anchor
from loom.prefect.flow._params import record_run_params, resolve_run_params
from loom.prefect.flow._run_name import correlation_value
from loom.prefect.flow._runtime import (
    build_observers,
    load_or_init_manifest,
    maybe_delete_manifest,
)
from loom.prefect.flow._signature import ENV_SOURCE
from loom.prefect.flow._stages import validate_stage_names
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
            kwargs.pop("processes", None),
            frozenset(process.name for process in self.plan.processes),
        )
        params_obj = resolve_run_params(kwargs, self.params_type, anchor=prefect_run_anchor())
        decoded = msgspec.structs.asdict(params_obj)
        record_run_params(decoded)
        run_key = explicit_correlation or self.identity.run_key(
            correlation_value(self.correlation_field, decoded)
        )

        actual_config_path = (
            process_variables.loom_variable(STORAGE_CONFIG_VARIABLE) or self.storage_config_path
        )

        manifest = load_or_init_manifest(self.manifest_store, run_key)
        pending = self._resolve_pending(processes, manifest)

        if not pending:
            if not self._resolve_pending(None, manifest):
                maybe_delete_manifest(self.manifest_store, run_key)
            return

        observers = build_observers(flow_run_id, self.manifest_store, manifest)
        self._invoke_runner(
            actual_config_path,
            params_obj,
            pending,
            self._open_attempt(run_key, manifest),
            observers,
            environment,
        )
        set_run_summary(self._etl_summary(pending))
        maybe_delete_manifest(self.manifest_store, run_key)

    @staticmethod
    def _open_attempt(run_key: str, manifest: RunManifest) -> RunAttempt:
        """Continue the run when some steps are done; otherwise start it from scratch."""
        first = RunAttempt.first(run_key=run_key)
        return first.next_attempt() if completed_steps(manifest) else first

    def _resolve_pending(
        self,
        processes: tuple[str, ...] | None,
        manifest: RunManifest,
    ) -> list[str]:
        """The selected steps to run, in order.

        A finished step runs again when a pending one reads its ``ATTEMPT``
        temporary, which was deleted with the attempt that wrote it.
        """
        done = completed_steps(manifest)
        pending: list[str] = []
        lost: set[str] = set()
        selected = [
            step
            for process in self.plan.processes
            if processes is None or process.name in processes
            for step in process.steps
        ]
        for step in reversed(selected):
            if step.name not in done or step.attempt_temp in lost:
                pending.append(step.name)
                lost |= step.temps_read
        return pending[::-1]

    def _invoke_runner(
        self,
        config_path: str,
        params_obj: Any,
        pending: list[str],
        attempt: RunAttempt,
        observers: list[Any],
        environment: Environment,
    ) -> None:
        runner = ETLRunner.from_yaml(
            config_path,
            extra_observers=observers,
            environment=environment,
            installed=InstalledEntryPoints.read(),
        )
        runner.run(
            self.pipeline,
            params_obj,
            include=pending,
            attempt=attempt,
        )

    def _etl_summary(self, pending: list[str]) -> str:
        """Build a one-line completion summary from the pipeline plan.

        Example: ``StagingProcess → 3 steps ✓   PreparedProcess → 3 steps ✓``
        """
        pending_set = set(pending)
        parts = []
        for process in self.plan.processes:
            step_names = [step.name for step in process.steps]
            total = len(step_names)
            ran = sum(1 for s in step_names if s not in pending_set)
            mark = "✓" if ran == total else f"{ran}/{total}"
            parts.append(f"{process.name} → {total} steps {mark}")
        return "   ".join(parts)


__all__ = ["EtlFlowBody"]
