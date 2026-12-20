"""Runtime body of the per-ETL Prefect flow."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import msgspec

from loom.core.environment import Environment
from loom.etl.deployment import DeploymentRunCoordinator, DeploymentRunRequest
from loom.etl.deployment._params import resolve_run_params
from loom.etl.deployment._stages import validate_stage_names
from loom.prefect._summary import set_run_summary
from loom.prefect.flow._common import prefect_flow_run_id, prefect_run_anchor
from loom.prefect.flow._params import record_run_params
from loom.prefect.flow._runtime import build_observers
from loom.prefect.flow._signature import ENV_SOURCE


@dataclass(frozen=True, slots=True, kw_only=True)
class EtlFlowBody:
    """Turns one Prefect flow run into a run of its deployment."""

    coordinator: DeploymentRunCoordinator
    params_type: type[msgspec.Struct]

    def run(self, **kwargs: Any) -> None:
        """Run the deployment with the parameters of the flow run."""
        flow_run_id = prefect_flow_run_id()
        environment = Environment.confirm(kwargs.pop("env", None), source=ENV_SOURCE)
        run_key = kwargs.pop("correlation_id", None)
        processes = validate_stage_names(
            kwargs.pop("processes", None),
            frozenset(process.name for process in self.coordinator.plan.processes),
        )
        params = resolve_run_params(kwargs, self.params_type, anchor=prefect_run_anchor())
        record_run_params(msgspec.structs.asdict(params))
        result = self.coordinator.run(
            DeploymentRunRequest(
                run_key=run_key,
                launch=None if flow_run_id is None else str(flow_run_id),
                include=processes or None,
                environment=environment,
            ),
            params=params,
            observers=build_observers(flow_run_id),
        )
        set_run_summary(result.summary)


__all__ = ["EtlFlowBody"]
