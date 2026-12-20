"""Runs a deployment, the same way for every launcher."""

from __future__ import annotations

from collections.abc import Collection, Sequence
from typing import Any, Final
from uuid import uuid4

import msgspec

from loom.core.environment import Environment, process_variables
from loom.core.environment_variables import STORAGE_CONFIG_VARIABLE
from loom.core.errors import InvalidValue, UnknownKey
from loom.core.observability.protocol import LifecycleObserver
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.etl.compiler import ETLCompiler, PipelinePlan
from loom.etl.deployment._identity import DeploymentIdentity
from loom.etl.deployment._observer import RunProgressObserver
from loom.etl.deployment._params import resolve_run_params, unit_of_work
from loom.etl.deployment._progress import RunProgress
from loom.etl.deployment._request import DeploymentRunRequest, DeploymentRunResult
from loom.etl.deployment._stages import validate_stage_names
from loom.etl.deployment._store import RunProgressStore
from loom.etl.pipeline import ETLPipeline
from loom.etl.runner import ETLRunner

_ENVIRONMENT_SOURCE: Final = "the run request's environment"


class DeploymentRunCoordinator:
    """Runs one deployment, each launch as one attempt of its unit of work.

    With a progress store, a launch after a failed one continues the same run: it
    keeps the ``run_id``, takes the next attempt number and skips the steps that
    succeeded. A launch after a success opens a new run. Without a store every
    launch is the first attempt of a new run.

    Args:
        identity: The deployment's names, which its run keys start with.
        pipeline: Pipeline to run.
        params_type: Struct the parameters of a request decode into.
        run_key_field: Parameter that tells one unit of work from another, or
            ``None`` to tell them by the launch.
        storage_config_path: Storage YAML of the runner; ``LOOM_STORAGE_CONFIG_PATH``
            overrides it.
        progress_store: Where the progress of each run key is kept.
        resume: Whether a launch continues a failed one. ``False`` always opens a
            new run and only saves its progress.

    Raises:
        InvalidValue: When the deployment resumes and two processes or steps of
            *pipeline* have one name.
        UnknownKey: When *params_type* has no field *run_key_field*.

    Example::

        coordinator = DeploymentRunCoordinator(
            identity=DeploymentIdentity.named("orders-daily"),
            pipeline=DailyOrders,
            params_type=DailyOrdersParams,
            run_key_field="business_date",
            storage_config_path="config/storage.yaml",
            progress_store=S3RunProgressStore(bucket="acme-etl-state"),
        )
        coordinator.run(DeploymentRunRequest(params={"business_date": "${yesterday}"}))
    """

    def __init__(
        self,
        *,
        identity: DeploymentIdentity,
        pipeline: type[ETLPipeline[Any]],
        params_type: type[msgspec.Struct],
        run_key_field: str | None,
        storage_config_path: str,
        progress_store: RunProgressStore | None = None,
        resume: bool = True,
    ) -> None:
        declared = {field.name for field in msgspec.structs.fields(params_type)}
        if run_key_field is not None and run_key_field not in declared:
            raise UnknownKey(
                f"run_key_field {run_key_field!r} is not a field of {params_type.__name__}; "
                f"its fields are {sorted(declared)}"
            )
        self._plan = ETLCompiler().compile(pipeline)
        self._resumes = resume and progress_store is not None
        if self._resumes and self._plan.repeated_stage_names:
            raise InvalidValue(
                f"{pipeline.__name__} has more than one process or step named "
                f"{sorted(self._plan.repeated_stage_names)}. The run progress tells them apart "
                "only by name: give each its own name, or leave progress_store out."
            )
        self._identity = identity
        self._pipeline = pipeline
        self._params_type = params_type
        self._run_key_field = run_key_field
        self._storage_config_path = storage_config_path
        self._progress_store = progress_store

    @property
    def plan(self) -> PipelinePlan:
        """The compiled pipeline."""
        return self._plan

    def run(
        self,
        request: DeploymentRunRequest,
        *,
        params: msgspec.Struct | None = None,
        observers: Sequence[LifecycleObserver] = (),
        installed: InstalledEntryPoints | None = None,
    ) -> DeploymentRunResult:
        """Run the pending steps of the request's unit of work as one attempt.

        An error of the run is raised as it is, and the progress stays for the next
        launch. With no step pending, nothing runs.

        Args:
            request: What the launcher asks for.
            params: The parameters, when the launcher already decoded them. The
                pipeline gets them as they are, and the ``params`` and ``anchor`` of
                *request* are not read.
            observers: Observers of the launcher, added to those of the configuration.
            installed: The entry points plugins resolve from; read from the
                environment when omitted.

        Raises:
            ConfigError: When the request is for another environment.
            InvalidValue: When the request names a process or step the pipeline
                does not have, or a parameter is not a valid placeholder.
        """
        environment = Environment.confirm(request.environment, source=_ENVIRONMENT_SOURCE)
        include = validate_stage_names(request.include, self._plan.stage_names, field="include")
        if params is None:
            params = resolve_run_params(request.params, self._params_type, anchor=request.anchor)
        run_key = request.run_key or self._identity.run_key(self._unit_of_work(request, params))

        earlier = self._progress_to_resume(run_key)
        done = frozenset[str]() if earlier is None else earlier.completed_steps
        pending = self._plan.steps_left(done, include)
        progress = (
            RunProgress.not_started(run_key) if earlier is None else earlier.with_next_attempt()
        )
        summary = self._summary(done, include)
        if not pending:
            if earlier is not None and not self._plan.steps_left(done):
                self._forget_progress(run_key)
            last = progress if earlier is None else earlier
            return DeploymentRunResult(attempt=last.attempt, summary=summary)

        runner = ETLRunner.from_yaml(
            process_variables.loom_variable(STORAGE_CONFIG_VARIABLE) or self._storage_config_path,
            extra_observers=[*observers, *self._progress_observers(progress)],
            environment=environment,
            installed=installed,
        )
        runner.run(
            self._pipeline,
            params,
            include=pending if done else include,
            attempt=progress.attempt,
        )
        self._forget_progress(run_key)
        return DeploymentRunResult(attempt=progress.attempt, summary=summary)

    def _unit_of_work(self, request: DeploymentRunRequest, params: msgspec.Struct) -> str:
        if self._run_key_field is not None:
            return unit_of_work(getattr(params, self._run_key_field))
        return request.launch or uuid4().hex

    def _progress_to_resume(self, run_key: str) -> RunProgress | None:
        if self._progress_store is None or not self._resumes:
            return None
        return self._progress_store.load(run_key)

    def _progress_observers(self, progress: RunProgress) -> tuple[LifecycleObserver, ...]:
        if self._progress_store is None:
            return ()
        return (RunProgressObserver(self._progress_store, progress),)

    def _forget_progress(self, run_key: str) -> None:
        if self._progress_store is not None:
            self._progress_store.delete(run_key)

    def _summary(self, earlier: Collection[str], include: Collection[str] | None) -> str:
        """The steps done once this launch succeeds: the earlier ones and the selected ones."""
        parts = []
        for process in self._plan.processes:
            total = len(process.steps)
            whole = include is None or process.name in include
            ended = sum(
                whole or step.name in earlier or step.name in (include or ())
                for step in process.steps
            )
            mark = "✓" if ended == total else f"{ended}/{total}"
            parts.append(f"{process.name} → {total} steps {mark}")
        return "   ".join(parts)


__all__ = ["DeploymentRunCoordinator"]
