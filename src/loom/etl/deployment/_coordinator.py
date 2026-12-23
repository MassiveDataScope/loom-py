"""Runs a deployment, the same way for every launcher."""

from __future__ import annotations

from collections.abc import Collection, Sequence
from datetime import timedelta
from typing import Any, Final
from uuid import uuid4

import msgspec

from loom.core.environment import Environment, process_variables
from loom.core.environment_variables import STORAGE_CONFIG_VARIABLE
from loom.core.errors import InvalidValue, UnknownKey
from loom.core.observability.protocol import LifecycleObserver
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.etl._run_attempt import RunAttempt
from loom.etl.compiler import ETLCompiler, PipelinePlan
from loom.etl.deployment._claim import RunClaim
from loom.etl.deployment._identity import DeploymentIdentity
from loom.etl.deployment._params import resolve_run_params, unit_of_work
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
    succeeded. A launch after a success opens a new run, unless the request has the
    ``launch`` of an attempt of that run: then nothing runs. Two launches never work on one run
    key at once: the second is refused. Without a store every launch is the first
    attempt of a new run, and nothing keeps two of them apart.

    Args:
        identity: The deployment's names, which its run keys start with.
        pipeline: Pipeline to run.
        params_type: Struct the parameters of a request decode into.
        run_key_field: Parameter that tells one unit of work from another, or
            ``None`` to tell them by the launch.
        storage_config_path: Storage YAML of the runner; ``LOOM_STORAGE_CONFIG_PATH``
            overrides it.
        progress_store: Where the progress of each run key is kept.
        resume: Whether a launch continues a run with steps left. ``False`` starts
            from the first step, and the run ends with the steps it selects.
        lease: How long a run key stays held after its attempt is killed. It is
            renewed while the attempt runs. The clocks of the hosts must differ by
            less than a third of it.

    Raises:
        InvalidValue: When the deployment resumes and two processes or steps of
            *pipeline* have one name, or *lease* is not positive.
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
        lease: timedelta = timedelta(seconds=60),
    ) -> None:
        declared = {field.name for field in msgspec.structs.fields(params_type)}
        if run_key_field is not None and run_key_field not in declared:
            raise UnknownKey(
                f"run_key_field {run_key_field!r} is not a field of {params_type.__name__}; "
                f"its fields are {sorted(declared)}"
            )
        if lease <= timedelta(0):
            raise InvalidValue(f"lease must be positive, got {lease}")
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
        self._lease = lease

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
        launch. A selection that leaves steps of the run undone keeps the progress and
        the ``RUN_KEY`` temporaries too. With no step pending, nothing runs.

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
            RunKeyBusy: When another attempt holds the run key. No step has run.
            RunKeyTakenOver: When a later attempt took the key while this one ran.
        """
        environment = Environment.confirm(request.environment, source=_ENVIRONMENT_SOURCE)
        include = validate_stage_names(request.include, self._plan.stage_names, field="include")
        if params is None:
            params = resolve_run_params(request.params, self._params_type, anchor=request.anchor)
        run_key = request.run_key or self._identity.run_key(self._unit_of_work(request, params))

        selected = self._plan.steps_left((), include)
        if self._progress_store is None or not selected:
            attempt = RunAttempt.first(run_key=run_key)
            if selected:
                self._runner(observers, environment, installed).run(
                    self._pipeline, params, include=include, attempt=attempt
                )
            return DeploymentRunResult(attempt=attempt, summary=self._summary((), include))

        stored = self._progress_store.load(run_key)
        if stored is not None and stored.is_completed_for(request.launch):
            done = stored.completed_steps if self._resumes else frozenset[str]()
            return DeploymentRunResult(attempt=stored.attempt, summary=self._summary(done, include))
        claim = RunClaim.take(
            self._progress_store,
            run_key,
            stored,
            lease=self._lease,
            launch=request.launch,
            resume=self._resumes,
        )
        with claim:
            done = claim.completed_steps
            runner = self._runner([*observers, claim], environment, installed)
            self._run_steps_left(runner, claim, run_key, params, include)
        return DeploymentRunResult(attempt=claim.attempt, summary=self._summary(done, include))

    def _run_steps_left(
        self,
        runner: ETLRunner,
        claim: RunClaim,
        run_key: str,
        params: msgspec.Struct,
        include: Sequence[str] | None,
    ) -> None:
        """Run the selected steps that are pending, and end the run when none is left."""
        done = claim.completed_steps
        pending = self._plan.steps_left(done, include)
        if pending:
            runner.run(
                self._pipeline,
                params,
                include=pending if done else include,
                attempt=claim.attempt,
                finishes_run=False,
            )
        if self._resumes and self._plan.steps_left(done.union(pending)):
            return
        claim.complete()
        if self._plan.run_key_temp_names:
            runner.cleanup_run_key(run_key)

    def _runner(
        self,
        observers: Sequence[LifecycleObserver],
        environment: Environment,
        installed: InstalledEntryPoints | None,
    ) -> ETLRunner:
        return ETLRunner.from_yaml(
            process_variables.loom_variable(STORAGE_CONFIG_VARIABLE) or self._storage_config_path,
            extra_observers=observers,
            environment=environment,
            installed=installed,
        )

    def _unit_of_work(self, request: DeploymentRunRequest, params: msgspec.Struct) -> str:
        if self._run_key_field is not None:
            return unit_of_work(getattr(params, self._run_key_field))
        return request.launch or uuid4().hex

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
