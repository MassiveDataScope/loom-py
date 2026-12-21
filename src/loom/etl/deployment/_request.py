"""What a launcher asks of a deployment, and what it gets back."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

from loom.core.model import LoomFrozenStruct
from loom.etl._run_attempt import RunAttempt, _RunKey


class DeploymentRunRequest(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """One launch of a deployment, as any launcher states it.

    Args:
        params: Parameters of the run; a value may be a placeholder such as
            ``${yesterday}``. Leave it out when the launcher passes decoded ones.
        run_key: The unit of work, used as given: 1 to 255 lower-case ASCII
            letters, digits, ``-`` and ``_``. ``None`` takes it from the run key
            field of the deployment.
        launch: Name the launcher gives this execution, such as a Prefect flow
            run id, the same when it tries or delivers the execution again: one that
            worked on a run that is completed then runs nothing. It is the unit of work of a
            deployment without a run key field.
        include: Names of the processes and steps to run; ``None`` for all, and
            an empty tuple for none.
        anchor: Instant the placeholders count from; ``None`` for now.
        environment: Environment the launch is meant for. The run fails when the
            process is in another one.

    Raises:
        InvalidValue: When *run_key* breaks the rule of a run key. Decoding a request
            from JSON reports the same refusal as ``msgspec.ValidationError``.
    """

    params: dict[str, Any] = {}
    run_key: str | None = None
    launch: str | None = None
    include: tuple[str, ...] | None = None
    anchor: datetime | None = None
    environment: str | None = None

    def __post_init__(self) -> None:
        if self.run_key is not None:
            _RunKey(self.run_key)


@dataclass(frozen=True, slots=True, kw_only=True)
class DeploymentRunResult:
    """How a launch ended.

    Attributes:
        attempt: The attempt of this launch, which ran nothing when no step was
            pending. For a launch of a completed run, the last attempt of that run.
        summary: One line that says which steps of each process are done.
    """

    attempt: RunAttempt
    summary: str


__all__ = ["DeploymentRunRequest", "DeploymentRunResult"]
