"""A deployment runs the same way whoever launches it."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import msgspec
import pytest

from loom.core.config import ConfigError
from loom.core.errors import InvalidValue, UnknownKey
from loom.core.observability.event import EventKind, LifecycleEvent, Scope
from loom.etl.deployment import (
    DeploymentIdentity,
    DeploymentRunCoordinator,
    DeploymentRunRequest,
    RunKeyBusy,
    RunKeyTakenOver,
    RunProgress,
    StepProgress,
)
from loom.etl.deployment._claim import RunClaim
from loom.etl.lineage._records import RunStatus
from loom.etl.pipeline import ETLPipeline
from loom.testing import make
from tests.helpers.lifecycle import EventCollector
from tests.helpers.run_progress import InMemoryProgressStore
from tests.unit.etl.deployment.conftest import CoordinatorFactory
from tests.unit.etl.deployment.doubles import (
    AcmeOrdersParams,
    AcmeOrdersPipeline,
    AcmeTwinStepPipeline,
)

_DAY = DeploymentRunRequest(params={"day": date(2024, 1, 1)})
_FAILING_DAY = DeploymentRunRequest(params={"day": date(2024, 1, 1), "fails": True})
_ONLY_EXTRACT = msgspec.structs.replace(_DAY, include=("AcmeExtract",))
_RUN_KEY = "orders-20240101t000000"


class TestRetries:
    def test_the_attempts_of_a_run_share_its_id_and_are_counted(
        self, failed_twice: DeploymentRunCoordinator, spans: EventCollector
    ) -> None:
        run_id = failed_twice.run(_DAY, observers=[spans]).attempt.run_id

        started = [event.meta for event in spans.of(Scope.PIPELINE, EventKind.START)]
        assert [(meta["run_id"], meta["attempt"]) for meta in started] == [
            (run_id, 1),
            (run_id, 2),
            (run_id, 3),
        ]

    def test_a_retry_skips_the_steps_that_succeeded(
        self, failed_twice: DeploymentRunCoordinator, spans: EventCollector
    ) -> None:
        failed_twice.run(_DAY, observers=[spans])

        assert [event.name for event in spans.of(Scope.STEP, EventKind.START)] == [
            "AcmeExtract",
            "AcmePublish",
            "AcmePublish",
            "AcmePublish",
        ]

    def test_the_summary_of_a_retry_counts_the_steps_of_earlier_attempts(
        self, failed_twice: DeploymentRunCoordinator
    ) -> None:
        assert failed_twice.run(_DAY).summary == (
            "AcmeExtractProcess → 1 steps ✓   AcmePublishProcess → 1 steps ✓"
        )

    def test_a_launch_after_a_success_is_a_new_run(
        self, coordinator: CoordinatorFactory, progress_store: InMemoryProgressStore
    ) -> None:
        orders = coordinator(progress_store=progress_store)

        first, second = orders.run(_DAY).attempt, orders.run(_DAY).attempt

        assert second.number == 1
        assert second.run_id != first.run_id

    @pytest.mark.parametrize("again", ["failed", "finished"])
    def test_a_launch_of_a_completed_run_delivered_again_runs_nothing(
        self,
        coordinator: CoordinatorFactory,
        progress_store: InMemoryProgressStore,
        spans: EventCollector,
        again: str,
    ) -> None:
        orders = coordinator(progress_store=progress_store)
        with pytest.raises(ConnectionError):
            orders.run(msgspec.structs.replace(_FAILING_DAY, launch="failed"))
        finished = orders.run(msgspec.structs.replace(_DAY, launch="finished"))
        stored = progress_store.stored[_RUN_KEY]

        result = orders.run(msgspec.structs.replace(_DAY, launch=again), observers=[spans])

        assert result == finished
        assert progress_store.stored[_RUN_KEY] == stored
        assert spans.of(Scope.PIPELINE, EventKind.START) == []

    def test_a_launch_delivered_again_while_its_completed_run_is_closing_runs_nothing(
        self, coordinator: CoordinatorFactory, progress_store: InMemoryProgressStore
    ) -> None:
        orders = coordinator(progress_store=progress_store)
        request = msgspec.structs.replace(_DAY, launch="a1b2")
        finished = orders.run(request)
        progress_store.stored[_RUN_KEY] = progress_store.stored[_RUN_KEY].with_deadline(
            datetime.now(UTC), timedelta(seconds=60)
        )

        assert orders.run(request) == finished

    @pytest.mark.parametrize("pipeline", [AcmeOrdersPipeline, AcmeTwinStepPipeline])
    def test_a_selection_delivered_again_says_which_steps_ran(
        self,
        coordinator: CoordinatorFactory,
        progress_store: InMemoryProgressStore,
        pipeline: type[ETLPipeline[Any]],
    ) -> None:
        orders = coordinator(pipeline=pipeline, progress_store=progress_store, resume=False)
        request = msgspec.structs.replace(_DAY, include=("AcmeExtractProcess",), launch="a1b2")
        finished = orders.run(request)

        assert orders.run(request) == finished

    def test_the_last_selection_of_a_run_delivered_again_counts_the_earlier_ones(
        self, coordinator: CoordinatorFactory, progress_store: InMemoryProgressStore
    ) -> None:
        orders = coordinator(progress_store=progress_store)
        orders.run(_ONLY_EXTRACT)
        request = msgspec.structs.replace(_DAY, include=("AcmePublish",), launch="a1b2")
        finished = orders.run(request)

        assert orders.run(request) == finished

    def test_a_run_killed_after_its_last_step_is_completed_by_the_next_launch(
        self,
        coordinator: CoordinatorFactory,
        progress_store: InMemoryProgressStore,
        spans: EventCollector,
    ) -> None:
        progress_store.stored[_RUN_KEY] = make(
            RunProgress,
            run_key=_RUN_KEY,
            deadline=datetime(2024, 1, 1, tzinfo=UTC),
            completed_at=None,
            steps=tuple(
                make(StepProgress, step=name, status=RunStatus.SUCCESS)
                for name in ("AcmeExtract", "AcmePublish")
            ),
        )

        coordinator(progress_store=progress_store).run(_DAY, observers=[spans])

        assert progress_store.stored[_RUN_KEY].completed_at is not None
        assert spans.of(Scope.PIPELINE, EventKind.START) == []

    @pytest.mark.parametrize("stored", [False, True], ids=["no-store", "does-not-resume"])
    def test_a_deployment_that_does_not_resume_starts_from_its_first_step(
        self,
        coordinator: CoordinatorFactory,
        progress_store: InMemoryProgressStore,
        spans: EventCollector,
        stored: bool,
    ) -> None:
        orders = coordinator(progress_store=progress_store if stored else None, resume=not stored)
        with pytest.raises(ConnectionError):
            orders.run(_FAILING_DAY)

        result = orders.run(_DAY, observers=[spans])

        assert result.attempt.number == 1
        assert [event.name for event in spans.of(Scope.STEP, EventKind.START)] == [
            "AcmeExtract",
            "AcmePublish",
        ]


class TestOneAttemptAtATime:
    def test_a_launch_is_refused_while_another_has_the_run_key(
        self,
        coordinator: CoordinatorFactory,
        progress_store: InMemoryProgressStore,
        spans: EventCollector,
    ) -> None:
        RunClaim.take(progress_store, _RUN_KEY, None, lease=timedelta(seconds=60))
        orders = coordinator(progress_store=progress_store)

        with pytest.raises(RunKeyBusy):
            orders.run(_DAY, observers=[spans])

        assert spans.of(Scope.PIPELINE, EventKind.START) == []

    @pytest.mark.parametrize(
        ("step", "moment", "started", "written"),
        [
            ("AcmeExtract", EventKind.START, ["AcmeExtract"], []),
            ("AcmeExtract", EventKind.END, ["AcmeExtract"], ["staging"]),
            ("AcmePublish", EventKind.START, ["AcmeExtract", "AcmePublish"], ["staging"]),
        ],
        ids=["before-the-first-write", "between-steps", "before-the-last-write"],
    )
    def test_an_attempt_that_loses_its_key_writes_nothing_more(
        self,
        coordinator: CoordinatorFactory,
        progress_store: InMemoryProgressStore,
        spans: EventCollector,
        tmp_path: Path,
        step: str,
        moment: EventKind,
        started: list[str],
        written: list[str],
    ) -> None:
        class AnotherAttempt:
            def on_event(self, event: LifecycleEvent) -> None:
                if (event.scope, event.name, event.kind) == (Scope.STEP, step, moment):
                    progress_store.stored[_RUN_KEY] = make(
                        RunProgress, run_key=_RUN_KEY, revision="other"
                    )

        with pytest.raises(RunKeyTakenOver):
            coordinator(progress_store=progress_store).run(
                _DAY, observers=[AnotherAttempt(), spans]
            )

        assert [event.name for event in spans.of(Scope.STEP, EventKind.START)] == started
        assert [name for name in ("staging", "model") if (tmp_path / name).exists()] == written

    def test_a_store_that_fails_once_does_not_stop_the_attempt(
        self, coordinator: CoordinatorFactory, progress_store: InMemoryProgressStore
    ) -> None:
        class Outage:
            def on_event(self, event: LifecycleEvent) -> None:
                if (event.scope, event.kind) == (Scope.STEP, EventKind.START):
                    progress_store.fail_next_save(OSError("bucket unavailable"))

        coordinator(progress_store=progress_store).run(_DAY, observers=[Outage()])

        assert progress_store.stored[_RUN_KEY].completed_at is not None

    def test_progress_that_cannot_be_read_stops_the_launch(
        self,
        coordinator: CoordinatorFactory,
        progress_store: InMemoryProgressStore,
        spans: EventCollector,
    ) -> None:
        def fail() -> None:
            raise OSError("bucket unavailable")

        progress_store.before_load = fail
        orders = coordinator(progress_store=progress_store)

        with pytest.raises(OSError, match="bucket unavailable"):
            orders.run(_DAY, observers=[spans])

        assert spans.of(Scope.PIPELINE, EventKind.START) == []

    def test_a_lease_that_never_holds_is_refused(self, storage_config: Path) -> None:
        identity = DeploymentIdentity.named("orders")

        with pytest.raises(InvalidValue, match="lease must be positive"):
            DeploymentRunCoordinator(
                identity=identity,
                pipeline=AcmeOrdersPipeline,
                params_type=AcmeOrdersParams,
                run_key_field="day",
                storage_config_path=str(storage_config),
                lease=timedelta(0),
            )


class TestSelections:
    def test_a_selection_that_leaves_steps_is_continued_by_the_next_launch(
        self,
        coordinator: CoordinatorFactory,
        progress_store: InMemoryProgressStore,
        spans: EventCollector,
    ) -> None:
        orders = coordinator(progress_store=progress_store)

        first, second = (orders.run(each, observers=[spans]) for each in (_ONLY_EXTRACT, _DAY))

        assert (second.attempt.run_id, second.attempt.number) == (first.attempt.run_id, 2)
        assert [event.name for event in spans.of(Scope.STEP, EventKind.START)] == [
            "AcmeExtract",
            "AcmePublish",
        ]

    @pytest.mark.parametrize(
        ("includes", "resume", "completed"),
        [
            pytest.param([("AcmeExtract",)], True, False, id="steps-left"),
            pytest.param([("AcmeExtract",), ("AcmePublish",)], True, True, id="none-left"),
            pytest.param([("AcmeExtract",)], False, True, id="does-not-resume"),
        ],
    )
    def test_a_run_is_complete_when_no_launch_will_continue_it(
        self,
        coordinator: CoordinatorFactory,
        progress_store: InMemoryProgressStore,
        includes: list[tuple[str, ...]],
        resume: bool,
        completed: bool,
    ) -> None:
        orders = coordinator(progress_store=progress_store, resume=resume)

        results = [orders.run(msgspec.structs.replace(_DAY, include=each)) for each in includes]

        stored = progress_store.stored[_RUN_KEY]
        assert (stored.completed_at is not None) is completed
        assert (stored.deadline, stored.attempt) == (None, results[-1].attempt)


class TestRequest:
    @pytest.mark.parametrize(
        ("run_key_field", "request_json", "expected"),
        [
            pytest.param(
                "day",
                {"params": {"day": "${yesterday}"}, "anchor": "2024-01-02T06:00:00Z"},
                "orders-20240101t000000",
                id="run-key-field",
            ),
            pytest.param(
                None,
                {"params": {"day": "2024-01-01"}, "launch": "a1b2"},
                "orders-a1b2",
                id="launch",
            ),
            pytest.param(
                "day",
                {"params": {"day": "2024-01-01"}, "run_key": "orders-fix", "launch": "a1b2"},
                "orders-fix",
                id="explicit",
            ),
        ],
    )
    def test_a_request_in_json_names_its_unit_of_work(
        self,
        coordinator: CoordinatorFactory,
        run_key_field: str | None,
        request_json: dict[str, object],
        expected: str,
    ) -> None:
        request = msgspec.json.decode(msgspec.json.encode(request_json), type=DeploymentRunRequest)

        assert coordinator(run_key_field=run_key_field).run(request).attempt.run_key == expected

    def test_a_run_key_that_breaks_the_rule_is_refused(self) -> None:
        with pytest.raises(InvalidValue, match="run_key is refused"):
            DeploymentRunRequest(run_key="Sales")

    def test_a_decoded_run_key_that_breaks_the_rule_is_refused(self) -> None:
        with pytest.raises(msgspec.ValidationError, match="run_key is refused"):
            msgspec.json.decode(b'{"run_key": "Sales"}', type=DeploymentRunRequest)

    @pytest.mark.parametrize("name", ["AcmeExtractProcess", "AcmeExtract"])
    def test_only_the_included_stages_run(self, coordinator: CoordinatorFactory, name: str) -> None:
        result = coordinator().run(msgspec.structs.replace(_FAILING_DAY, include=(name,)))

        assert result.summary == (
            "AcmeExtractProcess → 1 steps ✓   AcmePublishProcess → 1 steps 0/1"
        )

    def test_a_resumed_run_takes_the_name_of_a_step(
        self,
        coordinator: CoordinatorFactory,
        progress_store: InMemoryProgressStore,
        spans: EventCollector,
    ) -> None:
        orders = coordinator(progress_store=progress_store)
        with pytest.raises(ConnectionError):
            orders.run(_FAILING_DAY)

        orders.run(msgspec.structs.replace(_DAY, include=("AcmePublish",)), observers=[spans])

        assert [event.name for event in spans.of(Scope.STEP, EventKind.START)] == ["AcmePublish"]

    def test_a_process_runs_alone_when_another_has_a_step_of_the_same_name(
        self, coordinator: CoordinatorFactory, spans: EventCollector
    ) -> None:
        coordinator(pipeline=AcmeTwinStepPipeline).run(
            msgspec.structs.replace(_DAY, include=("AcmeExtractProcess",)), observers=[spans]
        )

        assert [event.name for event in spans.of(Scope.PROCESS, EventKind.START)] == [
            "AcmeExtractProcess"
        ]

    def test_the_summary_tells_apart_two_processes_with_a_step_of_the_same_name(
        self, coordinator: CoordinatorFactory
    ) -> None:
        result = coordinator(pipeline=AcmeTwinStepPipeline).run(
            msgspec.structs.replace(_DAY, include=("AcmeExtractProcess",))
        )

        assert result.summary == (
            "AcmeExtractProcess → 1 steps ✓   AcmeExtractAgainProcess → 1 steps 0/1"
        )

    def test_an_empty_selection_starts_no_run(
        self,
        coordinator: CoordinatorFactory,
        progress_store: InMemoryProgressStore,
        spans: EventCollector,
    ) -> None:
        orders = coordinator(progress_store=progress_store)

        orders.run(msgspec.structs.replace(_DAY, include=()), observers=[spans])

        assert spans.of(Scope.PIPELINE, EventKind.START) == []
        assert progress_store.stored == {}

    @pytest.mark.parametrize("name", ["__class__", "business_date"])
    def test_a_run_key_field_the_params_do_not_declare_is_refused(
        self, coordinator: CoordinatorFactory, name: str
    ) -> None:
        with pytest.raises(UnknownKey, match="run_key_field"):
            coordinator(run_key_field=name)

    def test_a_selection_already_done_runs_nothing_and_keeps_the_run(
        self,
        coordinator: CoordinatorFactory,
        progress_store: InMemoryProgressStore,
        spans: EventCollector,
    ) -> None:
        orders = coordinator(progress_store=progress_store)
        with pytest.raises(ConnectionError):
            orders.run(_FAILING_DAY)

        orders.run(_ONLY_EXTRACT, observers=[spans])

        assert spans.of(Scope.PIPELINE, EventKind.START) == []
        assert orders.run(_DAY).attempt.number == 3

    def test_parameters_the_launcher_decoded_are_used_instead_of_the_request(
        self, coordinator: CoordinatorFactory
    ) -> None:
        result = coordinator().run(_FAILING_DAY, params=AcmeOrdersParams(day=date(2024, 1, 2)))

        assert result.attempt.run_key == "orders-20240102t000000"

    @pytest.mark.parametrize(
        ("changes", "error", "message"),
        [
            pytest.param(
                {"include": ("AcmeLoad",)},
                InvalidValue,
                "include: unknown names",
                id="unknown-stage",
            ),
            pytest.param(
                {"environment": "staging"},
                ConfigError,
                "the run request's environment",
                id="other-environment",
            ),
        ],
    )
    def test_a_request_the_deployment_cannot_serve_is_refused(
        self,
        coordinator: CoordinatorFactory,
        changes: dict[str, object],
        error: type[Exception],
        message: str,
    ) -> None:
        orders = coordinator()
        request = msgspec.structs.replace(_DAY, **changes)

        with pytest.raises(error, match=message):
            orders.run(request)
