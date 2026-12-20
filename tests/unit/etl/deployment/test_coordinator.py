"""A deployment runs the same way whoever launches it."""

from __future__ import annotations

from datetime import date

import msgspec
import pytest

from loom.core.config import ConfigError
from loom.core.errors import InvalidValue, UnknownKey
from loom.core.observability.event import EventKind, Scope
from loom.etl.deployment import (
    DeploymentRunCoordinator,
    DeploymentRunRequest,
    S3RunProgressStore,
)
from tests.helpers.lifecycle import EventCollector
from tests.unit.etl.deployment.conftest import CoordinatorFactory
from tests.unit.etl.deployment.doubles import AcmeOrdersParams, AcmeTwinStepPipeline

_DAY = DeploymentRunRequest(params={"day": date(2024, 1, 1)})
_FAILING_DAY = DeploymentRunRequest(params={"day": date(2024, 1, 1), "fails": True})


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
        self, coordinator: CoordinatorFactory, progress_store: S3RunProgressStore
    ) -> None:
        orders = coordinator(progress_store=progress_store)

        first, second = orders.run(_DAY).attempt, orders.run(_DAY).attempt

        assert second.number == 1
        assert second.run_id != first.run_id

    @pytest.mark.parametrize("stored", [False, True], ids=["no-store", "does-not-resume"])
    def test_a_deployment_that_does_not_resume_starts_from_its_first_step(
        self,
        coordinator: CoordinatorFactory,
        progress_store: S3RunProgressStore,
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

    @pytest.mark.parametrize("name", ["AcmeExtractProcess", "AcmeExtract"])
    def test_only_the_included_stages_run(self, coordinator: CoordinatorFactory, name: str) -> None:
        result = coordinator().run(msgspec.structs.replace(_FAILING_DAY, include=(name,)))

        assert result.summary == (
            "AcmeExtractProcess → 1 steps ✓   AcmePublishProcess → 1 steps 0/1"
        )

    def test_a_resumed_run_takes_the_name_of_a_step(
        self,
        coordinator: CoordinatorFactory,
        progress_store: S3RunProgressStore,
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
        self, coordinator: CoordinatorFactory, spans: EventCollector
    ) -> None:
        coordinator().run(msgspec.structs.replace(_DAY, include=()), observers=[spans])

        assert spans.of(Scope.PIPELINE, EventKind.START) == []

    @pytest.mark.parametrize("name", ["__class__", "business_date"])
    def test_a_run_key_field_the_params_do_not_declare_is_refused(
        self, coordinator: CoordinatorFactory, name: str
    ) -> None:
        with pytest.raises(UnknownKey, match="run_key_field"):
            coordinator(run_key_field=name)

    def test_a_selection_already_done_runs_nothing_and_keeps_the_run(
        self,
        coordinator: CoordinatorFactory,
        progress_store: S3RunProgressStore,
        spans: EventCollector,
    ) -> None:
        orders = coordinator(progress_store=progress_store)
        with pytest.raises(ConnectionError):
            orders.run(_FAILING_DAY)

        orders.run(msgspec.structs.replace(_DAY, include=("AcmeExtract",)), observers=[spans])

        assert spans.of(Scope.PIPELINE, EventKind.START) == []
        assert orders.run(_DAY).attempt.number == 2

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
        with pytest.raises(error, match=message):
            coordinator().run(msgspec.structs.replace(_DAY, **changes))
