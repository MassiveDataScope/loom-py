"""Placeholders resolve against the run's scheduled start and are written back to the run."""

from __future__ import annotations

import logging
import textwrap
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import msgspec
import pytest
from prefect.runtime import flow_run as prefect_flow_run

from loom.etl.declarative.source import FromTable
from loom.etl.declarative.target import IntoTable
from loom.etl.maintenance._runner import MaintenanceReport
from loom.etl.maintenance._step import MaintenanceStep
from loom.etl.pipeline import ETLParams, ETLPipeline, ETLProcess, ETLStep
from loom.etl.runner import ETLRunner
from loom.prefect import backfill_flow, etl_flow
from loom.prefect.event import PrefectEvent, PrefectKey
from loom.prefect.flow import _backfill_body, _maintenance, _params
from loom.prefect.flow._common import prefect_run_anchor
from loom.prefect.flow._kind import FlowKind
from loom.prefect.flow._run_name import RunNamePolicy
from tests.helpers.loggers import logged_fields
from tests.unit.prefect.doubles import (
    PREFECT_SLOT,
    RUN_ID,
    SLOT,
    AcmePrefectClient,
    AcmeSampleParams,
    AcmeWindowPipeline,
)


class AcmeRunDateParams(ETLParams, frozen=True):  # type: ignore[misc]
    run_date: date
    updated_at_to: datetime


class AcmeRunDateStep(ETLStep[AcmeRunDateParams]):
    src = FromTable("raw.events")
    target = IntoTable("staging.events").replace()

    def execute(self, params: AcmeRunDateParams, *, src: Any = None, **frames: Any) -> Any:
        return src


class AcmeRunDateProcess(ETLProcess[AcmeRunDateParams]):
    steps = [AcmeRunDateStep]


class AcmeRunDatePipeline(ETLPipeline[AcmeRunDateParams]):
    processes = [AcmeRunDateProcess]


def _run(flow: Any, stored: dict[str, Any], **parameters: Any) -> None:
    """Run *flow* as Prefect does: with the parameters the API stored for it."""
    stored.clear()
    stored.update(parameters)
    flow.fn(**parameters)


def _etl(tmp_path: Path) -> Any:
    cfg = tmp_path / "etl.yaml"
    cfg.write_text(
        textwrap.dedent(
            """\
            run_key_field: run_date
            params:
              run_date: ${yesterday}
              updated_at_to: ${now}
            """
        ),
        encoding="utf-8",
    )
    return etl_flow(
        name="sample",
        pipeline=AcmeRunDatePipeline,
        params_type=AcmeRunDateParams,
        config_path=str(cfg),
        source_file=__file__,
    )


# --- maintenance_flow -----------------------------------------------------------


class AcmeOlderThanParams(msgspec.Struct, frozen=True):
    older_than: date


class AcmeOlderThanMaintenance(MaintenanceStep[AcmeOlderThanParams]):
    operations = []


# --- backfill_flow --------------------------------------------------------------


class TestPrefectRunAnchor:
    # --- the anchor -----------------------------------------------------------------

    def test_no_anchor_outside_a_flow_run(self) -> None:
        assert prefect_run_anchor() is None

    def test_anchor_is_the_scheduled_start_in_utc(self, monkeypatch: pytest.MonkeyPatch) -> None:
        madrid = timezone(timedelta(hours=2))
        monkeypatch.setitem(prefect_flow_run.FIELDS, "id", lambda: str(RUN_ID))
        monkeypatch.setitem(
            prefect_flow_run.FIELDS,
            "scheduled_start_time",
            lambda: PREFECT_SLOT.astimezone(madrid),
        )
        anchor = prefect_run_anchor()
        assert anchor == SLOT
        assert type(anchor) is datetime
        assert anchor.tzinfo is UTC


@pytest.mark.usefixtures("client", "invoked")
class TestETLRunParams:
    @pytest.mark.usefixtures("in_run")
    def test_resolves_against_its_slot(
        self, run_etl: Callable[..., None], invoked: list[tuple[Any, Any]]
    ) -> None:
        run_etl(updated_at_to="${now-1h}")
        params, _ctx = invoked[0]
        assert params.run_date == date(2026, 9, 21)
        assert params.updated_at_to == SLOT - timedelta(hours=1)

    def test_outside_a_flow_run_placeholders_use_the_clock(
        self, tmp_path: Path, invoked: list[tuple[Any, Any]]
    ) -> None:
        _etl(tmp_path).fn(run_date="${today}", updated_at_to="${now}")
        params, _ctx = invoked[0]
        assert params.run_date == datetime.now(UTC).date()
        assert abs((datetime.now(UTC) - params.updated_at_to).total_seconds()) < 5

    @pytest.mark.usefixtures("in_run")
    def test_records_its_stored_parameters_with_the_values(
        self,
        run_etl: Callable[..., None],
        client: AcmePrefectClient,
    ) -> None:
        run_etl()
        client.update_flow_run.assert_called_once_with(
            RUN_ID,
            parameters={"run_date": "2026-09-21", "updated_at_to": "2026-09-22T23:30:00Z"},
        )

    @pytest.mark.usefixtures("in_run")
    def test_stored_control_keys_are_recorded_unchanged(
        self,
        run_etl: Callable[..., None],
        client: AcmePrefectClient,
    ) -> None:
        run_etl(
            updated_at_to="2026-09-22T00:00:00Z",
            env="test",
            processes=["AcmeRunDateProcess"],
        )
        client.update_flow_run.assert_called_once_with(
            RUN_ID,
            parameters={
                "run_date": "2026-09-21",
                "updated_at_to": "2026-09-22T00:00:00Z",
                "env": "test",
                "processes": ["AcmeRunDateProcess"],
            },
        )

    @pytest.mark.usefixtures("in_run")
    def test_the_record_is_one_short_attempt(
        self,
        run_etl: Callable[..., None],
        client: AcmePrefectClient,
        events: list[str],
    ) -> None:
        run_etl()
        assert events == ["record"]
        assert client.max_retries == 0
        assert client.httpx_settings == {"timeout": _params._RECORD_TIMEOUT_SECONDS}
        assert _params._RECORD_TIMEOUT_SECONDS <= 10

    @pytest.mark.usefixtures("in_run")
    def test_a_resubmitted_run_keeps_its_run_key_and_makes_no_call(
        self,
        run_etl: Callable[..., None],
        client: AcmePrefectClient,
        invoked: list[tuple[Any, Any]],
    ) -> None:
        run_etl()
        recorded = client.update_flow_run.call_args.kwargs["parameters"]
        client.update_flow_run.reset_mock()

        run_etl(**recorded)

        first, retry = invoked
        assert retry[1] == first[1]
        assert retry[0] == first[0]
        client.update_flow_run.assert_not_called()

    @pytest.mark.usefixtures("in_run")
    def test_concrete_parameters_are_not_recorded(
        self,
        run_etl: Callable[..., None],
        client: AcmePrefectClient,
        invoked: list[tuple[Any, Any]],
    ) -> None:
        run_etl(run_date="2026-09-21", updated_at_to="2026-09-22T00:00:00Z")
        client.update_flow_run.assert_not_called()
        assert len(invoked) == 1

    @pytest.mark.usefixtures("in_run")
    def test_a_failed_record_is_logged_and_the_run_goes_on(
        self,
        run_etl: Callable[..., None],
        client: AcmePrefectClient,
        invoked: list[tuple[Any, Any]],
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        client.update_flow_run.side_effect = RuntimeError("api down")
        with caplog.at_level(logging.ERROR, logger=_params.__name__):
            run_etl()

        assert len(invoked) == 1
        [record] = [r for r in caplog.records if r.name == _params.__name__]
        assert record.levelno == logging.ERROR
        assert record.getMessage() == PrefectEvent.PARAMETERS_RECORD_FAILED
        assert logged_fields(record) == {PrefectKey.RUN: str(RUN_ID)}
        assert record.exc_info is not None
        assert "api down" in str(record.exc_info[1])

    @pytest.mark.usefixtures("in_run")
    def test_a_payload_that_cannot_be_built_is_logged_and_the_run_goes_on(
        self,
        run_etl: Callable[..., None],
        client: AcmePrefectClient,
        invoked: list[tuple[Any, Any]],
        caplog: pytest.LogCaptureFixture,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def _unserialisable(_values: Any) -> Any:
            raise TypeError("cannot serialise")

        monkeypatch.setattr(_params.msgspec, "to_builtins", _unserialisable)
        with caplog.at_level(logging.ERROR, logger=_params.__name__):
            run_etl()

        assert len(invoked) == 1
        client.update_flow_run.assert_not_called()
        [record] = [r for r in caplog.records if r.name == _params.__name__]
        assert record.levelno == logging.ERROR
        assert record.exc_info is not None
        assert "cannot serialise" in str(record.exc_info[1])

    def test_nothing_is_recorded_outside_a_flow_run(
        self, tmp_path: Path, client: AcmePrefectClient
    ) -> None:
        _etl(tmp_path).fn(run_date="${yesterday}", updated_at_to="${now}")
        client.update_flow_run.assert_not_called()


@pytest.mark.usefixtures("in_run")
class TestRunName:
    def test_resolves_against_the_slot(self) -> None:
        run_name = RunNamePolicy("run_date")
        assert run_name(run_date="${yesterday}").startswith("20260921T000000-")

    def test_the_run_key_of_the_launch_comes_before_the_field(self) -> None:
        run_name = RunNamePolicy("run_date")
        assert run_name(run_key="orders-again", run_date="${yesterday}").startswith("orders-again-")

    def test_an_etl_flow_names_its_run_by_the_run_key(self, tmp_path: Path) -> None:
        run_name = _etl(tmp_path).flow_run_name

        assert run_name(run_key="orders-again", run_date="${yesterday}").startswith("orders-again-")

    def test_a_run_key_parameter_of_a_backfill_does_not_name_the_run(self) -> None:
        run_name = RunNamePolicy(None, FlowKind.BACKFILL)

        assert run_name(run_key="orders") == "2026-09-22T23:30"

    def test_a_run_name_shows_whole_seconds(self) -> None:
        run_name = RunNamePolicy("at")
        at = datetime(2026, 9, 21, microsecond=100_000, tzinfo=UTC)
        assert run_name(at=at).startswith("20260921T000000-")

    def test_scheduled_run_without_a_run_key_is_named_by_its_slot(self) -> None:
        run_name = RunNamePolicy(None)
        assert run_name(run_date="${yesterday}") == "2026-09-22T23:30"

    def test_reads_the_parameters_of_the_run_when_prefect_passes_none(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setitem(
            prefect_flow_run.FIELDS, "parameters", lambda: {"run_key": "orders-again"}
        )
        assert RunNamePolicy(None)().startswith("orders-again-")


class TestRunNameOutsideAFlowRun:
    def test_is_the_current_instant(self) -> None:
        before = datetime.now(tz=UTC).replace(microsecond=0)
        name = RunNamePolicy(None)(run_date="${yesterday}")
        after = datetime.now(tz=UTC)

        named = datetime.strptime(name, "%Y%m%dT%H%M%S").replace(tzinfo=UTC)
        assert before <= named <= after


class TestMaintenanceRunParams:
    @pytest.mark.usefixtures("in_run")
    def test_resolves_against_its_slot_and_records_it(
        self,
        maintenance_config: MagicMock,
        tmp_path: Path,
        stored: dict[str, Any],
        client: AcmePrefectClient,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        runner = MagicMock()
        runner.run.return_value = MaintenanceReport()
        monkeypatch.setattr(_maintenance.Observability, "from_config", MagicMock())
        monkeypatch.setattr(_maintenance.MaintenanceRunner, "from_config", lambda config: runner)
        cfg = tmp_path / "maintenance.yaml"
        cfg.write_text("params: {}\n", encoding="utf-8")
        flow = _maintenance.maintenance_flow(
            name="maintenance",
            step=AcmeOlderThanMaintenance,
            params_type=AcmeOlderThanParams,
            config_path=str(cfg),
            source_file=__file__,
        )

        _run(flow, stored, older_than="${today-7d}")

        assert runner.run.call_args.kwargs["params"].older_than == date(2026, 9, 15)
        client.update_flow_run.assert_called_once_with(
            RUN_ID, parameters={"older_than": "2026-09-15"}
        )


class TestBackfillRunParams:
    @pytest.mark.usefixtures("in_run")
    def test_window_and_start_from_resolve_against_the_slot(
        self,
        tmp_path: Path,
        stored: dict[str, Any],
        client: AcmePrefectClient,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        runner = MagicMock()
        monkeypatch.setattr(ETLRunner, "from_yaml", lambda *a, **k: runner)
        monkeypatch.setattr(_backfill_body, "build_observers", lambda *a, **k: [])
        cfg = tmp_path / "backfill.yaml"
        cfg.write_text("params: {}\n", encoding="utf-8")
        flow = backfill_flow(
            name="backfill",
            pipeline=AcmeWindowPipeline,
            params_type=AcmeSampleParams,
            config_path=str(cfg),
            source_file=__file__,
            per_chunk_processes=["AcmeWindowStagingProcess"],
            finalize_processes=["AcmeWindowStagingProcess"],
            window_start_field="updated_at_from",
            window_end_field="updated_at_to",
            chunk="day",
        )

        _run(
            flow,
            stored,
            updated_at_from="${today-3d}",
            updated_at_to="${today}",
            start_from="${yesterday}",
        )

        chunk_starts = [call.args[1].updated_at_from for call in runner.run.call_args_list[:-1]]
        assert chunk_starts == [datetime(2026, 9, 21, tzinfo=UTC)]
        client.update_flow_run.assert_called_once_with(
            RUN_ID,
            parameters={
                "updated_at_from": "2026-09-19T00:00:00Z",
                "updated_at_to": "2026-09-22T00:00:00Z",
                "start_from": "2026-09-21T00:00:00Z",
            },
        )
