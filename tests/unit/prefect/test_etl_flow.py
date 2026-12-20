"""Tests for the per-ETL Prefect flow factory."""

from __future__ import annotations

import inspect
import logging
import sys
import textwrap
import time
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import msgspec
import pytest

from loom.core.config.errors import ConfigError
from loom.core.errors import InvalidValue
from loom.core.log_names import LogField
from loom.etl.declarative.source import FromTable
from loom.etl.declarative.target import IntoTable
from loom.etl.deployment import RunKeyTakenOver, RunProgress, StepProgress
from loom.etl.deployment._params import (
    normalize_datetime_fields as _normalize_datetime_fields,
)
from loom.etl.deployment._params import unit_of_work
from loom.etl.deployment._placeholders import resolve_placeholder
from loom.etl.lineage._records import RunStatus
from loom.etl.pipeline import ETLParams, ETLPipeline, ETLProcess, ETLStep
from loom.etl.temp import TempScope
from loom.etl.testing import InMemoryTargetWriter
from loom.prefect import etl_flow
from loom.prefect._flow_yaml import read_yaml
from loom.prefect._meta import LOOM_ETL_META_ATTR as _LOOM_ETL_META_ATTR
from loom.prefect._meta import FlowIdentity
from loom.prefect.event import PrefectEvent
from loom.prefect.flow._assemble import FlowSettings
from loom.prefect.flow._factory import ETLFlowDefinition
from loom.testing import make
from tests.helpers.run_progress import InMemoryProgressStore
from tests.unit.prefect.doubles import AcmeSampleParams, AcmeSharedTempPipeline

_BOTH = ("AcmeCollectStep", "AcmePublishStep")


class AcmeSampleStep(ETLStep[AcmeSampleParams]):
    src = FromTable("raw.events")
    target = IntoTable("staging.events").replace()

    def execute(self, params: AcmeSampleParams, *, src):  # type: ignore[override]
        return src


class AcmeSampleProcess(ETLProcess[AcmeSampleParams]):
    steps = [AcmeSampleStep]


class AcmeSamplePipeline(ETLPipeline[AcmeSampleParams]):
    processes = [AcmeSampleProcess]


@pytest.fixture
def sample_config(write_yaml: Callable[[str, str], Path]) -> Path:
    """The YAML of one ETL deployment."""
    return write_yaml(
        "etl.yaml",
        """\
        etl: sample-etl
        run_key_field: updated_at_from
        schedule:
          cron: "0 6 * * *"
          timezone: Europe/Madrid
          enabled: true
        params:
          updated_at_from: ${now-1d}
          updated_at_to: ${now}
        environments:
          production:
            work_pool: loom-fargate
            job_variables:
              task_definition_arn: arn:aws:ecs:::task-definition/sample:1
              cpu: "1024"
          local:
            work_pool: loom-docker
            job_variables:
              image: sample:dev
        """,
    )


class AcmeDateParams(ETLParams, frozen=True):  # type: ignore[misc]
    day: date


class AcmeOptionalDatetimeParams(ETLParams, frozen=True):  # type: ignore[misc]
    updated_at_from: datetime | None = None
    label: str = "x"
    count: int = 0


class TestProcessesOfOneRun:
    @pytest.mark.parametrize("scope", TempScope)
    def test_a_process_reads_the_temp_an_earlier_process_wrote(
        self, sample_config: Path, published: InMemoryTargetWriter, scope: TempScope
    ) -> None:
        flow_obj = etl_flow(
            name="sample-etl",
            pipeline=AcmeSharedTempPipeline.over(scope),
            params_type=AcmeSampleParams,
            config_path=str(sample_config),
            source_file=__file__,
        )

        flow_obj.fn(
            updated_at_from=datetime(2024, 1, 1, tzinfo=UTC),
            updated_at_to=datetime(2024, 1, 2, tzinfo=UTC),
        )

        assert [spec.table_ref.ref for _, spec in published.written] == ["staging.events"]

    @pytest.mark.parametrize(
        ("scope", "done", "processes", "expected"),
        [
            pytest.param("attempt", (), None, None, id="every-step"),
            pytest.param(
                "attempt", (), ["AcmePublishProcess"], ("AcmePublishProcess",), id="one-process"
            ),
            pytest.param("run_key", _BOTH[:1], None, _BOTH[1:], id="resumed"),
            pytest.param("attempt", _BOTH[:1], None, _BOTH, id="resumed-without-its-temp"),
            pytest.param(
                "attempt", _BOTH[:1], ["AcmePublishProcess"], _BOTH, id="resumed-one-process"
            ),
        ],
    )
    def test_runs_the_steps_still_pending_in_the_selected_processes(
        self,
        sample_config: Path,
        from_yaml: MagicMock,
        recording_progress: InMemoryProgressStore,
        empty_progress: RunProgress,
        scope: str,
        done: tuple[str, ...],
        processes: list[str] | None,
        expected: tuple[str, ...] | None,
    ) -> None:
        recording_progress.stored[empty_progress.run_key] = msgspec.structs.replace(
            empty_progress,
            steps=tuple(make(StepProgress, step=name, status=RunStatus.SUCCESS) for name in done),
        )
        flow_obj = etl_flow(
            name="sample-etl",
            pipeline=AcmeSharedTempPipeline.over(TempScope(scope)),
            params_type=AcmeSampleParams,
            config_path=str(sample_config),
            source_file=__file__,
            progress_store=recording_progress,
        )

        flow_obj.fn(
            updated_at_from=datetime(2024, 1, 1, tzinfo=UTC),
            updated_at_to=datetime(2024, 1, 2, tzinfo=UTC),
            processes=processes,
        )

        assert from_yaml.return_value.run.call_args.kwargs["include"] == expected

    @pytest.mark.usefixtures("published")
    @pytest.mark.parametrize(
        ("processes", "kept"),
        [(["AcmeCollectProcess"], True), (None, False)],
        ids=["steps-left", "all-done"],
    )
    def test_the_temps_of_the_run_key_stay_while_a_later_run_may_read_them(
        self,
        tmp_path: Path,
        sample_config: Path,
        recording_progress: InMemoryProgressStore,
        processes: list[str] | None,
        kept: bool,
    ) -> None:
        flow_obj = etl_flow(
            name="sample-etl",
            pipeline=AcmeSharedTempPipeline.over(TempScope.RUN_KEY),
            params_type=AcmeSampleParams,
            config_path=str(sample_config),
            source_file=__file__,
            progress_store=recording_progress,
        )

        flow_obj.fn(
            updated_at_from=datetime(2024, 1, 1, tzinfo=UTC),
            updated_at_to=datetime(2024, 1, 2, tzinfo=UTC),
            processes=processes,
        )

        assert any(path.is_file() for path in (tmp_path / "temps").rglob("*")) is kept

    @pytest.mark.usefixtures("published")
    @pytest.mark.parametrize("lost", [False, True], ids=["cannot-be-saved", "key-taken"])
    def test_the_temps_of_the_run_key_stay_when_its_end_is_not_saved(
        self,
        tmp_path: Path,
        sample_config: Path,
        recording_progress: InMemoryProgressStore,
        empty_progress: RunProgress,
        lost: bool,
    ) -> None:
        taken = {empty_progress.run_key: empty_progress.with_revision("other")}
        recording_progress.after_save = lambda: (
            recording_progress.stored.update(taken)
            if lost
            else recording_progress.fail_next_save(OSError("bucket unavailable"))
        )
        flow_obj = etl_flow(
            name="sample-etl",
            pipeline=AcmeSharedTempPipeline.over(TempScope.RUN_KEY),
            params_type=AcmeSampleParams,
            config_path=str(sample_config),
            source_file=__file__,
            progress_store=recording_progress,
        )

        with pytest.raises(RunKeyTakenOver if lost else OSError):
            flow_obj.fn(
                updated_at_from=datetime(2024, 1, 1, tzinfo=UTC),
                updated_at_to=datetime(2024, 1, 2, tzinfo=UTC),
            )

        assert any(path.is_file() for path in (tmp_path / "temps").rglob("*"))

    @pytest.mark.parametrize(
        ("done", "completed"),
        [(_BOTH[:1], False), (_BOTH, True)],
        ids=["some-left", "all-done"],
    )
    def test_a_run_with_nothing_to_do_completes_only_when_no_step_is_left(
        self,
        sample_config: Path,
        from_yaml: MagicMock,
        recording_progress: InMemoryProgressStore,
        empty_progress: RunProgress,
        done: tuple[str, ...],
        completed: bool,
    ) -> None:
        recording_progress.stored[empty_progress.run_key] = msgspec.structs.replace(
            empty_progress,
            steps=tuple(make(StepProgress, step=name, status=RunStatus.SUCCESS) for name in done),
        )
        flow_obj = etl_flow(
            name="sample-etl",
            pipeline=AcmeSharedTempPipeline.over(TempScope.RUN_KEY),
            params_type=AcmeSampleParams,
            config_path=str(sample_config),
            source_file=__file__,
            progress_store=recording_progress,
        )

        flow_obj.fn(
            updated_at_from=datetime(2024, 1, 1, tzinfo=UTC),
            updated_at_to=datetime(2024, 1, 2, tzinfo=UTC),
            processes=["AcmeCollectProcess"],
        )

        stored = recording_progress.stored[empty_progress.run_key]
        assert (stored.completed_at is not None) is completed

    @pytest.mark.usefixtures("in_run")
    def test_the_retries_of_a_flow_run_without_a_run_key_field_share_a_run_key(
        self, write_yaml: Callable[[str, str], Path], invoked: list[tuple[Any, Any]]
    ) -> None:
        flow_obj = etl_flow(
            name="sample-etl",
            pipeline=AcmeSamplePipeline,
            params_type=AcmeSampleParams,
            config_path=str(write_yaml("etl.yaml", "params: {}")),
            source_file=__file__,
        )
        window = {
            "updated_at_from": datetime(2024, 1, 1, tzinfo=UTC),
            "updated_at_to": datetime(2024, 1, 2, tzinfo=UTC),
        }

        flow_obj.fn(**window)
        flow_obj.fn(**window)

        assert len({run_key for _, run_key in invoked}) == 1

    def test_the_run_key_parameter_is_the_run_key_of_the_run(
        self, sample_config: Path, invoked: list[tuple[Any, Any]]
    ) -> None:
        flow_obj = etl_flow(
            name="sample-etl",
            pipeline=AcmeSamplePipeline,
            params_type=AcmeSampleParams,
            config_path=str(sample_config),
            source_file=__file__,
        )

        flow_obj.fn(
            updated_at_from=datetime(2024, 1, 1, tzinfo=UTC),
            updated_at_to=datetime(2024, 1, 2, tzinfo=UTC),
            run_key="orders-again",
        )

        assert [run_key for _, run_key in invoked] == ["orders-again"]

    def test_a_flow_with_a_progress_store_needs_a_name_for_each_step(
        self, sample_config: Path, recording_progress: InMemoryProgressStore
    ) -> None:
        class TwinProcess(ETLProcess[AcmeSampleParams]):
            steps = [type("AcmeSampleStep", (AcmeSampleStep,), dict(vars(AcmeSampleStep)))]

        class TwinPipeline(ETLPipeline[AcmeSampleParams]):
            processes = [AcmeSampleProcess, TwinProcess]

        with pytest.raises(InvalidValue, match="TwinPipeline.*'AcmeSampleStep'"):
            etl_flow(
                name="sample-etl",
                pipeline=TwinPipeline,
                params_type=AcmeSampleParams,
                config_path=str(sample_config),
                source_file=__file__,
                progress_store=recording_progress,
            )


class TestETLFlow:
    @pytest.fixture
    def flow_obj(self, sample_config: Path) -> Any:
        return etl_flow(
            name="sample-etl",
            pipeline=AcmeSamplePipeline,
            params_type=AcmeSampleParams,
            config_path=str(sample_config),
            source_file=__file__,
        )

    def test_name_matches_the_argument(self, flow_obj: Any) -> None:
        assert flow_obj.name == "sample-etl"

    def test_synthesizes_a_typed_signature(self, flow_obj: Any) -> None:
        sig = flow_obj.fn.__signature__
        parameters = sig.parameters
        assert list(parameters.keys()) == [
            "updated_at_from",
            "updated_at_to",
            "env",
            "run_key",
            "processes",
        ]
        assert parameters["updated_at_from"].annotation is datetime
        assert parameters["env"].default is None
        assert parameters["run_key"].default is None
        assert parameters["processes"].default is None
        assert parameters["processes"].annotation == list[str] | None

    def test_attaches_discovery_metadata(self, flow_obj: Any, sample_config: Path) -> None:
        meta = getattr(flow_obj, _LOOM_ETL_META_ATTR)
        assert meta.name == "sample-etl"
        assert meta.config_path == str(sample_config.resolve())
        assert meta.source_file == str(Path(__file__).resolve())
        assert meta.run_key_field == "updated_at_from"
        assert meta.schedule == {
            "cron": "0 6 * * *",
            "timezone": "Europe/Madrid",
            "enabled": True,
        }
        assert meta.raw_params == {
            "updated_at_from": "${now-1d}",
            "updated_at_to": "${now}",
        }
        assert meta.pool_config["production"]["work_pool"] == "loom-fargate"
        assert meta.pool_config["production"]["job_variables"]["cpu"] == "1024"
        assert meta.pool_config["local"]["work_pool"] == "loom-docker"
        assert meta.pool_config["local"]["job_variables"]["image"] == "sample:dev"

    def test_captures_tags_when_present(self, tmp_path: Path) -> None:
        content = textwrap.dedent(
            """\
            etl: sample-etl
            tags:
              - mongo
              - daily
              - team:data-platform
            params: {}
            """
        )
        yaml_path = tmp_path / "tagged.yaml"
        yaml_path.write_text(content, encoding="utf-8")
        flow_obj = etl_flow(
            name="tagged-etl",
            pipeline=AcmeSamplePipeline,
            params_type=AcmeSampleParams,
            config_path=str(yaml_path),
            source_file=__file__,
        )
        meta = getattr(flow_obj, _LOOM_ETL_META_ATTR)
        assert meta.tags == ("mongo", "daily", "team:data-platform")

    def test_tags_default_to_an_empty_tuple(self, flow_obj: Any) -> None:
        meta = getattr(flow_obj, _LOOM_ETL_META_ATTR)
        assert meta.tags == ()

    def test_deploy_passes_meta_name_and_yaml_tags_without_loom_etl(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from unittest.mock import MagicMock

        from loom.prefect import deploy_flow

        content = textwrap.dedent(
            """\
            etl: sample-etl
            tags:
              - mongo
              - daily
            params: {}
            environments:
              production:
                work_pool: loom-fargate
                job_variables:
                  image: sample:dev
                  cpu: "1024"
            """
        )
        yaml_path = tmp_path / "deploy_tags.yaml"
        yaml_path.write_text(content, encoding="utf-8")
        flow_obj = etl_flow(
            name="deploy-tags-etl",
            pipeline=AcmeSamplePipeline,
            params_type=AcmeSampleParams,
            config_path=str(yaml_path),
            source_file=__file__,
        )
        monkeypatch.setattr(sys.modules[__name__], "deploy_tags_etl", flow_obj, raising=False)

        sourced = MagicMock()
        sourced.deploy = MagicMock(return_value="deployment-id-abc")
        flow_obj.from_source = MagicMock(return_value=sourced)

        deployment_id = deploy_flow(flow_obj, env="production", work_pool="default-pool")

        assert deployment_id == "deployment-id-abc"
        deploy_kwargs = sourced.deploy.call_args.kwargs
        assert deploy_kwargs["tags"] == ["deploy-tags-etl", "mongo", "daily"]
        assert "loom-etl" not in deploy_kwargs["tags"]

    def test_prometheus_adapter_is_wired_when_env_is_set(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from loom.prefect.flow._runtime import build_observers

        monkeypatch.setenv("PROMETHEUS_PUSHGATEWAY_URL", "https://pushgateway:9091")
        observers = build_observers(None)
        assert any(type(o).__name__ == "PrometheusLifecycleObserver" for o in observers)

    def test_prometheus_adapter_is_absent_when_env_is_missing(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from loom.prefect.flow._runtime import build_observers

        monkeypatch.delenv("PROMETHEUS_PUSHGATEWAY_URL", raising=False)
        observers = build_observers(None)
        assert not any(type(o).__name__ == "PrometheusLifecycleObserver" for o in observers)

    def test_rejects_non_string_tags(self, tmp_path: Path) -> None:
        content = textwrap.dedent(
            """\
            etl: sample-etl
            tags:
              - mongo
              - 42
            params: {}
            """
        )
        yaml_path = tmp_path / "bad_tags.yaml"
        yaml_path.write_text(content, encoding="utf-8")
        with pytest.raises(TypeError, match="tags"):
            etl_flow(
                name="sample-etl",
                pipeline=AcmeSamplePipeline,
                params_type=AcmeSampleParams,
                config_path=str(yaml_path),
                source_file=__file__,
            )


class TestDatetimeFieldNormalisation:
    def test_naive_datetime_string_is_normalized_to_utc(self) -> None:
        out = _normalize_datetime_fields(
            {"updated_at_from": "2026-06-03T00:00:00", "updated_at_to": "2026-06-04T00:00:00"},
            AcmeSampleParams,
        )
        assert isinstance(out["updated_at_from"], datetime)
        assert out["updated_at_from"].tzinfo is UTC
        assert out["updated_at_to"].tzinfo is UTC

    def test_naive_datetime_object_is_normalized_to_utc(self) -> None:
        naive = datetime(2026, 6, 3, 0, 0, 0)
        out = _normalize_datetime_fields(
            {"updated_at_from": naive, "updated_at_to": naive},
            AcmeSampleParams,
        )
        assert out["updated_at_from"].tzinfo is UTC
        assert out["updated_at_from"].replace(tzinfo=None) == naive

    def test_offset_bearing_datetime_string_is_parsed_keeping_its_instant(self) -> None:
        out = _normalize_datetime_fields(
            {
                "updated_at_from": "2026-06-03T00:00:00+02:00",
                "updated_at_to": "2026-06-04T00:00:00Z",
            },
            AcmeSampleParams,
        )
        assert isinstance(out["updated_at_from"], datetime)
        assert out["updated_at_from"].utcoffset() == timedelta(hours=2)
        assert out["updated_at_from"].astimezone(UTC) == datetime(2026, 6, 2, 22, 0, tzinfo=UTC)
        assert isinstance(out["updated_at_to"], datetime)

    def test_aware_datetime_passes_through(self) -> None:
        aware = datetime(2026, 6, 3, 0, 0, 0, tzinfo=UTC)
        out = _normalize_datetime_fields(
            {"updated_at_from": aware, "updated_at_to": aware},
            AcmeSampleParams,
        )
        assert out["updated_at_from"] is aware

    def test_aware_datetime_with_offset_passes_through(self) -> None:
        offset = timezone(timedelta(hours=2))
        aware = datetime(2026, 6, 3, 0, 0, 0, tzinfo=offset)
        out = _normalize_datetime_fields(
            {"updated_at_from": aware, "updated_at_to": aware},
            AcmeSampleParams,
        )
        assert out["updated_at_from"].tzinfo is offset
        assert out["updated_at_from"].utcoffset() == timedelta(hours=2)

    def test_the_run_key_of_an_offset_bearing_string_uses_its_utc_instant(self) -> None:
        resolved = _normalize_datetime_fields(
            {"updated_at_from": "2026-06-03T00:00:00+02:00"},
            AcmeSampleParams,
        )
        assert unit_of_work(resolved["updated_at_from"]) == "20260602t220000"

    def test_a_date_on_a_datetime_field_becomes_its_midnight_in_utc(self) -> None:
        out = _normalize_datetime_fields(
            {"updated_at_from": date(2026, 6, 3), "updated_at_to": date(2026, 6, 4)},
            AcmeSampleParams,
        )
        assert out["updated_at_from"] == datetime(2026, 6, 3, tzinfo=UTC)
        assert out["updated_at_to"] == datetime(2026, 6, 4, tzinfo=UTC)

    def test_a_date_field_keeps_its_date(self, tmp_path: Path) -> None:
        # Only datetime is coerced, so a date-declared field is untouched.
        out = _normalize_datetime_fields({"day": date(2026, 6, 3)}, AcmeDateParams)
        assert out["day"] == date(2026, 6, 3)

    def test_unit_of_work_of_two_offsets_distinguishes_the_instants(self) -> None:
        madrid = timezone(timedelta(hours=2))
        at_madrid = {"updated_at_from": datetime(2026, 6, 3, 0, 0, tzinfo=madrid)}
        at_utc = {"updated_at_from": datetime(2026, 6, 3, 0, 0, tzinfo=UTC)}
        assert unit_of_work(at_madrid["updated_at_from"]) == "20260602t220000"
        assert unit_of_work(at_utc["updated_at_from"]) == "20260603t000000"

    def test_unit_of_work_keeps_a_fraction_of_a_second(self) -> None:
        resolved = {"at": datetime(2026, 6, 3, microsecond=100_000, tzinfo=UTC)}
        assert unit_of_work(resolved["at"]) == "20260603t000000_100000"

    def test_unit_of_work_of_a_date_keeps_its_day(self) -> None:
        resolved = {"updated_at_from": date(2026, 6, 3)}
        assert unit_of_work(resolved["updated_at_from"]) == "20260603t000000"

    def test_unit_of_work_of_a_naive_datetime_ignores_the_local_zone(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # A naive value means UTC here, so the machine's zone must not shift it.
        monkeypatch.setenv("TZ", "America/New_York")
        time.tzset()
        try:
            resolved = {"updated_at_from": datetime(2026, 6, 3, 0, 0)}
            assert unit_of_work(resolved["updated_at_from"]) == "20260603t000000"
        finally:
            monkeypatch.undo()
            time.tzset()

    def test_non_datetime_fields_untouched(self) -> None:
        out = _normalize_datetime_fields(
            {"updated_at_from": None, "label": "hello", "count": 42},
            AcmeOptionalDatetimeParams,
        )
        assert out["label"] == "hello"
        assert out["count"] == 42

    def test_placeholder_now_produces_aware_datetime(self) -> None:
        resolved = {
            "updated_at_from": resolve_placeholder("${now}"),
            "updated_at_to": resolve_placeholder("${now}"),
        }
        out = _normalize_datetime_fields(resolved, AcmeSampleParams)
        assert out["updated_at_from"].tzinfo is UTC
        # Idempotent: the aware datetime is unchanged.
        assert out["updated_at_from"] is resolved["updated_at_from"]

    def test_optional_datetime_none_value(self) -> None:
        out = _normalize_datetime_fields(
            {"updated_at_from": None},
            AcmeOptionalDatetimeParams,
        )
        assert out["updated_at_from"] is None


class TestETLFlowDefinition:
    def test_rejects_a_non_struct_params_type(self, sample_config: Path) -> None:
        class NotAStruct:
            pass

        with pytest.raises((TypeError, ValueError)):
            etl_flow(
                name="bad-etl",
                pipeline=AcmeSamplePipeline,
                params_type=NotAStruct,  # type: ignore[arg-type]
                config_path=str(sample_config),
                source_file=__file__,
            )

    @pytest.mark.parametrize("reserved", ["env", "run_key", "processes"])
    def test_a_parameter_named_like_one_of_the_flow_is_refused(
        self, sample_config: Path, reserved: str
    ) -> None:
        params_type = msgspec.defstruct("AcmeReservedParams", ["updated_at_from", reserved])

        with pytest.raises(ValueError, match=f"AcmeReservedParams.*: {reserved};"):
            etl_flow(
                name="sample-etl",
                pipeline=AcmeSamplePipeline,
                params_type=params_type,
                config_path=str(sample_config),
                source_file=__file__,
            )

    def test_the_former_name_of_the_run_key_field_is_refused(self) -> None:
        with pytest.raises(ConfigError, match="correlation_field is now run_key_field"):
            FlowSettings.from_mapping({"correlation_field": "run_date"})

    def test_from_mapping_matches_file_metadata(self, sample_config: Path) -> None:
        from_file = etl_flow(
            name="sample-etl",
            pipeline=AcmeSamplePipeline,
            params_type=AcmeSampleParams,
            config_path=str(sample_config),
            source_file=__file__,
        )
        settings = FlowSettings.from_mapping(read_yaml(str(sample_config)))
        from_mapping = ETLFlowDefinition(
            identity=FlowIdentity.named("sample-etl"),
            pipeline=AcmeSamplePipeline,
            params_type=AcmeSampleParams,
            settings=settings,
            config_path=str(sample_config),
            source_file=__file__,
        ).build()
        assert getattr(from_mapping, _LOOM_ETL_META_ATTR) == getattr(from_file, _LOOM_ETL_META_ATTR)
        assert from_mapping.name == from_file.name
        assert from_mapping.retries == from_file.retries
        assert from_mapping.retry_delay_seconds == from_file.retry_delay_seconds
        assert inspect.signature(from_mapping) == inspect.signature(from_file)

    def test_keeps_a_cloud_uri_config_path_verbatim(self, sample_config: Path) -> None:
        settings = FlowSettings.from_mapping(read_yaml(str(sample_config)))
        flow_obj = ETLFlowDefinition(
            identity=FlowIdentity.named("sample-etl"),
            pipeline=AcmeSamplePipeline,
            params_type=AcmeSampleParams,
            settings=settings,
            config_path="s3://b/x.yaml",
            source_file=__file__,
        ).build()
        assert getattr(flow_obj, _LOOM_ETL_META_ATTR).config_path == "s3://b/x.yaml"

    @pytest.mark.parametrize(
        ("max_attempts", "stored", "logged"),
        [
            pytest.param(3, False, [PrefectEvent.RETRIES_WITHOUT_PROGRESS], id="no-store"),
            pytest.param(3, True, [], id="store"),
            pytest.param(1, False, [], id="no-retries"),
        ],
    )
    def test_retries_without_a_progress_store_are_warned_about(
        self,
        recording_progress: InMemoryProgressStore,
        caplog: pytest.LogCaptureFixture,
        max_attempts: int,
        stored: bool,
        logged: list[PrefectEvent],
    ) -> None:
        caplog.set_level(logging.WARNING)

        ETLFlowDefinition(
            identity=FlowIdentity.named("orders-daily"),
            pipeline=AcmeSamplePipeline,
            params_type=AcmeSampleParams,
            settings=FlowSettings.from_mapping({"retry": {"max_attempts": max_attempts}}),
            config_path="s3://acme-config/orders.yaml",
            source_file=__file__,
            progress_store=recording_progress if stored else None,
        ).build()

        assert [
            (r.msg, "repeats the steps" in r.__dict__[LogField.REASON]) for r in caplog.records
        ] == [(event, True) for event in logged]

    def test_dashed_name_keeps_prefect_flow_name_and_identifier(self, sample_config: Path) -> None:
        flow_obj = etl_flow(
            name="daily-orders",
            pipeline=AcmeSamplePipeline,
            params_type=AcmeSampleParams,
            config_path=str(sample_config),
            source_file=__file__,
        )
        assert flow_obj.name == "daily-orders"
        assert flow_obj.fn.__name__ == "daily_orders"


class TestValidateProcesses:
    @pytest.fixture
    def known(self) -> frozenset[str]:
        from loom.etl.compiler import ETLCompiler

        plan = ETLCompiler().compile(AcmeSamplePipeline)
        return frozenset(process.name for process in plan.processes)

    def test_accepts_known_name(self, known: frozenset[str]) -> None:
        from loom.etl.deployment._stages import validate_stage_names

        assert validate_stage_names(["AcmeSampleProcess"], known) == ("AcmeSampleProcess",)

    def test_none_passes_through(self, known: frozenset[str]) -> None:
        from loom.etl.deployment._stages import validate_stage_names

        assert validate_stage_names(None, known) is None

    def test_an_empty_list_selects_nothing(self, known: frozenset[str]) -> None:
        from loom.etl.deployment._stages import validate_stage_names

        assert validate_stage_names([], known) == ()

    def test_rejects_unknown_name(self, known: frozenset[str]) -> None:
        from loom.etl.deployment._stages import validate_stage_names

        with pytest.raises(ValueError, match="unknown"):
            validate_stage_names(["DoesNotExist"], known)

    def test_rejects_non_list_value(self, known: frozenset[str]) -> None:
        from loom.etl.deployment._stages import validate_stage_names

        with pytest.raises(TypeError, match="processes"):
            validate_stage_names("not-a-list", known)

    def test_rejects_non_string_entries(self, known: frozenset[str]) -> None:
        from loom.etl.deployment._stages import validate_stage_names

        with pytest.raises(TypeError, match="processes"):
            validate_stage_names([1, 2], known)
