"""Several Prefect deployments may group under one flow.

A deployment not named after its flow gets its own entrypoint attribute,
correlation ids and manifests, so a daily run and a replay of the same flow
and day never resume each other's steps. A deployment named after its flow,
or left unnamed, keeps every name it had before deployments could differ.
"""

from __future__ import annotations

import sys
import textwrap
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest.mock import MagicMock

import prefect
import pytest
from prefect.events import DeploymentEventTrigger

from loom.prefect import FlowIdentity as RootFlowIdentity
from loom.prefect import backfill_flow, deploy_flow, etl_flow, maintenance_flow
from loom.prefect._meta import LOOM_ETL_META_ATTR, ETLFlowMeta, FlowIdentity
from loom.prefect.flow import _assemble, _backfill_body, _body
from loom.prefect.flow._hooks import pause_schedule_on_failure
from loom.prefect.manifest import RunManifest
from loom.prefect.notify import NotifyEvent, SlackNotifier, SnsNotifier
from tests.unit.prefect.doubles import (
    AcmeMaintenance,
    AcmeMaintenanceParams,
    AcmeSampleParams,
    AcmeWindowPipeline,
    AcmeWindowStagingProcess,
)

_SOURCE_FILE = "/app/src/flows/market_ads.py"
_WINDOW = {
    "updated_at_from": datetime(2024, 1, 1, tzinfo=UTC),
    "updated_at_to": datetime(2024, 1, 2, tzinfo=UTC),
}
_YAML = textwrap.dedent(
    """\
    correlation_field: updated_at_from
    tags: [ads]
    params: {}
    environments:
      production:
        work_pool: loom-fargate
    """
)
_STAGING = AcmeWindowStagingProcess.__name__


class _RecordingManifestStore:
    """Records the correlation id of every manifest a run loads."""

    def __init__(self) -> None:
        self.loaded: list[str] = []

    def load(self, correlation_id: str) -> RunManifest | None:
        self.loaded.append(correlation_id)
        return None

    def save(self, manifest: RunManifest) -> None:
        del manifest

    def delete(self, correlation_id: str) -> None:
        del correlation_id


class _RecordingNotifier:
    """Records every event a flow hook sends."""

    def __init__(self) -> None:
        self.events: list[NotifyEvent] = []

    def notify(self, event: NotifyEvent) -> None:
        self.events.append(event)


def _config(tmp_path: Path, extra: str = "") -> str:
    path = tmp_path / "market_ads.yaml"
    path.write_text(_YAML + extra, encoding="utf-8")
    return str(path)


def _etl(
    tmp_path: Path,
    deployment: str | None = None,
    manifest_store: _RecordingManifestStore | None = None,
    extra_yaml: str = "",
) -> Any:
    return etl_flow(
        name="market-ads",
        deployment=deployment,
        pipeline=AcmeWindowPipeline,
        params_type=AcmeSampleParams,
        config_path=_config(tmp_path, extra_yaml),
        source_file=_SOURCE_FILE,
        manifest_store=manifest_store,
    )


def _backfill(tmp_path: Path, deployment: str | None = None) -> Any:
    return backfill_flow(
        name="market-ads",
        deployment=deployment,
        pipeline=AcmeWindowPipeline,
        params_type=AcmeSampleParams,
        config_path=_config(tmp_path),
        source_file=_SOURCE_FILE,
        per_chunk_processes=[_STAGING],
        finalize_processes=[_STAGING],
        window_start_field="updated_at_from",
        window_end_field="updated_at_to",
    )


def _meta(flow: Any) -> ETLFlowMeta:
    meta = getattr(flow, LOOM_ETL_META_ATTR)
    assert isinstance(meta, ETLFlowMeta)
    return meta


def _expose(monkeypatch: pytest.MonkeyPatch, **attributes: Any) -> None:
    module = ModuleType("flows.market_ads")
    module.__file__ = _SOURCE_FILE
    for attribute, value in attributes.items():
        setattr(module, attribute, value)
    monkeypatch.setitem(sys.modules, module.__name__, module)


def _deploy(flow: Any) -> dict[str, Any]:
    sourced = MagicMock()
    sourced.deploy = MagicMock(return_value="deployment-id")
    flow.from_source = MagicMock(return_value=sourced)
    deploy_flow(flow, env="production")
    return {**sourced.deploy.call_args.kwargs, **flow.from_source.call_args.kwargs}


@pytest.fixture
def runner(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    recorder = MagicMock()
    # Runs each process inline: a real Prefect task outside a flow run
    # starts a temporary API server.
    monkeypatch.setattr(prefect, "task", lambda **_kwargs: lambda fn: fn)
    for module in (_body, _backfill_body):
        monkeypatch.setattr(module.ETLRunner, "from_yaml", lambda *a, **k: recorder)
        monkeypatch.setattr(module, "build_observers", lambda *a, **k: [])
        monkeypatch.setattr(module, "install_log_bridge", lambda *a, **k: None)
        monkeypatch.setattr(module, "uninstall_log_bridge", lambda *a, **k: None)
        monkeypatch.setattr(module, "prefect_flow_run_id", lambda: None)
    return recorder


def _correlation_ids(runner: MagicMock) -> list[str]:
    return [call.kwargs["correlation_id"] for call in runner.run.call_args_list]


class TestFlowIdentity:
    def test_a_deployment_left_unnamed_takes_the_flow_name(self) -> None:
        identity = FlowIdentity.named("daily-orders")

        assert identity.deployment == "daily-orders"
        assert identity.key == "daily-orders"
        assert identity.attribute == "daily_orders"
        assert identity.label == "daily-orders"
        assert identity.tags == ("daily-orders",)

    def test_a_deployment_named_after_its_flow_is_the_classic_identity(self) -> None:
        assert FlowIdentity.named("daily-orders", "daily-orders") == FlowIdentity.named(
            "daily-orders"
        )

    def test_a_kebab_case_deployment_gets_its_own_key_and_identifier(self) -> None:
        identity = FlowIdentity.named("market-ads", "replay-model-by-day")

        assert identity.key == "market-ads__replay-model-by-day"
        assert identity.attribute == "market_ads__replay_model_by_day"
        assert identity.attribute.isidentifier()
        assert identity.label == "market-ads/replay-model-by-day"
        assert identity.tags == ("market-ads", "deployment:market-ads/replay-model-by-day")

    def test_the_key_does_not_collide_with_a_classic_dashed_name(self) -> None:
        grouped = FlowIdentity.named("market-ads", "daily")

        assert grouped.key != FlowIdentity.named("market-ads-daily").key

    def test_a_classic_name_keeps_its_double_underscore(self) -> None:
        assert FlowIdentity.named("market-ads__daily").key == "market-ads__daily"

    @pytest.mark.parametrize(
        ("flow", "deployment"),
        [
            ("a__b", "c"),
            ("a", "b__c"),
            ("a--b", "c"),
            ("a", "b--c"),
            ("market_ads", "daily"),
            ("market-ads", "-daily"),
            ("market-ads", "daily-"),
        ],
    )
    def test_a_grouped_name_that_could_not_be_read_back_from_its_key_is_rejected(
        self, flow: str, deployment: str
    ) -> None:
        with pytest.raises(ValueError, match="joined by single hyphens"):
            FlowIdentity.named(flow, deployment)

    @pytest.mark.parametrize(
        ("flow", "deployment"),
        [("market ads", "daily"), ("market.ads", "daily"), ("market-ads", "back fill")],
    )
    def test_a_grouped_name_with_other_characters_is_rejected(
        self, flow: str, deployment: str
    ) -> None:
        with pytest.raises(ValueError, match="joined by single hyphens"):
            FlowIdentity.named(flow, deployment)

    def test_a_grouped_flow_yielding_no_identifier_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="not a Python identifier"):
            FlowIdentity.named("2024-close", "daily")

    def test_it_is_exported_from_loom_prefect(self) -> None:
        assert RootFlowIdentity is FlowIdentity

    @pytest.mark.parametrize(
        ("flow", "deployment"),
        [("market/ads", None), ("market-ads", "daily/replay"), ("", None), ("market-ads", "")],
    )
    def test_a_name_that_is_empty_or_holds_a_slash_is_rejected(
        self, flow: str, deployment: str | None
    ) -> None:
        with pytest.raises(ValueError, match="non-empty and free of '/'"):
            FlowIdentity.named(flow, deployment)


class TestEtlFlow:
    def test_the_prefect_flow_takes_the_flow_name_and_the_body_the_deployment_attribute(
        self, tmp_path: Path
    ) -> None:
        flow = _etl(tmp_path, deployment="daily")

        assert flow.name == "market-ads"
        assert flow.fn.__name__ == "market_ads__daily"
        assert _meta(flow).name == "market-ads"
        assert _meta(flow).identity == FlowIdentity.named("market-ads", "daily")

    def test_a_flow_without_deployment_keeps_its_correlation_id(
        self, tmp_path: Path, runner: MagicMock
    ) -> None:
        store = _RecordingManifestStore()

        _etl(tmp_path, manifest_store=store).fn(**_WINDOW)

        assert _correlation_ids(runner) == ["market-ads-20240101T000000"]
        assert store.loaded == ["market-ads-20240101T000000"]

    def test_two_deployments_of_one_flow_and_day_load_different_manifests(
        self, tmp_path: Path, runner: MagicMock
    ) -> None:
        store = _RecordingManifestStore()

        _etl(tmp_path, deployment="daily", manifest_store=store).fn(**_WINDOW)
        _etl(tmp_path, deployment="replay-model-by-day", manifest_store=store).fn(**_WINDOW)

        assert store.loaded == [
            "market-ads__daily-20240101T000000",
            "market-ads__replay-model-by-day-20240101T000000",
        ]
        assert _correlation_ids(runner) == store.loaded
        assert [call.kwargs["run_id"].rpartition("-")[0] for call in runner.run.call_args_list] == [
            "market-ads__daily",
            "market-ads__replay-model-by-day",
        ]


class TestBuildRejectsMalformedNames:
    @pytest.mark.parametrize("deployment", ["back fill", "daily__x", "daily.x"])
    def test_an_etl_flow_with_a_malformed_deployment_fails_at_build(
        self, tmp_path: Path, deployment: str
    ) -> None:
        with pytest.raises(ValueError, match="joined by single hyphens"):
            _etl(tmp_path, deployment=deployment)


class TestMaintenanceFlow:
    def test_a_maintenance_deployment_groups_under_its_flow(self, tmp_path: Path) -> None:
        flow = maintenance_flow(
            name="market-ads",
            deployment="vacuum",
            step=AcmeMaintenance,
            params_type=AcmeMaintenanceParams,
            config_path=_config(tmp_path),
            source_file=_SOURCE_FILE,
        )

        assert flow.name == "market-ads"
        assert flow.fn.__name__ == "market_ads__vacuum"
        assert _meta(flow).identity == FlowIdentity.named("market-ads", "vacuum")


class TestNotifications:
    @pytest.fixture
    def notifier(self, monkeypatch: pytest.MonkeyPatch) -> _RecordingNotifier:
        recorder = _RecordingNotifier()
        monkeypatch.setattr(_assemble, "build_notifiers", lambda *a, **k: (recorder,))
        return recorder

    @staticmethod
    def _run_hooks(hooks: list[Any], flow: Any) -> None:
        flow_run = MagicMock(parameters={}, total_run_time=None, id=None)
        flow_run.name = "run-1"
        for hook in hooks:
            hook(flow, flow_run, MagicMock(message="killed"))

    def test_a_crashed_run_notifies_without_pausing_the_schedules(
        self, tmp_path: Path, notifier: _RecordingNotifier
    ) -> None:
        flow = _etl(tmp_path)

        self._run_hooks(flow.on_crashed_hooks, flow)

        assert [event.state for event in notifier.events] == ["Crashed"]
        assert pause_schedule_on_failure not in flow.on_crashed_hooks
        assert pause_schedule_on_failure in flow.on_failure_hooks

    def test_a_grouped_deployment_notifies_its_flow_and_deployment(
        self, tmp_path: Path, notifier: _RecordingNotifier
    ) -> None:
        flow = _etl(tmp_path, deployment="daily")

        self._run_hooks(flow.on_completion_hooks, flow)

        [event] = notifier.events
        assert (event.flow_name, event.deployment, event.label) == (
            "market-ads",
            "daily",
            "market-ads/daily",
        )

    def test_a_classic_flow_notifies_no_deployment(
        self, tmp_path: Path, notifier: _RecordingNotifier
    ) -> None:
        flow = _etl(tmp_path)

        self._run_hooks(flow.on_completion_hooks, flow)

        [event] = notifier.events
        assert (event.flow_name, event.deployment) == ("market-ads", None)


def _crash_event(deployment: str | None = None) -> NotifyEvent:
    return NotifyEvent(
        flow_name="market-ads",
        deployment=deployment,
        label=None if deployment is None else f"market-ads/{deployment}",
        flow_run_name="run-1",
        flow_run_url="",
        state="Crashed",
        correlation_id="",
    )


class TestNotifierFormats:
    def test_slack_heads_a_grouped_crash_with_its_flow_and_deployment(self) -> None:
        http = MagicMock()
        SlackNotifier(webhook_url="https://hooks.slack.com/X", http_post=http).notify(
            _crash_event("daily")
        )

        text = http.call_args.kwargs["json"]["text"]
        assert text.startswith(":x: *market-ads/daily* → `Crashed`")

    def test_sns_titles_a_grouped_crash_with_its_flow_and_deployment(self) -> None:
        client = MagicMock()
        SnsNotifier(topic_arn="arn:aws:sns:eu-west-1:1:t", client=client).notify(
            _crash_event("daily")
        )

        published = client.publish.call_args.kwargs
        assert published["Subject"] == "[Crashed] market-ads/daily"
        assert published["Message"].startswith("market-ads/daily -> Crashed")

    def test_a_classic_event_keeps_its_subject_and_header(self) -> None:
        client = MagicMock()
        SnsNotifier(topic_arn="arn:aws:sns:eu-west-1:1:t", client=client).notify(_crash_event())

        published = client.publish.call_args.kwargs
        assert published["Subject"] == "[Crashed] market-ads"
        assert published["Message"].startswith("market-ads -> Crashed")


class TestBackfillFlow:
    def test_a_backfill_without_deployment_keeps_its_chunk_correlation_ids(
        self, tmp_path: Path, runner: MagicMock
    ) -> None:
        _backfill(tmp_path).fn(**_WINDOW)

        assert _correlation_ids(runner) == ["market-ads-20240101", "market-ads-finalize"]

    def test_a_backfill_deployment_scopes_its_chunk_correlation_ids(
        self, tmp_path: Path, runner: MagicMock
    ) -> None:
        flow = _backfill(tmp_path, deployment="backfill")
        flow.fn(**_WINDOW)

        assert flow.name == "market-ads"
        assert flow.fn.__name__ == "market_ads__backfill"
        assert _correlation_ids(runner) == [
            "market-ads__backfill-20240101",
            "market-ads__backfill-finalize",
        ]


class TestDeployFlow:
    def test_a_flow_without_deployment_registers_as_before(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        flow = _etl(tmp_path)
        _expose(monkeypatch, market_ads=flow)

        registered = _deploy(flow)

        assert registered["name"] == "market-ads"
        assert registered["tags"] == ["market-ads", "ads"]
        assert registered["entrypoint"] == "flows/market_ads.py:market_ads"

    def test_each_deployment_of_one_flow_registers_under_its_own_name(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        daily = _etl(tmp_path, deployment="daily")
        replay = _etl(tmp_path, deployment="replay-model-by-day")
        _expose(monkeypatch, market_ads__daily=daily, market_ads__replay_model_by_day=replay)

        registered = [_deploy(daily), _deploy(replay)]

        assert [r["name"] for r in registered] == ["daily", "replay-model-by-day"]
        assert [r["tags"] for r in registered] == [
            ["market-ads", "deployment:market-ads/daily", "ads"],
            ["market-ads", "deployment:market-ads/replay-model-by-day", "ads"],
        ]
        assert [r["entrypoint"] for r in registered] == [
            "flows/market_ads.py:market_ads__daily",
            "flows/market_ads.py:market_ads__replay_model_by_day",
        ]

    def test_a_trigger_after_a_grouped_deployment_matches_what_it_registers(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        upstream = _etl(tmp_path, deployment="daily")
        downstream_dir = tmp_path / "downstream"
        downstream_dir.mkdir()
        downstream = _etl(
            downstream_dir,
            deployment="replay-model-by-day",
            extra_yaml=f"trigger:\n  after: {_meta(upstream).identity.label}\n",
        )
        _expose(monkeypatch, market_ads__daily=upstream, market_ads__replay_model_by_day=downstream)

        upstream_registered = _deploy(upstream)
        [trigger] = _deploy(downstream)["triggers"]

        assert trigger == DeploymentEventTrigger(
            expect={"prefect.flow-run.Completed"},
            match_related=[
                {"prefect.resource.role": "flow", "prefect.resource.name": upstream.name},
                {
                    "prefect.resource.role": "deployment",
                    "prefect.resource.name": upstream_registered["name"],
                },
            ],
        )

    def test_another_deployment_of_the_same_flow_under_the_attribute_is_refused(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        daily = _etl(tmp_path, deployment="daily")
        _expose(monkeypatch, market_ads__daily=_etl(tmp_path, deployment="replay"))

        with pytest.raises(ValueError, match="'market-ads/daily'.*'market_ads__daily'"):
            deploy_flow(daily, env="production")
