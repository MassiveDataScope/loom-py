"""Several Prefect deployments may group under one flow.

A deployment not named after its flow gets its own entrypoint attribute,
run keys and run progress, so a daily run and a replay of the same flow
and day never resume each other's steps. A deployment named after its flow,
or left unnamed, keeps every name it had before deployments could differ.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest
from hypothesis import given
from hypothesis import strategies as st
from prefect.events import DeploymentEventTrigger

from loom.etl._run_attempt import _RunKey
from loom.etl.temp._paths import TempRoot
from loom.prefect import FlowIdentity as RootFlowIdentity
from loom.prefect import deploy_flow, maintenance_flow
from loom.prefect._meta import LOOM_ETL_META_ATTR, ETLFlowMeta, FlowIdentity
from loom.prefect.flow._hooks import make_notification_hooks, pause_schedule_on_failure
from loom.prefect.notify import SlackNotifier
from loom.testing import make
from tests.unit.prefect.doubles import AcmeMaintenance, AcmeMaintenanceParams

_WINDOW = {
    "updated_at_from": datetime(2024, 1, 1, tzinfo=UTC),
    "updated_at_to": datetime(2024, 1, 2, tzinfo=UTC),
}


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
        identity = FlowIdentity.named("orders-ledger", "replay-model-by-day")

        assert identity.key == "orders-ledger__replay-model-by-day"
        assert identity.attribute == "orders_ledger__replay_model_by_day"
        assert identity.attribute.isidentifier()
        assert identity.label == "orders-ledger/replay-model-by-day"
        assert identity.tags == ("orders-ledger", "deployment:orders-ledger/replay-model-by-day")

    def test_the_key_does_not_collide_with_a_classic_dashed_name(self) -> None:
        grouped = FlowIdentity.named("orders-ledger", "daily")

        assert grouped.key != "orders-ledger-daily"

    def test_a_classic_name_keeps_its_double_underscore(self) -> None:
        assert FlowIdentity.named("orders-ledger__daily").key == "orders-ledger__daily"

    @pytest.mark.parametrize(
        ("flow", "deployment"),
        [
            ("a__b", "c"),
            ("a", "b__c"),
            ("a--b", "c"),
            ("a", "b--c"),
            ("orders_ledger", "daily"),
            ("orders-ledger", "-daily"),
            ("orders-ledger", "daily-"),
        ],
    )
    def test_a_grouped_name_that_could_not_be_read_back_from_its_key_is_rejected(
        self, flow: str, deployment: str
    ) -> None:
        with pytest.raises(ValueError, match="joined by single hyphens"):
            FlowIdentity.named(flow, deployment)

    @pytest.mark.parametrize(
        ("flow", "deployment"),
        [("market ads", "daily"), ("market.ads", "daily"), ("orders-ledger", "back fill")],
    )
    def test_a_grouped_name_with_other_characters_is_rejected(
        self, flow: str, deployment: str
    ) -> None:
        with pytest.raises(ValueError, match="joined by single hyphens"):
            FlowIdentity.named(flow, deployment)

    @pytest.mark.parametrize("value", ["42", "eu-north", "a b"], ids=["plain", "dashed", "unsafe"])
    def test_a_classic_name_that_reads_as_a_grouped_key_keeps_its_own_run_key(
        self, value: str
    ) -> None:
        classic = FlowIdentity.named("orders__daily")
        grouped = FlowIdentity.named("orders", "daily")

        assert classic.run_key(value) != grouped.run_key(value)

    def test_a_grouped_flow_yielding_no_identifier_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="not a Python identifier"):
            FlowIdentity.named("2024-close", "daily")

    @pytest.mark.parametrize(
        ("flow", "run_key"),
        [
            pytest.param("orders-ledger", "orders-ledger-20240101t000000", id="plain"),
            pytest.param("café", "caf_-20240101t000000-c0b7bd6ba205", id="digest"),
        ],
    )
    def test_the_run_key_is_the_same_in_every_release(self, flow: str, run_key: str) -> None:
        assert FlowIdentity.named(flow).run_key("20240101t000000") == run_key

    @pytest.mark.parametrize(
        ("one", "other"),
        [
            pytest.param(("Sales", "1"), ("sales", "1"), id="case"),
            pytest.param(("café", "1"), ("cafè", "1"), id="accent"),
            pytest.param(("orders ledger", "1"), ("orders:ledger", "1"), id="symbol"),
            pytest.param(("orders", "a b"), ("orders", "a_b"), id="value"),
            pytest.param(("orders", "eu-north"), ("orders-eu", "north"), id="boundary"),
            pytest.param(("Sales", "1"), ("sales-1", "28024002fa4a"), id="digest"),
            pytest.param(("a" * 300, "1"), ("a" * 300, "2"), id="long"),
        ],
    )
    def test_two_units_of_work_never_share_a_temp_folder(
        self, one: tuple[str, str], other: tuple[str, str]
    ) -> None:
        root = TempRoot("s3://bucket/tmp")
        keys = [FlowIdentity.named(flow).run_key(value) for flow, value in (one, other)]

        assert len({root.run_key(key) for key in keys}) == 2
        assert max(map(len, keys)) <= 255

    @given(
        flow=st.text(st.characters(exclude_categories=("Cs",), exclude_characters="/"), min_size=1),
        value=st.text(st.characters(exclude_categories=("Cs",)), max_size=300),
    )
    def test_every_run_key_keeps_the_rule_of_a_run_key(self, flow: str, value: str) -> None:
        key = FlowIdentity.named(flow).run_key(value)

        assert _RunKey(key) == key

    def test_it_is_exported_from_loom_prefect(self) -> None:
        assert RootFlowIdentity is FlowIdentity

    @pytest.mark.parametrize(
        ("flow", "deployment"),
        [
            ("market/ads", None),
            ("orders-ledger", "daily/replay"),
            ("", None),
            ("orders-ledger", ""),
        ],
    )
    def test_a_name_that_is_empty_or_holds_a_slash_is_rejected(
        self, flow: str, deployment: str | None
    ) -> None:
        with pytest.raises(ValueError, match="non-empty and free of '/'"):
            FlowIdentity.named(flow, deployment)


class TestETLFlow:
    def test_the_prefect_flow_takes_the_flow_name_and_the_body_the_deployment_attribute(
        self, deployment_flows
    ) -> None:
        flow = deployment_flows(deployment="daily")

        assert flow.name == "orders-ledger"
        assert flow.fn.__name__ == "orders_ledger__daily"
        meta = getattr(flow, LOOM_ETL_META_ATTR)
        assert isinstance(meta, ETLFlowMeta)
        assert meta.name == "orders-ledger"
        assert getattr(flow, LOOM_ETL_META_ATTR).identity == FlowIdentity.named(
            "orders-ledger", "daily"
        )

    def test_a_flow_without_deployment_keeps_its_run_key(
        self, tmp_path: Path, deployment_flows, recording_progress
    ) -> None:
        deployment_flows(progress_store=recording_progress).fn(**_WINDOW)

        runs = pl.read_delta(tmp_path / "lineage" / "pipeline_runs")
        assert runs["run_key"].to_list() == ["orders-ledger-20240101t000000"]
        assert recording_progress.loaded == ["orders-ledger-20240101t000000"]

    def test_two_deployments_of_one_flow_and_day_load_different_progress(
        self, tmp_path: Path, deployment_flows, recording_progress
    ) -> None:
        deployment_flows("daily", recording_progress).fn(**_WINDOW)
        deployment_flows("replay-model-by-day", recording_progress).fn(**_WINDOW)

        runs = pl.read_delta(tmp_path / "lineage" / "pipeline_runs")
        assert recording_progress.loaded == [
            "orders-ledger__daily-20240101t000000",
            "orders-ledger__replay-model-by-day-20240101t000000",
        ]
        assert sorted(runs["run_key"].to_list()) == sorted(recording_progress.loaded)
        assert runs["run_id"].n_unique() == 2


class TestBuildRejectsMalformedNames:
    @pytest.mark.parametrize("deployment", ["back fill", "daily__x", "daily.x"])
    def test_an_etl_flow_with_a_malformed_deployment_fails_at_build(
        self, deployment_flows, deployment: str
    ) -> None:
        with pytest.raises(ValueError, match="joined by single hyphens"):
            deployment_flows(deployment=deployment)


class TestMaintenanceFlow:
    def test_a_maintenance_deployment_groups_under_its_flow(self, write_yaml) -> None:
        flow = maintenance_flow(
            name="orders-ledger",
            deployment="vacuum",
            step=AcmeMaintenance,
            params_type=AcmeMaintenanceParams,
            config_path=str(write_yaml("maintenance.yaml", "params: {}")),
            source_file=__file__,
        )

        assert flow.name == "orders-ledger"
        assert flow.fn.__name__ == "orders_ledger__vacuum"
        assert getattr(flow, LOOM_ETL_META_ATTR).identity == make(
            FlowIdentity, flow="orders-ledger", deployment="vacuum"
        )


class TestNotifications:
    def test_a_crashed_run_notifies_without_pausing_the_schedules(
        self, deployment_flows, slack_requests, notification_run
    ) -> None:
        flow = deployment_flows(
            extra_yaml=(
                "notifications:\n  - kind: slack\n    webhook_url: https://hooks.slack.com/X\n"
            )
        )

        (crash_hook,) = flow.on_crashed_hooks
        crash_hook(flow, notification_run, SimpleNamespace(message="killed"))

        [payload] = slack_requests
        assert payload["text"].startswith(":x: *orders-ledger* → `Crashed`")
        assert pause_schedule_on_failure not in flow.on_crashed_hooks
        assert pause_schedule_on_failure in flow.on_failure_hooks

    @pytest.mark.parametrize(
        ("deployment", "expected"),
        [
            ("daily", ("orders-ledger", "daily", "orders-ledger/daily")),
            (None, ("orders-ledger", None, "orders-ledger")),
        ],
        ids=["grouped-deployment", "classic-flow"],
    )
    def test_the_completion_hook_captures_the_deployment_identity(
        self, deployment, expected, notification_run, recording_notifier
    ) -> None:
        _, (on_completion,), _ = make_notification_hooks(
            FlowIdentity.named("orders-ledger", deployment), [recording_notifier]
        )

        on_completion(None, notification_run, None)

        [event] = recording_notifier.events
        assert (event.flow_name, event.deployment, event.label) == expected


class TestNotifierFormats:
    def test_slack_heads_a_grouped_crash_with_its_flow_and_deployment(
        self, slack_requests, notification_event
    ) -> None:
        notifier = SlackNotifier(webhook_url="https://hooks.slack.com/X")
        notifier.notify(
            notification_event(
                state="Crashed",
                flow_name="orders-ledger",
                deployment="daily",
                label="orders-ledger/daily",
            )
        )

        [payload] = slack_requests
        assert payload["text"].startswith(":x: *orders-ledger/daily* → `Crashed`")


class TestBackfillFlow:
    @pytest.mark.parametrize(
        ("deployment", "attribute", "expected"),
        [
            (None, "orders_ledger", ["orders-ledger-20240101", "orders-ledger-finalize"]),
            (
                "backfill",
                "orders_ledger__backfill",
                ["orders-ledger__backfill-20240101", "orders-ledger__backfill-finalize"],
            ),
        ],
        ids=["classic-backfill", "grouped-backfill"],
    )
    def test_backfill_scopes_the_chunks_and_finalize(
        self, deployment_backfills, recording_progress, tmp_path, deployment, attribute, expected
    ) -> None:
        flow = deployment_backfills(deployment)
        flow.fn(**_WINDOW)

        assert flow.name == "orders-ledger"
        assert flow.fn.__name__ == attribute
        assert list(recording_progress.stored) == expected
        runs = pl.read_delta(tmp_path / "lineage" / "pipeline_runs")
        assert sorted(runs["run_key"].to_list()) == sorted(expected)


class TestDeployFlow:
    def test_a_flow_without_deployment_registers_as_before(
        self, deployment_flows, deployment_modules, deploy_recorded
    ) -> None:
        flow = deployment_flows()
        deployment_modules.orders_ledger = flow

        registered = deploy_recorded(flow)

        assert registered["name"] == "orders-ledger"
        assert registered["tags"] == ["orders-ledger", "ads"]
        assert registered["entrypoint"] == "flows/orders_ledger.py:orders_ledger"

    def test_each_deployment_of_one_flow_registers_under_its_own_name(
        self, deployment_flows, deployment_modules, deploy_recorded
    ) -> None:
        daily = deployment_flows(deployment="daily")
        replay = deployment_flows(deployment="replay-model-by-day")
        deployment_modules.orders_ledger__daily = daily
        deployment_modules.orders_ledger__replay_model_by_day = replay

        registered = [deploy_recorded(daily), deploy_recorded(replay)]

        assert [r["name"] for r in registered] == ["daily", "replay-model-by-day"]
        assert [r["tags"] for r in registered] == [
            ["orders-ledger", "deployment:orders-ledger/daily", "ads"],
            ["orders-ledger", "deployment:orders-ledger/replay-model-by-day", "ads"],
        ]
        assert [r["entrypoint"] for r in registered] == [
            "flows/orders_ledger.py:orders_ledger__daily",
            "flows/orders_ledger.py:orders_ledger__replay_model_by_day",
        ]

    def test_a_trigger_after_a_grouped_deployment_matches_what_it_registers(
        self, deployment_flows, deployment_modules, deploy_recorded
    ) -> None:
        upstream = deployment_flows(deployment="daily")
        downstream = deployment_flows(
            deployment="replay-model-by-day",
            extra_yaml="trigger:\n  after: orders-ledger/daily\n",
        )
        deployment_modules.orders_ledger__daily = upstream
        deployment_modules.orders_ledger__replay_model_by_day = downstream

        upstream_registered = deploy_recorded(upstream)
        [trigger] = deploy_recorded(downstream)["triggers"]

        assert upstream_registered["name"] == "daily"

        assert trigger == make(
            DeploymentEventTrigger,
            expect={"prefect.flow-run.Completed"},
            match_related=[
                {"prefect.resource.role": "flow", "prefect.resource.name": "orders-ledger"},
                {
                    "prefect.resource.role": "deployment",
                    "prefect.resource.name": "daily",
                },
            ],
        )

    def test_another_deployment_of_the_same_flow_under_the_attribute_is_refused(
        self, deployment_flows, deployment_modules, deploy_recorded
    ) -> None:
        daily = deployment_flows(deployment="daily")
        deployment_modules.orders_ledger__daily = deployment_flows(deployment="replay")

        with pytest.raises(ValueError, match="'orders-ledger/daily'.*'orders_ledger__daily'"):
            deploy_flow(daily, env="local")
