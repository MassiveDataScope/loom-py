"""``lambda.functions``: each function's ``trigger``, one source's keys only."""

from __future__ import annotations

from contextlib import AbstractContextManager, nullcontext
from typing import Any

import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.job.job import Job
from loom.core.use_case import Input
from loom.jobs.aws.queue import QueueConfig
from loom.serverless.aws.lambda_ import S3Object
from loom.serverless.aws.lambda_.functions import (
    Architecture,
    EventTrigger,
    JobsTrigger,
    LambdaConfig,
    LambdaFunction,
    TriggerIdentity,
)
from loom.serverless.aws.lambda_.trigger_jobs import TriggerJobs
from loom.testing import make

pytestmark = pytest.mark.timeout(5)


_SYSTEM = TriggerIdentity(subject="svc:test")
_HTTP = {"source": "http", "interfaces": ["ItemInterface"]}
_EVENT = {"source": "s3", "job": "J", "identity": {"subject": "svc:test"}}
_SETTINGS = ("memory_mb", "timeout_s", "architecture", "ephemeral_storage_mb", "log_retention_days")
_QUEUE_URL = "https://sqs.eu-west-1.amazonaws.com/123456789012/orders"


class _Arrived(S3Object, frozen=True, kw_only=True):
    """An s3 job's input, extending the object loom decodes."""


class _Import(Job[None]):
    async def execute(self, found: _Arrived = Input(), attempt: int = 1) -> None:
        return None


class _NoInput(Job[None]):
    async def execute(self, attempt: int = 1) -> None:
        return None


class _Required(Job[None]):
    async def execute(self, tenant: str, found: _Arrived = Input()) -> None:
        return None


class TestFunctionDeclarations:
    @staticmethod
    def _declared(trigger: dict[str, Any]) -> LambdaFunction:
        config = ConfigContext.from_dict(
            {"lambda": {"functions": {"worker": {"trigger": trigger}}}}
        )
        return LambdaConfig.declared_in(config).functions["worker"]

    @staticmethod
    def _jobs(**knobs: Any) -> dict[str, Any]:
        return {"source": "jobs", "queue": {"name": "orders", **knobs}}

    def test_a_jobs_function_declares_its_event_source_mapping(self) -> None:
        knobs = {
            "batch_size": 10000,
            "batching_window_s": 300,
            "max_concurrency": 1000,
        }
        function = self._declared(self._jobs(**knobs))

        assert isinstance(function.trigger, JobsTrigger)
        assert function.trigger.queue is not None
        assert function.trigger.queue.name == "orders"
        assert {key: getattr(function.trigger.queue, key) for key in knobs} == knobs

    @pytest.mark.parametrize("value", [True, False])
    def test_batch_item_failures_are_not_a_setting_of_the_mapping(self, value: bool) -> None:
        document = self._jobs(batching_window_s=1, report_batch_item_failures=value)

        with pytest.raises(ConfigError, match="unknown field `report_batch_item_failures`"):
            self._declared(document)

    def test_a_jobs_function_without_a_queue_block_is_refused_naming_the_function(self) -> None:
        with pytest.raises(
            ConfigError, match=r"lambda\.functions\.worker\.trigger: a jobs function must declare"
        ):
            self._declared({"source": "jobs"})

    def test_a_queue_block_without_a_name_is_refused(self) -> None:
        with pytest.raises(
            ConfigError, match=r"missing required field `name` - at `.*trigger\.queue`"
        ):
            self._declared({"source": "jobs", "queue": {"batch_size": 5}})

    @pytest.mark.parametrize(
        ("knob", "value"),
        [
            ("batch_size", 0),
            ("batch_size", 10001),
            ("batching_window_s", -1),
            ("batching_window_s", 301),
            ("max_concurrency", 1),
            ("max_concurrency", 1001),
        ],
    )
    def test_an_out_of_range_setting_is_refused(self, knob: str, value: object) -> None:
        document = self._jobs(**{"batching_window_s": 1, knob: value})

        with pytest.raises(ConfigError, match=knob):
            self._declared(document)

    @pytest.mark.parametrize(
        ("knob", "value"),
        [
            ("queue", {"name": "orders"}),
            ("batch_size", 2),
            ("batching_window_s", 0),
            ("max_concurrency", 2),
        ],
    )
    def test_an_http_function_takes_no_queue_or_batching_setting(
        self, knob: str, value: object
    ) -> None:
        trigger = {"source": "http", "interfaces": ["ItemInterface"], knob: value}
        with pytest.raises(ConfigError, match=f"unknown field `{knob}`"):
            self._declared(trigger)

    @pytest.mark.parametrize(("window", "refused"), [(None, True), (0, True), (1, False)])
    def test_a_batch_over_ten_needs_a_batching_window(
        self, window: int | None, refused: bool
    ) -> None:
        trigger = self._jobs(batch_size=11, batching_window_s=window)
        if refused:
            with pytest.raises(ConfigError, match="needs batching_window_s >= 1"):
                self._declared(trigger)
        else:
            declared = self._declared(trigger).trigger
            assert isinstance(declared, JobsTrigger)
            assert declared.queue is not None
            assert declared.queue.batch_size == 11

    @pytest.mark.parametrize("source", ["eventbridge", "s3", "sns", "schedule"])
    def test_an_event_trigger_declares_its_job_and_identity(self, source: str) -> None:
        identity = {
            "subject": "svc:invoices",
            "roles": ["importer"],
            "attributes": {"tenant": "acme"},
        }

        trigger = self._declared(
            {"source": source, "job": "ImportInvoice", "identity": identity}
        ).trigger

        assert isinstance(trigger, EventTrigger)
        assert (trigger.job, trigger.via, trigger.is_queued) == ("ImportInvoice", None, False)
        assert trigger.identity is not None
        assert (trigger.identity.subject, trigger.identity.roles) == ("svc:invoices", ("importer",))
        assert trigger.identity.attributes == {"tenant": "acme"}

    def test_the_form_before_trigger_is_refused(self) -> None:
        config = ConfigContext.from_dict({"lambda": {"functions": {"worker": {"sqs": True}}}})

        with pytest.raises(
            ConfigError, match=r"unknown field `sqs` - at `\$\.functions\[\.\.\.\]`"
        ):
            LambdaConfig.declared_in(config)

    def test_a_function_with_a_trigger_alone_leaves_every_setting_to_the_deployment(
        self,
    ) -> None:
        function = self._declared(self._jobs())

        assert [getattr(function, key) for key in _SETTINGS] == [None] * len(_SETTINGS)

    @pytest.mark.parametrize("trigger", [_HTTP, _EVENT], ids=["http", "event"])
    def test_an_undeclared_setting_takes_the_default_and_a_declared_one_wins(
        self, trigger: dict[str, Any]
    ) -> None:
        defaults = {"memory_mb": 512, "timeout_s": 60, "architecture": "arm64"}
        declared = {"memory_mb": 1024, "log_retention_days": 30, "trigger": trigger}
        config = ConfigContext.from_dict(
            {"lambda": {"defaults": defaults, "functions": {"worker": declared}}}
        )

        function = LambdaConfig.declared_in(config).functions["worker"]

        assert [getattr(function, key) for key in _SETTINGS] == [
            1024,
            60,
            Architecture.ARM64,
            None,
            30,
        ]

    @pytest.mark.parametrize(
        ("key", "value"),
        [
            pytest.param("memory_mb", 127, id="memory-low"),
            pytest.param("memory_mb", 10241, id="memory-high"),
            pytest.param("timeout_s", 0, id="timeout-low"),
            pytest.param("timeout_s", 1801, id="timeout-high"),
            pytest.param("architecture", "riscv", id="architecture"),
            pytest.param("ephemeral_storage_mb", 511, id="storage-low"),
            pytest.param("ephemeral_storage_mb", 10241, id="storage-high"),
            pytest.param("log_retention_days", 2, id="log-retention"),
        ],
    )
    @pytest.mark.parametrize("section", ["functions", "defaults"])
    def test_a_setting_aws_refuses_is_refused_naming_it(
        self, section: str, key: str, value: object
    ) -> None:
        written: dict[str, Any] = {"functions": {"worker": {"trigger": _HTTP}}}
        if section == "defaults":
            written["defaults"] = {key: value}
        else:
            written["functions"]["worker"][key] = value

        with pytest.raises(ConfigError, match=key):
            LambdaConfig.declared_in(ConfigContext.from_dict({"lambda": written}))

    def test_two_functions_consuming_one_queue_are_refused(self) -> None:
        functions = {
            "worker": {"trigger": {"source": "jobs", "queue": {"name": "jobs"}}},
            "alerts": {
                "trigger": {
                    "source": "sns",
                    "identity": {"subject": "svc:test"},
                    "queue": {"name": "jobs"},
                    "job": "J",
                }
            },
        }
        config = ConfigContext.from_dict({"lambda": {"functions": functions}})

        with pytest.raises(
            ConfigError, match=r"queue 'jobs' is served by both .*worker and .*alerts"
        ):
            LambdaConfig.declared_in(config)

    @pytest.mark.parametrize(
        ("trigger", "message"),
        [
            pytest.param(
                {
                    "source": "eventbridge",
                    "identity": {"subject": "svc:test"},
                    "job": "J",
                    "interfaces": ["X"],
                },
                "unknown field `interfaces`",
                id="http-key-on-eventbridge",
            ),
            pytest.param(
                {"source": "jobs", "job": "J"}, "unknown field `job`", id="event-key-on-jobs"
            ),
            pytest.param(
                {"source": "s3", "identity": {"subject": "svc:test"}, "job": "J", "batch_size": 10},
                "unknown field `batch_size`",
                id="batching-on-direct",
            ),
            pytest.param(
                {
                    "source": "s3",
                    "identity": {"subject": "svc:test"},
                    "job": "J",
                    "via": "sqs",
                    "queue": {"name": "jobs"},
                },
                "unknown field `via`",
                id="via-sqs",
            ),
            pytest.param(
                {
                    "source": "sns",
                    "identity": {"subject": "svc:test"},
                    "job": "J",
                    "queue": {"name": "jobs"},
                    "maximum_retry_attempts": 1,
                },
                r"trigger\.maximum_retry_attempts applies to a direct trigger only",
                id="retries-on-queued",
            ),
            pytest.param(
                {
                    "source": "sns",
                    "identity": {"subject": "svc:test"},
                    "job": "J",
                    "queue": {"name": "jobs", "job": "J"},
                },
                "unknown field `job`",
                id="event-key-in-queue-block",
            ),
            pytest.param(
                {
                    "source": "schedule",
                    "identity": {"subject": "svc:test"},
                    "job": "J",
                    "maximum_retry_attempts": 3,
                },
                "maximum_retry_attempts",
                id="retries-over-two",
            ),
            pytest.param({"source": "kinesis", "job": "J"}, "kinesis", id="unknown-source"),
            pytest.param({"source": "eventbridge"}, "missing required field `job`", id="no-job"),
            pytest.param(
                {"source": "eventbridge", "job": "J", "identity": {"roles": ["admin"]}},
                "missing required field `subject`",
                id="identity-without-subject",
            ),
        ],
    )
    def test_a_trigger_accepts_only_its_own_keys(
        self, trigger: dict[str, Any], message: str
    ) -> None:
        with pytest.raises(ConfigError, match=message):
            self._declared(trigger)

    @pytest.mark.parametrize(
        "trigger",
        [
            {"job": "${oc.env:JOB}"},
            {"job": "J", "identity": {"subject": "${ssm:/subject}"}},
            {"job": "J", "identity": {"subject": "s", "roles": ["${oc.env:ROLE}"]}},
            {"job": "J", "identity": {"subject": "s", "attributes": {"tenant": "${oc.env:T}"}}},
        ],
        ids=["job", "subject", "role", "attribute"],
    )
    def test_a_trigger_job_and_identity_are_literal(self, trigger: dict[str, Any]) -> None:
        with pytest.raises(ConfigError, match="written as values, not placeholders"):
            self._declared(
                {"source": "eventbridge", "identity": {"subject": "svc:test"}, **trigger}
            )

    def test_a_trigger_job_with_an_input_and_no_required_parameter_is_accepted(self) -> None:
        jobs = make(TriggerJobs, by_name={"_NoInput": _NoInput, "_Import": _Import})
        trigger = make(EventTrigger, job="_Import", identity=_SYSTEM)
        assert jobs.job_of("worker", trigger) is _Import

    @pytest.mark.parametrize(
        ("job", "jobs", "message"),
        [
            ("_Missing", [_Import], "'_Missing', which is no discovered Job"),
            ("_NoInput", [_NoInput], "_NoInput.execute declares no Input"),
            ("_Required", [_Required], "_Required.execute requires tenant"),
        ],
        ids=["undiscovered", "no-input", "required-parameter"],
    )
    def test_a_trigger_job_an_event_cannot_run_is_refused(
        self, job: str, jobs: list[type[Job[Any]]], message: str
    ) -> None:
        trigger = make(EventTrigger, job=job, identity=_SYSTEM)
        discovered = make(TriggerJobs, by_name={cls.__name__: cls for cls in jobs})

        with pytest.raises(ConfigError, match=message):
            discovered.job_of("worker", trigger)


class TestConsumedQueues:
    batch_error = r"worker\.trigger\.queue\.batch_size .*FIFO"

    @staticmethod
    def _consumed(
        queue: dict[str, Any], *, timeout_s: int | None = 60, **mapping: Any
    ) -> QueueConfig:
        function = {
            "timeout_s": timeout_s,
            "trigger": {"source": "jobs", "queue": {"name": "orders", **mapping}},
        }
        config = ConfigContext.from_dict(
            {
                "lambda": {"functions": {"worker": function}},
                "sqs": {"queues": {"orders": {"url": _QUEUE_URL, **queue}}},
            }
        )
        declared = LambdaConfig.declared_in(config)
        return declared.consumed_queues(QueueConfig.declared_in(config))["orders"]

    @pytest.mark.parametrize(("window", "visibility"), [(None, 360), (20, 380)])
    def test_an_undeclared_visibility_is_six_timeouts_plus_the_batching_window(
        self, window: int | None, visibility: int
    ) -> None:
        queue = self._consumed({}, batching_window_s=window)

        assert queue.visibility_timeout_s == visibility

    def test_a_declared_visibility_from_the_timeout_up_is_kept(self) -> None:
        queue = self._consumed({"visibility_timeout_s": 60})

        assert queue.visibility_timeout_s == 60

    def test_a_visibility_under_the_timeout_is_refused_naming_queue_function_and_values(
        self,
    ) -> None:
        with pytest.raises(
            ConfigError,
            match=r"sqs\.queues\.orders\.visibility_timeout_s \(59\) is under "
            r"lambda\.functions\.worker\.timeout_s \(60\): Lambda refuses the event source "
            r"mapping\. Remove it from sqs\.queues\.orders or sqs\.queue_defaults to derive "
            r"6 x timeout_s \+ batching_window_s \(360\)",
        ):
            self._consumed({"visibility_timeout_s": 59})

    def test_without_a_timeout_nothing_is_derived(self) -> None:
        queue = self._consumed({}, timeout_s=None)

        assert queue.visibility_timeout_s is None

    def test_a_queue_no_function_consumes_is_kept_as_written(self) -> None:
        function = {"timeout_s": 60, "trigger": {"source": "jobs", "queue": {"name": "orders"}}}
        config = ConfigContext.from_dict({"lambda": {"functions": {"worker": function}}})
        mail = make(QueueConfig, url=_QUEUE_URL)

        queues = LambdaConfig.declared_in(config).consumed_queues(
            {"mail": mail, "orders": make(QueueConfig, url=_QUEUE_URL)}
        )

        assert (queues["mail"], queues["orders"].visibility_timeout_s) == (mail, 360)

    def test_a_missing_queue_is_refused_naming_the_declared_keys(self) -> None:
        function = {"trigger": {"source": "jobs", "queue": {"name": "orders"}}}
        config = ConfigContext.from_dict({"lambda": {"functions": {"worker": function}}})
        declared = LambdaConfig.declared_in(config)

        with pytest.raises(
            ConfigError,
            match=r"lambda\.functions\.worker\.trigger\.queue\.name must name the queue "
            r"it consumes, a key of sqs\.queues \(declared: mail\)",
        ):
            declared.consumed_queues({"mail": make(QueueConfig, url=_QUEUE_URL)})

    @pytest.mark.parametrize(
        ("url", "mapping", "timeout_s", "outcome"),
        [
            (
                "orders.fifo",
                {"batch_size": 11, "batching_window_s": 1},
                60,
                pytest.raises(ConfigError, match=batch_error),
            ),
            (
                "orders.fifo",
                {"batching_window_s": 1},
                60,
                pytest.raises(
                    ConfigError,
                    match=r"lambda\.functions\.worker\.trigger\.queue\.batching_window_s "
                    r"does not apply to FIFO queue 'orders'",
                ),
            ),
            (
                "orders.fifo",
                {"batch_size": 11},
                60,
                pytest.raises(ConfigError, match=batch_error),
            ),
            ("orders.fifo", {"batching_window_s": 0}, 60, nullcontext()),
            ("orders.fifo", {"batch_size": 10}, 60, nullcontext()),
            ("orders", {"batch_size": 11, "batching_window_s": 1}, 60, nullcontext()),
            (
                "orders.fifo",
                {"batch_size": 11, "batching_window_s": 1},
                None,
                pytest.raises(ConfigError, match=batch_error),
            ),
        ],
        ids=[
            "fifo-batch-11",
            "fifo-window-1",
            "fifo-batch-11-without-window",
            "fifo-window-0",
            "fifo-batch-10",
            "standard-batch-11-window-1",
            "fifo-without-timeout-batch-11",
        ],
    )
    def test_mapping_limits_depend_on_the_queue_type(
        self,
        url: str,
        mapping: dict[str, int],
        timeout_s: int | None,
        outcome: AbstractContextManager[Any],
    ) -> None:
        queue_url = f"https://sqs.eu-west-1.amazonaws.com/123456789012/{url}"
        with outcome:
            self._consumed({"url": queue_url}, timeout_s=timeout_s, **mapping)
