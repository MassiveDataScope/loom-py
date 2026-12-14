"""``lambda.functions``: each function's ``trigger``, one source's keys only."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.job.job import Job
from loom.core.use_case import Input
from loom.serverless.aws.lambda_ import S3Object
from loom.serverless.aws.lambda_.functions import (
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
