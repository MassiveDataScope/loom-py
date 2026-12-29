"""``services``: each service's runtime, trigger and stores, and what they refuse."""

from __future__ import annotations

from contextlib import AbstractContextManager, nullcontext
from typing import Any

import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.job.job import Job
from loom.core.use_case import Input
from loom.jobs.aws.queue import QueueConfig
from loom.serverless.aws.lambda_ import S3Object
from loom.serverless.aws.lambda_.services import (
    Architecture,
    EventTrigger,
    Exposure,
    HttpTrigger,
    JobsTrigger,
    Service,
    ServicesConfig,
    TriggerIdentity,
)
from loom.serverless.aws.lambda_.trigger_jobs import TriggerJobs
from loom.testing import make
from tests.helpers.lambda_services import lambda_service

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


class TestServiceDeclarations:
    @staticmethod
    def _declared(trigger: dict[str, Any]) -> Service:
        config = ConfigContext.from_dict({"services": {"worker": lambda_service(trigger)}})
        return ServicesConfig.declared_in(config).services["worker"]

    @staticmethod
    def _jobs(**knobs: Any) -> dict[str, Any]:
        return {"source": "jobs", "queue": {"name": "orders", **knobs}}

    def test_an_http_service_that_serves_nothing_is_refused(self) -> None:
        with pytest.raises(ConfigError, match="must list 'interfaces', set 'login: true'"):
            self._declared({"source": "http"})

    def test_two_services_cannot_serve_the_login(self) -> None:
        login = lambda_service({"source": "http", "login": True})
        config = ConfigContext.from_dict({"services": {"one": login, "two": login}})

        with pytest.raises(ConfigError, match="the login is served by both"):
            ServicesConfig.declared_in(config)

    def test_a_jobs_service_declares_its_event_source_mapping(self) -> None:
        knobs = {
            "batch_size": 10000,
            "batching_window_s": 300,
            "max_concurrency": 1000,
        }
        service = self._declared(self._jobs(**knobs))

        assert isinstance(service.trigger, JobsTrigger)
        assert service.trigger.queue is not None
        assert service.trigger.queue.name == "orders"
        assert {key: getattr(service.trigger.queue, key) for key in knobs} == knobs

    @pytest.mark.parametrize("value", [True, False])
    def test_batch_item_failures_are_not_a_setting_of_the_mapping(self, value: bool) -> None:
        document = self._jobs(batching_window_s=1, report_batch_item_failures=value)

        with pytest.raises(ConfigError, match="unknown field `report_batch_item_failures`"):
            self._declared(document)

    def test_a_jobs_service_without_a_queue_block_is_refused_naming_the_service(self) -> None:
        with pytest.raises(
            ConfigError, match=r"services\.worker\.trigger: a jobs service must declare"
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
    def test_an_http_service_takes_no_queue_or_batching_setting(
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
        config = ConfigContext.from_dict({"services": {"worker": {"sqs": True}}})

        with pytest.raises(ConfigError, match=r"'services\.worker' .*unknown field `sqs`"):
            ServicesConfig.declared_in(config)

    def test_a_service_naming_only_its_kind_of_runtime_leaves_every_setting_to_the_deployment(
        self,
    ) -> None:
        service = self._declared(self._jobs())

        assert [getattr(service.runtime, key) for key in _SETTINGS] == [None] * len(_SETTINGS)

    @pytest.mark.parametrize("trigger", [_HTTP, _EVENT], ids=["http", "event"])
    def test_an_undeclared_setting_takes_the_default_and_a_declared_one_wins(
        self, trigger: dict[str, Any]
    ) -> None:
        defaults = {"memory_mb": 512, "timeout_s": 60, "architecture": "arm64"}
        declared = lambda_service(trigger, memory_mb=1024, log_retention_days=30)
        config = ConfigContext.from_dict(
            {"services": {"defaults": {"lambda": defaults}, "worker": declared}}
        )

        service = ServicesConfig.declared_in(config).services["worker"]

        assert [getattr(service.runtime, key) for key in _SETTINGS] == [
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
    @pytest.mark.parametrize("section", ["runtime", "defaults"])
    def test_a_setting_aws_refuses_is_refused_naming_it(
        self, section: str, key: str, value: object
    ) -> None:
        written: dict[str, Any] = {"worker": lambda_service(_HTTP)}
        if section == "defaults":
            written["defaults"] = {"lambda": {key: value}}
        else:
            written["worker"]["runtime"][key] = value

        with pytest.raises(ConfigError, match=key):
            ServicesConfig.declared_in(ConfigContext.from_dict({"services": written}))

    def test_two_services_consuming_one_queue_are_refused(self) -> None:
        services = {
            "worker": lambda_service({"source": "jobs", "queue": {"name": "jobs"}}),
            "alerts": lambda_service(
                {
                    "source": "sns",
                    "identity": {"subject": "svc:test"},
                    "queue": {"name": "jobs"},
                    "job": "J",
                }
            ),
        }
        config = ConfigContext.from_dict({"services": services})

        with pytest.raises(
            ConfigError, match=r"queue 'jobs' is served by both .*worker and .*alerts"
        ):
            ServicesConfig.declared_in(config)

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
            {"job": "J", "identity": {"subject": "${secrets:subject}"}},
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


class TestServiceRuntimes:
    @staticmethod
    def _declared_in(services: object) -> ServicesConfig:
        return ServicesConfig.declared_in(ConfigContext.from_dict({"services": services}))

    @pytest.mark.parametrize("kind", ["container", None, "${oc.env:KIND}"])
    def test_a_kind_of_runtime_other_than_lambda_is_refused_naming_the_only_one(
        self, kind: str | None
    ) -> None:
        service = {"runtime": {"kind": kind}, "trigger": _HTTP}

        with pytest.raises(
            ConfigError,
            match=r"services\.worker\.runtime\.kind must be lambda, the only kind of runtime",
        ):
            self._declared_in({"worker": service})

    def test_a_runtime_without_a_kind_is_refused(self) -> None:
        with pytest.raises(ConfigError, match=r"services\.worker\.runtime\.kind must be lambda"):
            self._declared_in({"worker": {"runtime": {"memory_mb": 512}, "trigger": _HTTP}})

    @pytest.mark.parametrize("missing", ["runtime", "trigger"])
    def test_a_service_without_its_runtime_or_trigger_is_refused(self, missing: str) -> None:
        service = lambda_service(_HTTP)
        del service[missing]

        with pytest.raises(
            ConfigError, match=rf"'services\.worker' .*missing required field `{missing}`"
        ):
            self._declared_in({"worker": service})

    @pytest.mark.parametrize("services", [["worker"], {"worker": None}, {"worker": "lambda"}])
    def test_a_section_that_maps_no_name_to_a_service_is_refused(self, services: object) -> None:
        with pytest.raises(ConfigError, match=r"'services' failed validation"):
            self._declared_in(services)

    def test_the_handler_belongs_to_the_application_and_no_service_takes_one(self) -> None:
        service = lambda_service(_HTTP, handler="entry.other")

        with pytest.raises(ConfigError, match=r"'services\.worker' .*unknown field `handler`"):
            self._declared_in({"worker": service})

    @pytest.mark.parametrize("key", ["runtime", "trigger"])
    def test_a_service_called_defaults_is_refused_as_a_reserved_name(self, key: str) -> None:
        service = lambda_service(_HTTP)

        with pytest.raises(ConfigError, match=r"services\.defaults is reserved"):
            self._declared_in({"defaults": {key: service[key]}})

    @pytest.mark.parametrize("name", ["acme-api", "admin.api", "función", "1st"])
    def test_a_service_named_by_no_identifier_is_refused(self, name: str) -> None:
        service = lambda_service(_HTTP)

        with pytest.raises(ConfigError, match="must be named by a Python identifier"):
            self._declared_in({name: service})

    def test_a_service_called_as_the_fastapi_entry_is_refused(self) -> None:
        service = lambda_service(_HTTP)

        with pytest.raises(ConfigError, match=r"services\.fastapi is reserved"):
            self._declared_in({"fastapi": service})

    @pytest.mark.parametrize("key", ["container", "memory_mb", "stores"])
    def test_the_defaults_take_only_kinds_of_runtime(self, key: str) -> None:
        with pytest.raises(
            ConfigError, match=rf"a key of services\.defaults must be lambda, .* not '{key}'"
        ):
            self._declared_in({"defaults": {key: {}}})

    def test_the_defaults_are_no_service(self) -> None:
        declared = self._declared_in(
            {"defaults": {"lambda": {"timeout_s": 60}}, "worker": lambda_service(_HTTP)}
        )

        assert list(declared.deployed_services()) == ["worker"]


class TestExposure:
    @staticmethod
    def _trigger(**declared: str) -> HttpTrigger:
        service = lambda_service({**_HTTP, **declared})
        config = ConfigContext.from_dict({"services": {"api": service}})
        trigger = ServicesConfig.declared_in(config).services["api"].trigger
        assert isinstance(trigger, HttpTrigger)
        return trigger

    def test_an_http_service_is_private_unless_it_says_otherwise(self) -> None:
        assert self._trigger().exposure is Exposure.PRIVATE
        assert self._trigger(exposure="internet").exposure is Exposure.INTERNET

    def test_an_unknown_exposure_is_refused(self) -> None:
        with pytest.raises(ConfigError, match=r"Invalid enum value 'public' .*exposure"):
            self._trigger(exposure="public")


class TestStores:
    @staticmethod
    def _stores(*stores: str, section: object) -> tuple[str, ...]:
        service = {**lambda_service(_HTTP), "stores": list(stores)}
        config = ConfigContext.from_dict({"services": {"api": service}, "stores": section})
        return ServicesConfig.declared_in(config).services["api"].stores

    def test_a_service_lists_keys_of_the_stores_section(self) -> None:
        section = {"default": {}, "carts": {}, "settings": {}}

        assert self._stores("default", "carts", section=section) == ("default", "carts")

    def test_a_service_lists_no_store_by_default(self) -> None:
        config = ConfigContext.from_dict({"services": {"api": lambda_service(_HTTP)}})

        assert ServicesConfig.declared_in(config).services["api"].stores == ()

    @pytest.mark.parametrize(
        ("stores", "section", "message"),
        [
            (
                ("carts",),
                {"default": {}, "settings": {}},
                r"names 'carts', which is no key of stores \(declared: default\)",
            ),
            (("default",), None, r"names 'default', .* \(declared: none\)"),
            (("default", "default"), {"default": {}}, "names 'default' more than once"),
            (("settings",), {"default": {}, "settings": {}}, "'settings' is reserved"),
            (("${oc.env:STORE}",), {"default": {}}, "is not a store key"),
        ],
        ids=["undeclared", "no-stores-section", "duplicate", "settings", "placeholder"],
    )
    def test_a_store_that_is_no_key_of_the_section_is_refused(
        self, stores: tuple[str, ...], section: object, message: str
    ) -> None:
        with pytest.raises(ConfigError, match=rf"services\.api\.stores .*{message}"):
            self._stores(*stores, section=section)


class TestConsumedQueues:
    batch_error = r"worker\.trigger\.queue\.batch_size .*FIFO"

    @staticmethod
    def _consumed(
        queue: dict[str, Any], *, timeout_s: int | None = 60, **mapping: Any
    ) -> QueueConfig:
        service = lambda_service(
            {"source": "jobs", "queue": {"name": "orders", **mapping}}, timeout_s=timeout_s
        )
        config = ConfigContext.from_dict(
            {
                "services": {"worker": service},
                "sqs": {"queues": {"orders": {"url": _QUEUE_URL, **queue}}},
            }
        )
        declared = ServicesConfig.declared_in(config)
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

    def test_a_visibility_under_the_timeout_is_refused_naming_queue_service_and_values(
        self,
    ) -> None:
        with pytest.raises(
            ConfigError,
            match=r"sqs\.queues\.orders\.visibility_timeout_s \(59\) is under "
            r"services\.worker\.runtime\.timeout_s \(60\): Lambda refuses the event source "
            r"mapping\. Remove it from sqs\.queues\.orders or sqs\.queue_defaults to derive "
            r"6 x timeout_s \+ batching_window_s \(360\)",
        ):
            self._consumed({"visibility_timeout_s": 59})

    def test_without_a_timeout_nothing_is_derived(self) -> None:
        queue = self._consumed({}, timeout_s=None)

        assert queue.visibility_timeout_s is None

    def test_a_queue_no_service_consumes_is_kept_as_written(self) -> None:
        service = lambda_service({"source": "jobs", "queue": {"name": "orders"}}, timeout_s=60)
        config = ConfigContext.from_dict({"services": {"worker": service}})
        mail = make(QueueConfig, url=_QUEUE_URL)

        queues = ServicesConfig.declared_in(config).consumed_queues(
            {"mail": mail, "orders": make(QueueConfig, url=_QUEUE_URL)}
        )

        assert (queues["mail"], queues["orders"].visibility_timeout_s) == (mail, 360)

    def test_a_missing_queue_is_refused_naming_the_declared_keys(self) -> None:
        service = lambda_service({"source": "jobs", "queue": {"name": "orders"}})
        config = ConfigContext.from_dict({"services": {"worker": service}})
        declared = ServicesConfig.declared_in(config)

        mail = make(QueueConfig, url=_QUEUE_URL)

        with pytest.raises(
            ConfigError,
            match=r"services\.worker\.trigger\.queue\.name must name the queue "
            r"it consumes, a key of sqs\.queues \(declared: mail\)",
        ):
            declared.consumed_queues({"mail": mail})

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
                    match=r"services\.worker\.trigger\.queue\.batching_window_s "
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
