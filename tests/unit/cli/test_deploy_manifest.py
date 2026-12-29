"""``loom deploy``: what each Lambda service needs deployed, and if it composes."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import msgspec
import pytest
from typer.testing import CliRunner

from loom.cli.app import app
from loom.composition.project import Project as LoomProject
from loom.core.config import ConfigError
from loom.core.discovery.base import AppComponents
from loom.core.discovery.scanner import PackageScanner
from loom.serverless.aws.lambda_.manifest import DeployManifest
from loom.testing import make
from tests.helpers.aws_island import FakeAwsIsland
from tests.unit.cli.conftest import (
    _ALERTS_URL,
    _DELETE,
    _MISSING_WORKER_QUEUE,
    _QUEUE_URL,
    Declare,
    Edit,
    Project,
    SetKey,
    _trigger,
    _unchanged,
)

pytestmark = [
    pytest.mark.timeout(30),
    pytest.mark.usefixtures("clear_builtin_resolvers"),
    pytest.mark.filterwarnings("ignore:Discovery mode 'interfaces' is convenient"),
]

runner = CliRunner()

_UNDISCOVERED_MODEL_SOURCE = """\
from loom.rest.model import RestInterface
from PACKAGE_outside import Note


class NotesInterface(RestInterface[Note]):
    prefix = "/notes"
    auto = True
"""

_UNRESOLVABLE_ANNOTATION_SOURCE = """\
from __future__ import annotations

from typing import TYPE_CHECKING

from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute
from PACKAGE.api import Order

if TYPE_CHECKING:
    from uuid import UUID


class GetOrderByReference(UseCase[Order, int]):
    async def execute(self, reference: UUID) -> int:
        return 0


class ReferencesInterface(RestInterface[Order]):
    prefix = "/references"
    routes = (RestRoute(use_case=GetOrderByReference, method="GET", path="/{reference}"),)
"""

_UNRESOLVABLE_JOB_SOURCE = """\
from __future__ import annotations

from typing import TYPE_CHECKING

from loom.core.job.job import Job
from loom.core.use_case import Input

if TYPE_CHECKING:
    from PACKAGE.api import InvoiceArrived


class SettleInvoice(Job[None]):
    async def execute(self, invoice: InvoiceArrived = Input()) -> None:
        return None
"""

_SENTINEL = "resolved-secret-value"
_JOB_SECRETS: dict[str, list[str]] = {"secrets": [], "ssm_parameters": [], "s3_objects": []}

_SENDING_JOBS_SOURCE = """\
from loom.core.job.job import Job


class ChargeOrder(Job[None]):
    __input_queue__ = "jobs"
    __output_queues__ = ("receipts", "alerts")

    async def execute(self) -> None:
        return None


class RefundOrder(Job[None]):
    __input_queue__ = "jobs"
    __output_queues__ = ("alerts",)

    async def execute(self) -> None:
        return None


class AuditOrder(Job[None]):
    __input_queue__ = "audit"
    __output_queues__ = ("archive",)

    async def execute(self) -> None:
        return None
"""
_API_JOB_SENDING_SOURCE = """\
from loom.core.job.job import Job
from loom.core.use_case import Input
from PACKAGE.api import InvoiceArrived


class FileInvoice(Job[None]):
    __output_queues__ = ("jobs",)

    async def execute(self, invoice: InvoiceArrived = Input()) -> None:
        return None
"""
_RECEIPTS_QUEUE = SetKey(
    "sqs.queues.receipts",
    {"url": "https://sqs.eu-west-1.amazonaws.com/123456789012/shop-receipts"},
)


_CARTS_STORE = {"backend": "dynamodb", "table": "shop-carts"}
_NO_DATABASE = {"rds_iam": None, "schema": None}
_CART_SOURCE = """\
from loom.core.model import BaseModel, ColumnField
from loom.stores.dynamodb import DynamoDBTable


class Cart(BaseModel):
    __tablename__ = "manifest_carts"
    __store__ = "carts"
    __table__ = DynamoDBTable(
        partition_key="shop", sort_key="cart", time_to_live_attribute="delete_after"
    )
    shop: str = ColumnField(primary_key=True)
    cart: str = ColumnField(primary_key=True)
    delete_after: int | None = None
"""
_COUNTER_SOURCE = """\
from loom.core.model import BaseModel, ColumnField
from loom.stores.dynamodb import DynamoDBTable


class Counter(BaseModel):
    __tablename__ = "manifest_counters"
    __store__ = "carts"
    __table__ = DynamoDBTable(partition_key="number")
    number: int = ColumnField(primary_key=True)
"""
_SHAPELESS_SOURCE = """\
from loom.core.model import BaseModel, ColumnField


class Wishlist(BaseModel):
    __tablename__ = "manifest_wishlists"
    __store__ = "carts"
    id: str = ColumnField(primary_key=True)
"""
_EVENT_SOURCE = """\
from loom.core.model import BaseModel, ColumnField


class Event(BaseModel):
    __tablename__ = "manifest_events"
    __store__ = "events"
    id: str = ColumnField(primary_key=True)
"""
_JWT_SECRET = "app.rest.auth.jwt.secret"
_STORE_URL = "stores.default.url"
_PUBLIC_OPENS_THE_STORE = SetKey("services.public.stores", ["default"])
_APP_AUTH = "app.rest.auth"
_TRIGGER_AUTH = "services.admin.trigger.auth"
_WRITTEN_AUTH_CASES = pytest.mark.parametrize(
    ("auth_section", "service"),
    [(_APP_AUTH, "public"), (_TRIGGER_AUTH, "admin")],
    ids=["app", "service"],
)
_REST = "app.rest declarations"
_HANDLER = "services.defaults.lambda.handler"
_WORKER_ONLY = ("--service", "worker")
_SETTINGS = ("memory_mb", "timeout_s", "architecture", "ephemeral_storage_mb", "log_retention_days")
_BARE_RUNTIME = {"kind": "lambda", "handler": "entry.handler", **dict.fromkeys(_SETTINGS)}
_UNDECLARED_QUEUE = dict.fromkeys(
    ("visibility_timeout_s", "message_retention_s", "max_receive_count", "dead_letter_retention_s")
)


class TestDeployManifest:
    @staticmethod
    def _manifest(config: Path, *options: str) -> Any:
        return runner.invoke(
            app, ["deploy", "manifest", "--env", "production", *options, str(config)]
        )

    @staticmethod
    def _expected() -> dict[str, Any]:
        app_auth = {
            "jwt": {
                "algorithms": ["HS256"],
                "secret": "***",
                "audience": "shop-api",
                "issuer": "shop-idp",
            }
        }
        admin_auth = {
            "jwt": {
                "algorithms": ["HS256"],
                "audience": "shop-admin",
                "issuer": "shop-idp",
                "secret": "***",
            }
        }
        return {
            "manifest_version": 6,
            "environment": "production",
            "code_path": "src",
            "queues": {
                "alerts": {"url": _ALERTS_URL, "abandoned": "dead_letter", **_UNDECLARED_QUEUE},
                "jobs": {"url": _QUEUE_URL, "abandoned": "dead_letter", **_UNDECLARED_QUEUE},
            },
            "stores": {
                "default": {
                    "backend": "sqlalchemy",
                    "table": None,
                    "bucket": None,
                    "table_shape": None,
                    "rds_iam": False,
                    "schema": None,
                },
                "reports": {
                    "backend": "none",
                    "table": None,
                    "bucket": None,
                    "table_shape": None,
                    "rds_iam": None,
                    "schema": None,
                },
            },
            "services": {
                "admin": {
                    "source": "http",
                    "via": None,
                    "runtime": _BARE_RUNTIME,
                    "stores": [],
                    "jobs": [],
                    "output_queues": [],
                    "event": {
                        "exposure": "private",
                        "routes": [{"method": "POST", "path": "/admin/purge", "public": False}],
                        "auth": admin_auth,
                    },
                    "secrets": ["/shop/admin-key", "/shop/jwt"],
                    "ssm_parameters": ["/shop/admin-audience"],
                    "s3_objects": [],
                },
                "alerts": {
                    "source": "sns",
                    "via": "sqs",
                    "runtime": _BARE_RUNTIME,
                    "stores": [],
                    "jobs": ["ImportInvoice"],
                    "output_queues": [],
                    "event": {
                        "queue": "alerts",
                        "batch_size": None,
                        "batching_window_s": None,
                        "max_concurrency": None,
                        "report_batch_item_failures": True,
                        "dead_letter_required": True,
                        "job": "ImportInvoice",
                        "identity": {"subject": "svc:test", "roles": [], "attributes": {}},
                        "raw_message_delivery": False,
                    },
                    **_JOB_SECRETS,
                },
                "invoices_in": {
                    "source": "eventbridge",
                    "via": None,
                    "runtime": _BARE_RUNTIME,
                    "stores": [],
                    "jobs": ["ImportInvoice"],
                    "output_queues": [],
                    "event": {
                        "job": "ImportInvoice",
                        "identity": {
                            "subject": "svc:invoices",
                            "roles": ["invoice_importer"],
                            "attributes": {},
                        },
                        "on_failure": {"maximum_retry_attempts": 1, "maximum_event_age_s": 21600},
                    },
                    **_JOB_SECRETS,
                },
                "public": {
                    "source": "http",
                    "via": None,
                    "runtime": _BARE_RUNTIME,
                    "stores": [],
                    "jobs": [],
                    "output_queues": [],
                    "event": {
                        "exposure": "private",
                        "routes": [
                            {"method": "GET", "path": "/orders", "public": False},
                            {"method": "GET", "path": "/orders/{order_id}", "public": True},
                            {"method": "GET", "path": "/status", "public": True},
                        ],
                        "auth": app_auth,
                    },
                    "secrets": ["/shop/jwt"],
                    "ssm_parameters": [],
                    "s3_objects": [],
                },
                # The worker reads the app section, app.rest.auth's secret left closed.
                "worker": {
                    "source": "jobs",
                    "via": None,
                    "runtime": _BARE_RUNTIME,
                    "stores": [],
                    "jobs": [],
                    "output_queues": [],
                    "event": {
                        "queue": "jobs",
                        "batch_size": 5,
                        "batching_window_s": None,
                        "max_concurrency": None,
                        "report_batch_item_failures": True,
                        "dead_letter_required": True,
                    },
                    **_JOB_SECRETS,
                },
            },
        }

    def test_the_manifest_describes_every_service(self, project: Project) -> None:
        result = self._manifest(project())

        assert result.exit_code == 0, result.stderr
        assert json.loads(result.stdout) == self._expected()

    def test_the_printed_manifest_round_trips(self, project: Project, declare: Declare) -> None:
        result = self._manifest(project(declare("stores.carts", _CARTS_STORE, _COUNTER_SOURCE)))

        assert result.exit_code == 0, result.stderr
        manifest = msgspec.json.decode(result.stdout, type=DeployManifest)
        encoded = msgspec.json.encode(manifest, order="sorted")
        assert msgspec.json.format(encoded, indent=2) + b"\n" == result.stdout.encode()

    def test_a_discard_queue_needs_no_dead_letter_queue(self, project: Project) -> None:
        discard = make(SetKey, key="sqs.queues.jobs.abandoned", value="discard")
        root = project(discard)

        result = self._manifest(root)

        assert result.exit_code == 0, result.stderr
        document = json.loads(result.stdout)
        assert (document["services"]["worker"]["event"], document["queues"]["jobs"]) == (
            {
                **self._expected()["services"]["worker"]["event"],
                "dead_letter_required": False,
            },
            {"url": _QUEUE_URL, "abandoned": "discard", **_UNDECLARED_QUEUE},
        )

    @_WRITTEN_AUTH_CASES
    def test_production_manifest_masks_literal_keys(
        self, literal_auth_config: Path, service: str, auth_canary: str
    ) -> None:
        result = self._manifest(literal_auth_config)

        assert result.exit_code == 0, result.stderr
        assert auth_canary not in result.output
        assert (
            json.loads(result.stdout)["services"][service]["event"]["auth"]["jwt"]["secret"]
            == "***"
        )

    @_WRITTEN_AUTH_CASES
    def test_manifest_object_holds_masked_builtins(
        self, literal_auth_config: Path, service: str
    ) -> None:
        manifest = DeployManifest.from_project(LoomProject.as_written(str(literal_auth_config)))
        auth = manifest.services[service].event["auth"]

        assert type(auth) is dict
        assert auth["jwt"]["secret"] == "***"

    def test_empty_override_does_not_inherit_the_app_auth(self, project: Project) -> None:
        path = project(SetKey(_TRIGGER_AUTH, {}))

        manifest = DeployManifest.from_project(LoomProject.as_written(str(path)))

        assert manifest.services["admin"].event["auth"] == {}
        assert manifest.services["public"].event["auth"]["jwt"]["secret"] == "***"

    def test_manifest_keeps_absent_auth_null(self, project: Project) -> None:
        path = project(SetKey(_APP_AUTH, _DELETE))

        manifest = DeployManifest.from_project(LoomProject.as_written(str(path)))

        assert manifest.services["public"].event["auth"] is None

    def test_manifest_refuses_a_blank_app_key(self, project: Project) -> None:
        result = self._manifest(project(SetKey(f"{_APP_AUTH}.jwt.secret", "")))

        assert (result.exit_code, result.stdout) == (1, "")
        assert _APP_AUTH in result.stderr
        assert "a secret entry must not be empty" in result.stderr

    def test_manifest_refuses_scalar_app_auth(self, project: Project, auth_canary: str) -> None:
        path = project(SetKey(_APP_AUTH, auth_canary))
        written = LoomProject.as_written(str(path))

        with pytest.raises(
            ConfigError, match=r"app\.rest\.auth.*Expected `object`, got `str`"
        ) as error:
            DeployManifest.from_project(written)

        assert auth_canary not in str(error.value)

    def test_the_same_configuration_written_in_another_order_gives_the_same_bytes(
        self,
        project: Project,
    ) -> None:
        def reversed_order(node: Any) -> Any:
            if isinstance(node, dict):
                return {key: reversed_order(node[key]) for key in reversed(list(node))}
            return node

        first = self._manifest(project())
        second = self._manifest(project(reversed_order))

        assert (first.exit_code, second.exit_code) == (0, 0), first.stderr + second.stderr
        assert first.stdout == second.stdout

    def test_each_queue_lists_its_attributes_with_the_queue_defaults_applied(
        self, project: Project
    ) -> None:
        defaults = {"message_retention_s": 345600, "max_receive_count": 3}
        path = project(
            SetKey("sqs.queue_defaults", defaults),
            SetKey("sqs.queues.alerts.max_receive_count", 5),
        )

        result = self._manifest(path)

        assert result.exit_code == 0, result.stderr
        queues = json.loads(result.stdout)["queues"]
        assert [queues[name]["max_receive_count"] for name in ("alerts", "jobs")] == [5, 3]
        assert {queue["message_retention_s"] for queue in queues.values()} == {345600}

    def test_each_service_lists_its_settings_with_the_lambda_defaults_applied(
        self, project: Project
    ) -> None:
        defaults = {"memory_mb": 512, "timeout_s": 60, "architecture": "arm64"}
        path = project(
            SetKey("services.defaults.lambda", {"handler": "entry.handler", **defaults}),
            SetKey("services.worker.runtime.memory_mb", 1024),
            SetKey("services.alerts.runtime.log_retention_days", 30),
        )

        result = self._manifest(path)

        assert result.exit_code == 0, result.stderr
        services = json.loads(result.stdout)["services"]
        assert services["worker"]["runtime"] == {
            **_BARE_RUNTIME,
            **defaults,
            "memory_mb": 1024,
        }
        assert services["alerts"]["runtime"]["log_retention_days"] == 30
        assert {service["runtime"]["timeout_s"] for service in services.values()} == {60}

    def test_without_a_declared_handler_every_service_runs_entry_app(
        self, project: Project
    ) -> None:
        result = self._manifest(project(SetKey("services.defaults", _DELETE)))

        assert result.exit_code == 0, result.stderr
        services = json.loads(result.stdout)["services"]
        assert {service["runtime"]["handler"] for service in services.values()} == {"entry.app"}

    def test_a_service_lists_the_secrets_it_declares_by_where_each_is_kept(
        self, project: Project
    ) -> None:
        path = project(SetKey("services.worker.secrets", ["admin_audience", "jwt"]))

        result = self._manifest(path, *_WORKER_ONLY)

        assert result.exit_code == 0, result.stderr
        worker = json.loads(result.stdout)["services"]["worker"]
        assert (worker["secrets"], worker["ssm_parameters"]) == (
            ["/shop/jwt"],
            ["/shop/admin-audience"],
        )

    def test_a_secret_kept_as_a_value_gives_no_service_access_to_anything(
        self, project: Project
    ) -> None:
        path = project(
            SetKey("secrets.jwt", {"value": "local-jwt"}),
            SetKey("checks.silenced", ["loom.cursors.E001", "loom.secrets.E004"]),
        )

        result = self._manifest(path, "--service", "public")

        assert result.exit_code == 0, result.stderr
        assert json.loads(result.stdout)["services"]["public"]["secrets"] == []

    def test_a_file_secret_in_s3_gives_its_services_read_access_to_the_object(
        self, project: Project
    ) -> None:
        path = project(
            SetKey("secrets.jwt", {"file": "s3://shop-keys/%LOOM_ENV%/jwt.pem"}),
            SetKey("services.worker.secrets", ["jwt"]),
        )

        result = self._manifest(path, *_WORKER_ONLY)

        assert result.exit_code == 0, result.stderr
        worker = json.loads(result.stdout)["services"]["worker"]
        assert (worker["secrets"], worker["s3_objects"]) == (
            [],
            ["s3://shop-keys/%LOOM_ENV%/jwt.pem"],
        )

    def test_a_local_file_secret_gives_no_service_access_to_anything(
        self, project: Project
    ) -> None:
        path = project(
            SetKey("secrets.jwt", {"file": "/run/secrets/jwt.pem"}),
            SetKey("services.worker.secrets", ["jwt"]),
        )

        result = self._manifest(path, *_WORKER_ONLY)

        assert result.exit_code == 0, result.stderr
        worker = json.loads(result.stdout)["services"]["worker"]
        assert (worker["secrets"], worker["s3_objects"]) == ([], [])

    @pytest.mark.parametrize(
        "key", ["shop.webhook", "stores.settings.cursors.key", "stores.default.url"]
    )
    def test_a_value_fetching_by_path_refuses_the_manifest(
        self, project: Project, key: str
    ) -> None:
        path = project(SetKey(key, "${ssm:/shop/webhook}"))

        result = self._manifest(path)

        assert (result.exit_code, result.stdout) == (1, "")
        assert f"{key} reads ${{ssm:...}}, which fetches by a path" in result.stderr

    def test_a_store_opens_the_secret_it_reads_for_the_services_that_open_it(
        self, project: Project
    ) -> None:
        result = self._manifest(project(_PUBLIC_OPENS_THE_STORE))

        assert result.exit_code == 0, result.stderr
        services = json.loads(result.stdout)["services"]
        assert {name: service["ssm_parameters"] for name, service in services.items()} == {
            "public": ["/shop/db-url"],
            "admin": ["/shop/admin-audience"],
            "worker": [],
            "invoices_in": [],
            "alerts": [],
        }

    def test_a_service_listing_a_secret_secrets_does_not_declare_refuses_the_manifest(
        self, project: Project
    ) -> None:
        path = project(
            SetKey("services.worker.secrets", ["mail_token"]),
            SetKey("checks.silenced", ["loom.cursors.E001", "loom.secrets.E003"]),
        )

        result = self._manifest(path, *_WORKER_ONLY)

        assert (result.exit_code, result.stdout) == (1, "")
        assert "secrets declares no secret 'mail_token'" in result.stderr

    def test_a_service_lists_its_stores_sorted_and_its_exposure(self, project: Project) -> None:
        path = project(
            SetKey("services.public.stores", ["reports", "default"]),
            SetKey("services.public.trigger.exposure", "internet"),
        )

        result = self._manifest(path)

        assert result.exit_code == 0, result.stderr
        public = json.loads(result.stdout)["services"]["public"]
        expected = self._expected()["services"]["public"]
        assert public == {
            **expected,
            "stores": ["default", "reports"],
            "ssm_parameters": ["/shop/db-url"],
            "s3_objects": [],
            "event": {**expected["event"], "exposure": "internet"},
        }

    def test_the_login_routes_are_published_as_public(self, project: Project) -> None:
        path = project(
            SetKey(
                "app.rest.login",
                {
                    "issuer": "https://idp.example.com",
                    "client": {"id": "shop-web", "secret": "${secrets:login}"},
                    "url": "https://shop.example.com",
                },
            ),
            SetKey("secrets.login", {"secretsmanager": "/shop/login"}),
            SetKey("services.login", _trigger("http", ["login", "jwt"], login=True)),
        )

        result = self._manifest(path)

        assert result.exit_code == 0, result.stderr
        services = json.loads(result.stdout)["services"]
        assert services["login"]["event"]["routes"] == [
            {"method": "GET", "path": "/auth/login", "public": True},
            {"method": "GET", "path": "/auth/callback", "public": True},
            {"method": "POST", "path": "/auth/token", "public": True},
            {"method": "GET", "path": "/auth/time", "public": True},
            {"method": "POST", "path": "/auth/extend", "public": True},
            {"method": "POST", "path": "/auth/logout", "public": True},
        ]
        assert services["login"]["secrets"] == ["/shop/jwt", "/shop/login"]
        assert services["public"] == self._expected()["services"]["public"]

    def test_the_manifest_names_the_table_and_the_bucket_of_each_store(
        self, project: Project
    ) -> None:
        path = project(
            SetKey("shop", {"cart": {"table": "shop-carts"}, "raw": {"bucket": "${shop.lake}"}}),
            SetKey("shop.lake", "shop-raw"),
            SetKey("stores.carts", {"backend": "dynamodb", "table": "${shop.cart.table}"}),
            SetKey("stores.raw", {"backend": "s3", "bucket": "${shop.raw.bucket}"}),
        )

        result = self._manifest(path)

        assert result.exit_code == 0, result.stderr
        assert json.loads(result.stdout)["stores"] == {
            **self._expected()["stores"],
            "carts": {**_CARTS_STORE, "bucket": None, "table_shape": None, **_NO_DATABASE},
            "raw": {
                "backend": "s3",
                "table": None,
                "bucket": "shop-raw",
                "table_shape": None,
                **_NO_DATABASE,
            },
        }

    @pytest.mark.parametrize(
        ("source", "shape"),
        [
            pytest.param(
                _CART_SOURCE,
                {
                    "hash_key": "pk",
                    "range_key": "sk",
                    "attributes": [{"name": "pk", "type": "S"}, {"name": "sk", "type": "S"}],
                    "ttl": {"attribute_name": "delete_after", "enabled": True},
                },
                id="composite-key-with-ttl",
            ),
            pytest.param(
                _COUNTER_SOURCE,
                {"hash_key": "pk", "attributes": [{"name": "pk", "type": "N"}]},
                id="numeric-partition-key-only",
            ),
            pytest.param(_SHAPELESS_SOURCE, None, id="no-declared-shape"),
        ],
    )
    def test_the_manifest_publishes_the_table_shape_of_a_dynamodb_store(
        self, project: Project, declare: Declare, source: str, shape: dict[str, Any] | None
    ) -> None:
        result = self._manifest(project(declare("stores.carts", _CARTS_STORE, source)))

        assert result.exit_code == 0, result.stderr
        assert json.loads(result.stdout)["stores"]["carts"]["table_shape"] == shape

    def test_a_model_only_a_yaml_route_brings_publishes_its_table_shape(
        self, project: Project, declare: Declare
    ) -> None:
        route = {"use_case": "PACKAGE_outside:ReadLedger", "method": "GET", "path": ""}
        ledgers = declare("app.rest.interfaces.ledgers", {"prefix": "/l", "routes": [route]}, "")

        result = self._manifest(project(ledgers, SetKey("stores.carts", _CARTS_STORE)))

        assert result.exit_code == 0, result.stderr
        assert json.loads(result.stdout)["stores"]["carts"]["table_shape"] == {
            "hash_key": "pk",
            "attributes": [{"name": "pk", "type": "S"}],
        }

    def test_a_dynamodb_store_leaves_the_other_stores_unresolved(
        self, project: Project, declare: Declare, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("SHOP_TRANSACTIONS", raising=False)
        events = {"backend": "mongo", "transactions": "${oc.env:SHOP_TRANSACTIONS}"}
        mongo = declare("stores.events", events, _EVENT_SOURCE)

        result = self._manifest(project(mongo, SetKey("stores.carts", _CARTS_STORE)))

        assert result.exit_code == 0, result.stderr

    @pytest.mark.parametrize(
        ("source", "message"),
        [
            pytest.param(
                _CART_SOURCE + _SHAPELESS_SOURCE,
                "DynamoDB models of one store share one table, so they need one shape",
                id="different-shapes",
            ),
            pytest.param(
                _COUNTER_SOURCE.replace('partition_key="number"', 'partition_key="total"'),
                "they must match, in that order",
                id="shape-not-fitting-its-model",
            ),
        ],
    )
    def test_a_table_shape_start_up_refuses_refuses_the_manifest(
        self, project: Project, declare: Declare, source: str, message: str
    ) -> None:
        result = self._manifest(project(declare("stores.carts", _CARTS_STORE, source)))

        assert (result.exit_code, result.stdout) == (1, "")
        assert message in result.stderr

    def test_a_store_backend_given_by_a_placeholder_is_refused_even_when_it_resolves(
        self, project: Project, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("REPORTS_BACKEND", "none")

        result = self._manifest(
            project(SetKey("stores.reports.backend", "${oc.env:REPORTS_BACKEND}"))
        )

        assert result.exit_code == 1
        assert "stores.reports.backend must be written" in result.stderr

    def test_one_service_lists_the_visibility_each_queue_takes_from_its_own_service(
        self, project: Project
    ) -> None:
        path = project(
            SetKey("services.worker.runtime.timeout_s", 30),
            SetKey("services.alerts.runtime.timeout_s", 120),
        )

        result = self._manifest(path, *_WORKER_ONLY)

        assert result.exit_code == 0, result.stderr
        queues = json.loads(result.stdout)["queues"]
        assert [queues[name]["visibility_timeout_s"] for name in ("jobs", "alerts")] == [180, 720]

    def test_a_service_lists_the_jobs_of_its_queue_and_where_they_send(
        self, project: Project, declare: Declare
    ) -> None:
        root = project(declare(None, None, _SENDING_JOBS_SOURCE), _RECEIPTS_QUEUE)

        result = self._manifest(root)

        assert result.exit_code == 0, result.stderr
        services = json.loads(result.stdout)["services"]
        assert {name: service["output_queues"] for name, service in services.items()} == {
            "admin": [],
            "alerts": [],
            "invoices_in": [],
            "public": [],
            "worker": ["alerts", "receipts"],
        }
        assert services["worker"]["jobs"] == ["ChargeOrder", "RefundOrder"]

    def test_the_check_warns_of_a_job_no_service_runs(
        self, project: Project, declare: Declare
    ) -> None:
        root = project(declare(None, None, _SENDING_JOBS_SOURCE), _RECEIPTS_QUEUE)

        result = runner.invoke(app, ["check", "--deploy", "--env", "production", str(root)])

        warned = [line for line in result.stdout.splitlines() if "runs the job" in line]
        assert warned == ["WARNING no service runs the job AuditOrder"]

    def test_the_json_check_lists_a_job_no_service_runs(
        self, project: Project, declare: Declare
    ) -> None:
        root = project(declare(None, None, _SENDING_JOBS_SOURCE), _RECEIPTS_QUEUE)

        result = runner.invoke(
            app, ["check", "--deploy", "--env", "production", "--format", "json", str(root)]
        )

        document = json.loads(result.stdout)
        assert (result.exit_code, document["errors"]) == (0, 0)
        assert document["warnings"] == len(document["results"])
        assert document["jobs_without_service"] == ["AuditOrder"]

    def test_an_event_service_lists_the_queues_its_job_sends_to(
        self, project: Project, declare: Declare
    ) -> None:
        source = _API_JOB_SENDING_SOURCE
        root = project(declare("services.invoices_in.trigger.job", "FileInvoice", source))

        result = self._manifest(root)

        assert result.exit_code == 0, result.stderr
        assert json.loads(result.stdout)["services"]["invoices_in"]["output_queues"] == ["jobs"]

    def test_the_input_queue_of_the_configuration_decides_which_service_runs_a_job(
        self, project: Project, declare: Declare
    ) -> None:
        moved = SetKey("jobs.ChargeOrder.input_queue", "elsewhere")
        root = project(declare(None, None, _SENDING_JOBS_SOURCE), _RECEIPTS_QUEUE, moved)

        result = self._manifest(root)

        assert result.exit_code == 0, result.stderr
        assert json.loads(result.stdout)["services"]["worker"]["output_queues"] == ["alerts"]

    @pytest.mark.parametrize("command", [["deploy", "manifest"], ["check", "--deploy"]])
    def test_an_output_queue_without_a_declaration_is_refused(
        self, project: Project, declare: Declare, command: list[str]
    ) -> None:
        root = project(declare(None, None, _SENDING_JOBS_SOURCE))

        result = runner.invoke(app, [*command, "--env", "production", str(root)])

        assert result.exit_code == 1
        assert (
            "services.worker runs ChargeOrder, whose __output_queues__ names receipts: "
            "each must be a key of sqs.queues (declared: alerts, jobs)"
        ) in result.stderr

    def test_an_input_queue_given_by_a_placeholder_is_refused(
        self, project: Project, declare: Declare
    ) -> None:
        placeholder = SetKey("jobs.ChargeOrder.input_queue", "${oc.env:QUEUE}")
        root = project(declare(None, None, _SENDING_JOBS_SOURCE), _RECEIPTS_QUEUE, placeholder)

        result = self._manifest(root)

        assert (result.exit_code, result.stdout) == (1, "")
        assert "jobs.ChargeOrder.input_queue must be written as a queue name" in result.stderr

    def test_one_service_is_described_alone(self, project: Project) -> None:
        result = self._manifest(project(), "--service", "worker")

        assert result.exit_code == 0, result.stderr
        manifest = json.loads(result.stdout)
        assert manifest["services"] == {"worker": self._expected()["services"]["worker"]}

    def test_no_secret_or_parameter_is_resolved(
        self, project: Project, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        aws = FakeAwsIsland().install(monkeypatch)

        result = self._manifest(project())

        assert result.exit_code == 0, result.stderr
        assert aws.built == []

    def test_a_failing_deploy_check_prints_its_findings_and_no_manifest(
        self, project: Project
    ) -> None:
        result = self._manifest(project(SetKey("checks", _DELETE)))

        assert result.exit_code == 1
        assert result.stdout == ""
        assert "loom.cursors.E001" in result.stderr

    @pytest.mark.parametrize(
        ("edit", "options", "message"),
        [
            (
                SetKey(_HANDLER, "${oc.env:HANDLER}"),
                (),
                f"{_HANDLER} must be written",
            ),
            (SetKey(_HANDLER, "entry"), (), "must be 'module.attribute'"),
            (
                SetKey("sqs.queues.jobs.url", "${oc.env:JOBS_QUEUE_URL}"),
                (),
                "sqs.queues.jobs.url must be written",
            ),
            (
                SetKey("sqs.queues.jobs", _QUEUE_URL),
                (),
                "sqs.queues.jobs is a URL; write it as a mapping: {url: ",
            ),
            (SetKey("services", {}), (), "declares no service to deploy"),
            (
                SetKey("services.worker.trigger.queue", _DELETE),
                (),
                "worker.trigger: a jobs service must declare trigger.queue",
            ),
            (
                SetKey("services.worker.trigger.queue.name", "unknown"),
                (),
                _MISSING_WORKER_QUEUE,
            ),
            (
                SetKey("services.alerts.trigger.queue.name", "unknown"),
                (),
                "alerts.trigger.queue.name must name the queue",
            ),
            (
                SetKey("services.invoices_in.trigger.job", "MissingJob"),
                (),
                "'MissingJob', which is no discovered Job",
            ),
            (
                SetKey("services.bad-name", _trigger("schedule", job="ImportInvoice")),
                (),
                "services.bad-name must be named by a Python identifier",
            ),
            (
                SetKey("services.función", _trigger("schedule", job="ImportInvoice")),
                (),
                "services.función must be named by a Python identifier",
            ),
            (
                SetKey(_STORE_URL, "${secrets:${oc.env:DB}}"),
                (),
                f"{_STORE_URL} reads ${{secrets:...}}, which fetches by a path",
            ),
            (
                SetKey(_STORE_URL, "${ secrets : /shop/${oc.env:DB} }"),
                (),
                f"{_STORE_URL} reads ${{secrets:...}}, which fetches by a path",
            ),
            (
                SetKey("secrets.jwt", {"secretsmanager": "/shop/*"}),
                (),
                "'/shop/*' holds a wildcard",
            ),
            (
                SetKey("secrets.admin_audience", {"ssm": "/shop/key?"}),
                (),
                "'/shop/key?' holds a wildcard",
            ),
            (
                SetKey("app.rest.disable_routes", [{"method": "GET", "path": "/nowhere"}]),
                (),
                "matches no route declared by a Python interface",
            ),
            (_unchanged, ("--service", "billing"), "declares no service 'billing'"),
            (
                SetKey("stores.raw", {"backend": "s3", "bucket": "${oc.env:SHOP_BUCKET}"}),
                (),
                "stores.raw.bucket must be written",
            ),
            (
                SetKey("stores.raw", {"backend": "s3", "bucket": "${stores.raw.bucket}"}),
                (),
                "stores.raw.bucket refers to itself",
            ),
            (
                SetKey("stores.carts", {"backend": "dynamodb"}),
                (),
                "stores.carts.table must be a name",
            ),
        ],
        ids=[
            "handler-placeholder",
            "handler-malformed",
            "queue-placeholder",
            "queue-as-bare-url",
            "no-service",
            "no-queue",
            "unknown-queue",
            "unknown-queue-on-event-trigger",
            "undiscovered-job",
            "service-name",
            "non-ascii-service-name",
            "nested",
            "nested-spaced",
            "wildcard-secret",
            "wildcard-parameter",
            "unmatched-disabled-route",
            "unknown-service",
            "bucket-placeholder",
            "bucket-circular",
            "table-missing",
        ],
    )
    def test_a_manifest_that_cannot_be_complete_is_refused(
        self, project: Project, edit: Edit, options: tuple[str, ...], message: str
    ) -> None:
        result = self._manifest(project(edit), *options)

        assert result.exit_code == 1
        assert result.stdout == ""
        assert message in result.stderr

    @pytest.mark.parametrize(
        ("key", "value", "python", "where", "message"),
        [
            pytest.param(
                "app.rest.interfaces.tenants",
                {
                    "prefix": "/{tenant}",
                    "routes": [
                        {"use_case": "PACKAGE.api:ListOrders", "method": "GET", "path": "/"}
                    ],
                },
                "",
                _REST,
                "'/{tenant}' contains a path placeholder",
                id="placeholder-prefix",
            ),
            pytest.param(
                None,
                None,
                _UNDISCOVERED_MODEL_SOURCE,
                _REST,
                "NotesInterface generates CRUD routes over Note, which discovery did not find",
                id="auto-crud-over-undiscovered-model",
            ),
            pytest.param(
                "app.rest.interfaces.lines",
                {
                    "prefix": "/lines",
                    "auto": True,
                    "model": "PACKAGE_outside:Line",
                    "include": ["get"],
                },
                "",
                _REST,
                "Line has the composite primary key (order_id, position)",
                id="id-operation-over-composite-key",
            ),
            pytest.param(
                None,
                None,
                _UNRESOLVABLE_ANNOTATION_SOURCE,
                _REST,
                "GetOrderByReference.execute annotations cannot be resolved",
                id="unresolvable-execute-annotation",
            ),
        ],
    )
    def test_a_broken_declaration_refuses_the_manifest_as_an_app_fault(
        self,
        project: Project,
        declare: Declare,
        key: str | None,
        value: object,
        python: str,
        where: str,
        message: str,
    ) -> None:
        broken = declare(key, value, python)

        result = self._manifest(project(broken))

        assert (result.exit_code, result.stdout) == (1, "")
        assert f"{where} cannot be composed" in result.stderr
        assert message in result.stderr

    def test_a_job_that_does_not_compile_refuses_the_manifest(
        self, project: Project, declare: Declare
    ) -> None:
        broken = declare(
            "services.invoices_in.trigger.job", "SettleInvoice", _UNRESOLVABLE_JOB_SOURCE
        )

        result = self._manifest(project(broken))

        assert (result.exit_code, result.stdout, result.stderr) == (
            1,
            "",
            "SettleInvoice.execute annotations cannot be resolved "
            "(name 'InvoiceArrived' is not defined); import the names they use at runtime, "
            "not only under TYPE_CHECKING\n",
        )

    @pytest.mark.parametrize("service", ["public", "admin", "worker", "invoices_in", "alerts"])
    def test_a_broken_declaration_refuses_the_manifest_of_every_service(
        self, project: Project, declare: Declare, service: str
    ) -> None:
        broken = declare(None, None, _UNDISCOVERED_MODEL_SOURCE)

        result = self._manifest(project(broken), "--service", service)

        assert (result.exit_code, result.stdout) == (1, "")
        assert f"{_REST} cannot be composed" in result.stderr

    def test_no_skip_hides_an_event_trigger_naming_no_job(self, project: Project) -> None:
        missing = SetKey("services.invoices_in.trigger.job", "MissingJob")

        result = self._manifest(project(missing), "--skip", "app.rest")

        assert result.exit_code == 1
        assert result.stdout == ""
        assert "'MissingJob', which is no discovered Job" in result.stderr

    @pytest.mark.parametrize(
        "written",
        ["${ secrets : db_url }", "${secrets: 'db_url' }", '${ secrets:"db_url"}'],
        ids=["spaces", "single-quotes", "double-quotes"],
    )
    def test_a_store_reading_a_secret_with_spaces_or_quotes_opens_it(
        self, project: Project, written: str
    ) -> None:
        path = project(
            _PUBLIC_OPENS_THE_STORE,
            SetKey(_STORE_URL, written),
            SetKey("secrets.db_url", {"secretsmanager": "/shop/json.key"}),
        )

        result = self._manifest(path, "--service", "public")

        assert result.exit_code == 0, result.stderr
        assert json.loads(result.stdout)["services"]["public"]["secrets"] == [
            "/shop/json",
            "/shop/jwt",
        ]

    def test_no_variable_is_read(self, project: Project, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("LEAK", _SENTINEL)
        leaking = SetKey(_STORE_URL, "${secrets:/shop/${oc.env:LEAK}}")

        result = self._manifest(project(leaking))

        assert result.exit_code == 1
        assert _SENTINEL not in result.output

    def test_the_findings_go_to_stderr_and_the_manifest_alone_to_stdout(
        self, project: Project
    ) -> None:
        result = self._manifest(project(SetKey("app.rest.docs_url", "/docs")))

        assert result.exit_code == 0, result.stderr
        assert json.loads(result.stdout)["manifest_version"] == self._expected()["manifest_version"]
        assert "environment: production" in result.stderr
        assert "WARNING loom.rest.W001" in result.stderr

    def test_the_manifest_scans_the_application_packages_once(
        self, project: Project, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        calls: list[int] = []
        scan = PackageScanner.discover

        def counted(self: PackageScanner, **kwargs: Any) -> AppComponents:
            calls.append(1)
            return scan(self, **kwargs)

        monkeypatch.setattr(PackageScanner, "discover", counted)

        result = self._manifest(project())

        assert result.exit_code == 0, result.stderr
        assert len(calls) == 1


class TestDefaultConfigDirectory:
    def test_without_a_path_the_manifest_comes_from_the_default_directory(
        self, project: Project, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        path = project()
        directory = path.parent / "config"
        directory.mkdir()
        path.rename(directory / path.name)
        (path.parent / "src").rename(directory / "src")
        monkeypatch.delenv("LOOM_CONFIG_DIR", raising=False)
        monkeypatch.chdir(path.parent)

        result = runner.invoke(app, ["deploy", "manifest"])

        assert result.exit_code == 0, result.output


_CATALOG_SOURCE = """\
from loom.core.model import BaseModel, ColumnField
from loom.rest.model import RestInterface


class Item(BaseModel):
    __tablename__ = "verify_items"
    id: int = ColumnField(primary_key=True)


class ItemInterface(RestInterface[Item]):
    prefix = "/items"
    auto = True
"""


_DYNAMODB = {"backend": "dynamodb", "region": "eu-west-1", "table": "shop"}


class TestDeployVerify:
    @staticmethod
    def _verify(config: Path, *options: str) -> Any:
        return runner.invoke(
            app, ["deploy", "verify", "--env", "production", *options, str(config)]
        )

    @pytest.mark.parametrize(
        ("options", "composed"),
        [
            ((), ("admin", "alerts", "invoices_in", "public", "worker")),
            (("--service", "public"), ("public",)),
        ],
        ids=("every-service", "one-service"),
    )
    def test_each_service_composes_with_its_placeholders_resolved(
        self,
        project: Project,
        resolvable: None,
        options: tuple[str, ...],
        composed: tuple[str, ...],
    ) -> None:
        result = self._verify(project(), *options)

        assert result.exit_code == 0, result.stderr
        assert result.stdout.splitlines() == [f"services.{name} composes" for name in composed]
        assert "loom.composition.phase_ms" in result.stderr

    def test_an_unknown_service_is_refused_before_anything_resolves(self, project: Project) -> None:
        result = self._verify(project(), "--service", "billing")

        assert result.exit_code == 1
        assert "declares no service 'billing'" in result.stderr
        assert _JWT_SECRET not in result.stderr

    def test_an_observability_section_start_up_refuses_is_refused(
        self, project: Project, resolvable: None
    ) -> None:
        otel = SetKey("observability.otel", {"enabled": True, "export_logs": True})

        result = self._verify(project(otel))

        assert result.exit_code == 1
        assert result.stdout.splitlines() == []
        assert "observability.otel.export_logs requires" in result.stderr

    def test_a_secret_that_cannot_be_read_is_named_at_start_up(self, project: Project) -> None:
        result = self._verify(project())

        assert result.exit_code == 1
        assert result.stdout.splitlines() == []
        assert "secret 'admin_audience' could not be read from ssm" in result.stderr

    @pytest.mark.parametrize(
        ("edit", "options", "refusal", "failing", "composed"),
        [
            (
                SetKey("stores.default", _DYNAMODB),
                ("--service", "catalog"),
                "Listable[Item] is not served by the repository of Item",
                "catalog",
                (),
            ),
            (
                SetKey("observability.prometheus.enabled", True),
                (),
                "observability.prometheus.enabled",
                "admin",
                (),
            ),
            (
                SetKey("services.invoices_in.trigger.job", "MissingJob"),
                (),
                "MissingJob",
                "invoices_in",
                ("admin", "alerts", "catalog"),
            ),
        ],
        ids=("unserved-contract", "setting-lambda-refuses", "after-three-compose"),
    )
    def test_the_first_service_that_does_not_compose_stops_the_run_naming_its_refusal(
        self,
        project: Project,
        resolvable: None,
        tmp_path: Path,
        package: str,
        edit: Edit,
        options: tuple[str, ...],
        refusal: str,
        failing: str,
        composed: tuple[str, ...],
    ) -> None:
        (tmp_path / "src" / package / "catalog.py").write_text(_CATALOG_SOURCE, encoding="utf-8")
        catalog = SetKey(
            "services.catalog", _trigger("http", ["jwt"], interfaces=["ItemInterface"])
        )
        config = project(edit, catalog)

        result = self._verify(config, *options)

        assert result.exit_code == 1
        assert result.stdout.splitlines() == [f"services.{name} composes" for name in composed]
        assert f"services.{failing} cannot be composed" in result.stderr
        assert refusal in result.stderr
