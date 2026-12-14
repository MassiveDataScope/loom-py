"""``loom deploy``: what each Lambda function needs deployed, and if it composes."""

from __future__ import annotations

import json
import sys
import uuid
from collections.abc import Callable, Iterator
from inspect import signature
from pathlib import Path
from typing import Any, cast

import msgspec
import pytest
import yaml
from typer.testing import CliRunner

from loom.cli.app import app
from loom.composition.project import Project as LoomProject
from loom.connections.aws.secrets import SecretsManagerResolver
from loom.connections.aws.ssm import SsmResolver
from loom.core.config import ConfigError
from loom.core.config.convert import dump_config
from loom.core.discovery.base import AppComponents
from loom.core.discovery.scanner import PackageScanner
from loom.core.errors import InvalidType
from loom.core.model.redaction import RedactedMap
from loom.serverless.aws.lambda_.functions import HttpTrigger, declared_lambda
from loom.serverless.aws.lambda_.interfaces import HttpFunction
from loom.serverless.aws.lambda_.manifest import DeployManifest

pytestmark = [
    pytest.mark.timeout(30),
    pytest.mark.usefixtures("clear_builtin_resolvers"),
    pytest.mark.filterwarnings("ignore:Discovery mode 'interfaces' is convenient"),
]

runner = CliRunner()

_API_SOURCE = """\
from loom.core.command import Command
from loom.core.job.job import Job
from loom.core.model import BaseModel, ColumnField
from loom.core.use_case import Input
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute


class Order(BaseModel):
    __tablename__ = "manifest_orders"
    id: int = ColumnField(primary_key=True, autoincrement=True)


class GetOrder(UseCase[Order, int]):
    async def execute(self, order_id: int) -> int:
        return order_id


class ListOrders(UseCase[Order, int]):
    async def execute(self) -> int:
        return 0


class OrdersInterface(RestInterface[Order]):
    prefix = "/orders"
    routes = (
        RestRoute(use_case=GetOrder, method="get", path="/{order_id}", public=True),
        RestRoute(use_case=ListOrders, method="GET", path=""),
        RestRoute(use_case=ListOrders, method="DELETE", path=""),
    )


class AdminInterface(RestInterface[Order]):
    prefix = "/admin"
    routes = (RestRoute(use_case=ListOrders, method="POST", path="/purge"),)


class InvoiceArrived(Command, frozen=True):
    number: str


class ImportInvoice(Job[None]):
    async def execute(self, invoice: InvoiceArrived = Input()) -> None:
        return None
"""

_OUTSIDE_SOURCE = """\
from loom.core.model import BaseModel, ColumnField


class Note(BaseModel):
    __tablename__ = "manifest_notes"
    id: int = ColumnField(primary_key=True, autoincrement=True)


class Line(BaseModel):
    __tablename__ = "manifest_lines"
    order_id: int = ColumnField(primary_key=True)
    position: int = ColumnField(primary_key=True)
"""
"""Models of a sibling module ``app.packages`` does not scan."""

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

_QUEUE_URL = "https://sqs.eu-west-1.amazonaws.com/123456789012/shop-jobs"
_ALERTS_URL = "https://sqs.eu-west-1.amazonaws.com/123456789012/shop-alerts"
_SENTINEL = "resolved-secret-value"

Project = Callable[..., Path]
Edit = Callable[[dict[str, Any]], dict[str, Any]]
Declare = Callable[[str | None, object, str], Edit]


def _config(package: str) -> dict[str, Any]:
    admin_auth = {
        "jwt": {
            "secret_path": "${secrets:/shop/admin-key}",
            "audience": "${ssm:/shop/admin-audience}",
            "issuer": "shop-idp",
            "algorithms": ["HS256"],
        }
    }
    return {
        "app": {
            "name": "shop",
            "packages": [package],
            "rest": {
                "docs_url": None,
                "redoc_url": None,
                "openapi_url": None,
                "auth": {
                    "jwt": {
                        "secret_path": "${secrets:/shop/jwt.path}",
                        "audience": "shop-api",
                        "issuer": "shop-idp",
                        "algorithms": ["HS256"],
                    }
                },
                "disable_routes": [{"method": "DELETE", "path": "/orders"}],
                "interfaces": {
                    "health": {
                        "prefix": "/status",
                        "routes": [
                            {
                                "use_case": f"{package}.api:ListOrders",
                                "method": "GET",
                                "path": "",
                                "public": True,
                            }
                        ],
                    }
                },
            },
        },
        "stores": {
            "default": {"backend": "sqlalchemy", "url": "${ ssm : '/shop/db-url' }"},
            "reports": {"backend": "none"},
            "settings": {"cursors": {"signing": "unsigned"}},
        },
        "sqs": {"queues": {"jobs": {"url": _QUEUE_URL}, "alerts": {"url": _ALERTS_URL}}},
        "checks": {"silenced": ["loom.cursors.E001"]},
        "lambda": {
            "handler": "entry.handler",
            "functions": {
                "public": _trigger("http", interfaces=["OrdersInterface", "health"]),
                "admin": _trigger("http", interfaces=["AdminInterface"], auth=admin_auth),
                "worker": _trigger("jobs", queue={"name": "jobs", "batch_size": 5}),
                "invoices_in": _trigger(
                    "eventbridge",
                    job="ImportInvoice",
                    identity={"subject": "svc:invoices", "roles": ["invoice_importer"]},
                    maximum_retry_attempts=1,
                ),
                "alerts": _trigger("sns", queue={"name": "alerts"}, job="ImportInvoice"),
            },
        },
    }


def _trigger(source: str, **declared: Any) -> dict[str, Any]:
    if source in {"eventbridge", "s3", "sns", "schedule"}:
        declared = {"identity": {"subject": "svc:test"}, **declared}
    return {"trigger": {"source": source, **declared}}


_JOB_SECRETS = {"secrets": ["/shop/jwt"], "ssm_parameters": ["/shop/db-url"]}


def _expected() -> dict[str, Any]:
    app_auth = {
        "jwt": {
            "algorithms": ["HS256"],
            "secret_path": "***",
            "audience": "shop-api",
            "issuer": "shop-idp",
        }
    }
    admin_auth = {
        "jwt": {
            "algorithms": ["HS256"],
            "audience": "${ssm:/shop/admin-audience}",
            "issuer": "shop-idp",
            "secret_path": "***",
        }
    }
    return {
        "manifest_version": 4,
        "environment": "production",
        "handler": "entry.handler",
        "code_path": "src",
        "queues": {
            "alerts": {"url": _ALERTS_URL, "abandoned": "dead_letter"},
            "jobs": {"url": _QUEUE_URL, "abandoned": "dead_letter"},
        },
        "functions": {
            "admin": {
                "source": "http",
                "via": None,
                "event": {
                    "routes": [{"method": "POST", "path": "/admin/purge", "public": False}],
                    "auth": admin_auth,
                },
                "secrets": ["/shop/admin-key", "/shop/jwt"],
                "ssm_parameters": ["/shop/admin-audience", "/shop/db-url"],
            },
            "alerts": {
                "source": "sns",
                "via": "sqs",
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
                "event": {
                    "routes": [
                        {"method": "GET", "path": "/orders", "public": False},
                        {"method": "GET", "path": "/orders/{order_id}", "public": True},
                        {"method": "GET", "path": "/status", "public": True},
                    ],
                    "auth": app_auth,
                },
                "secrets": ["/shop/jwt"],
                "ssm_parameters": ["/shop/db-url"],
            },
            # The worker lists app.rest.auth's secret: it resolves the whole app section.
            "worker": {
                "source": "jobs",
                "via": None,
                "event": {
                    "queue": "jobs",
                    "batch_size": 5,
                    "batching_window_s": None,
                    "max_concurrency": None,
                    "report_batch_item_failures": True,
                    "dead_letter_required": True,
                },
                "secrets": ["/shop/jwt"],
                "ssm_parameters": ["/shop/db-url"],
            },
        },
    }


@pytest.fixture
def package(monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """A unique application package name, unloaded and off the import path afterwards."""
    name = f"manifest_shop_{uuid.uuid4().hex}"
    monkeypatch.setattr(sys, "path", list(sys.path))
    yield name
    for module in [module for module in sys.modules if module.startswith(name)]:
        del sys.modules[module]


@pytest.fixture
def project(tmp_path: Path, package: str) -> Project:
    """Write the application code and a ``base.yaml`` built from the config *edit* returns."""
    code = tmp_path / "src" / package
    code.mkdir(parents=True)
    (code / "__init__.py").write_text("", encoding="utf-8")
    (code / "api.py").write_text(_API_SOURCE, encoding="utf-8")

    def write(edit: Edit = lambda config: config) -> Path:
        path = tmp_path / "base.yaml"
        path.write_text(yaml.safe_dump(edit(_config(package)), sort_keys=False), encoding="utf-8")
        return path

    return write


@pytest.fixture
def declare(project: Project, tmp_path: Path, package: str) -> Declare:
    """Write *python* into the application package; return the edit setting *key* to *value*.

    ``PACKAGE`` in either names the application package; the sibling module
    ``PACKAGE_outside``, holding models ``app.packages`` does not scan, is
    written too.
    """
    del project
    code = tmp_path / "src"

    def write(key: str | None, value: object, python: str) -> Edit:
        (code / f"{package}_outside.py").write_text(_OUTSIDE_SOURCE, encoding="utf-8")
        (code / package / "declared.py").write_text(python.replace("PACKAGE", package))
        if key is None:
            return lambda config: config
        rendered = json.loads(json.dumps(value).replace("PACKAGE", package))
        return _set(key, rendered)

    return write


def _serve_placeholders(monkeypatch: pytest.MonkeyPatch, resolve: Callable[..., str]) -> None:
    """Serve every ``secrets`` and ``ssm`` placeholder through *resolve*."""
    monkeypatch.setattr(SecretsManagerResolver, "resolve", resolve)
    monkeypatch.setattr(SsmResolver, "resolve", resolve)


def _manifest(config: Path, *options: str) -> Any:
    return runner.invoke(app, ["deploy", "manifest", "--env", "production", *options, str(config)])


_DELETE = object()


def _set(key: str, value: object) -> Edit:
    """An edit setting the dotted *key* to *value*, or deleting it for ``_DELETE``."""

    def edit(config: dict[str, Any]) -> dict[str, Any]:
        *parents, leaf = key.split(".")
        node = config
        for part in parents:
            node = node.setdefault(part, {})
        if value is _DELETE:
            del node[leaf]
        else:
            node[leaf] = value
        return config

    return edit


_JWT_SECRET = "app.rest.auth.jwt.secret_path"
_APP_AUTH = "app.rest.auth"
_TRIGGER_AUTH = "lambda.functions.admin.trigger.auth"
_WRITTEN_AUTH_CASES = pytest.mark.parametrize(
    ("auth_section", "function"),
    [(_APP_AUTH, "public"), (_TRIGGER_AUTH, "admin")],
    ids=["app", "function"],
)
_REST = "app.rest declarations"
_WORKER_ONLY = ("--function", "worker")


class TestDeployManifest:
    def test_the_manifest_describes_every_function(self, project: Project) -> None:
        result = _manifest(project())

        assert result.exit_code == 0, result.stderr
        assert json.loads(result.stdout) == _expected()

    @_WRITTEN_AUTH_CASES
    def test_production_manifest_masks_literal_keys(
        self, literal_auth_config: Path, function: str, auth_canary: str
    ) -> None:
        result = _manifest(literal_auth_config)

        assert result.exit_code == 0, result.stderr
        assert auth_canary not in result.output
        assert "silenced:" not in result.stderr
        assert (
            json.loads(result.stdout)["functions"][function]["event"]["auth"]["jwt"]["secret"]
            == "***"
        )

    @_WRITTEN_AUTH_CASES
    def test_manifest_object_holds_masked_builtins(
        self, literal_auth_config: Path, function: str
    ) -> None:
        manifest = DeployManifest.from_project(LoomProject.as_written(str(literal_auth_config)))
        auth = manifest.functions[function].event["auth"]

        assert type(auth) is dict
        assert auth["jwt"]["secret"] == "***"

    def test_empty_override_does_not_inherit_the_app_auth(self, project: Project) -> None:
        path = project(_set(_TRIGGER_AUTH, {}))

        manifest = DeployManifest.from_project(LoomProject.as_written(str(path)))

        assert manifest.functions["admin"].event["auth"] == {}
        assert manifest.functions["public"].event["auth"]["jwt"]["secret_path"] == "***"

    def test_manifest_refuses_a_blank_app_key(self, project: Project) -> None:
        result = _manifest(project(_set(f"{_APP_AUTH}.jwt.secret", "")))

        assert (result.exit_code, result.stdout) == (1, "")
        assert _APP_AUTH in result.stderr
        assert "a secret entry must not be empty" in result.stderr

    def test_manifest_refuses_scalar_app_auth(self, project: Project, auth_canary: str) -> None:
        path = project(_set(_APP_AUTH, auth_canary))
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

        first = _manifest(project())
        second = _manifest(project(reversed_order))

        assert (first.exit_code, second.exit_code) == (0, 0), first.stderr + second.stderr
        assert first.stdout == second.stdout

    def test_one_function_is_described_alone(self, project: Project) -> None:
        result = _manifest(project(), "--function", "worker")

        assert result.exit_code == 0, result.stderr
        manifest = json.loads(result.stdout)
        assert manifest["functions"] == {"worker": _expected()["functions"]["worker"]}

    def test_no_secret_or_parameter_is_resolved(
        self, project: Project, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        resolved: list[str] = []

        def record(_resolver: object, key: str, _root_: object = None) -> str:
            resolved.append(key)
            return _SENTINEL

        _serve_placeholders(monkeypatch, record)

        result = _manifest(project())

        assert result.exit_code == 0, result.stderr
        assert resolved == []
        assert _SENTINEL not in result.output

    def test_a_failing_deploy_check_prints_its_findings_and_no_manifest(
        self, project: Project
    ) -> None:
        def unsilenced(config: dict[str, Any]) -> dict[str, Any]:
            del config["checks"]
            return config

        result = _manifest(project(unsilenced))

        assert result.exit_code == 1
        assert result.stdout == ""
        assert "loom.cursors.E001" in result.stderr

    @pytest.mark.parametrize(
        ("edit", "options", "message"),
        [
            (_set("lambda.handler", _DELETE), (), "lambda.handler is missing"),
            (_set("lambda.handler", "${oc.env:HANDLER}"), (), "lambda.handler must be written"),
            (_set("lambda.handler", "entry"), (), "must be 'module.attribute'"),
            (
                _set("sqs.queues.jobs.url", "${ssm:/shop/url}"),
                (),
                "sqs.queues.jobs.url must be written",
            ),
            (
                _set("sqs.queues.jobs", _QUEUE_URL),
                (),
                "sqs.queues.jobs is a URL; write it as a mapping: {url: ",
            ),
            (_set("lambda.functions", {}), (), "declares no function to deploy"),
            (
                _set("lambda.functions.worker.trigger.queue", _DELETE),
                (),
                "worker.trigger: a jobs function must declare trigger.queue",
            ),
            (
                _set("lambda.functions.worker.trigger.queue.name", "unknown"),
                (),
                "worker.trigger.queue.name must name the queue",
            ),
            (
                _set("lambda.functions.alerts.trigger.queue.name", "unknown"),
                (),
                "alerts.trigger.queue.name must name the queue",
            ),
            (
                _set("lambda.functions.invoices_in.trigger.job", "MissingJob"),
                (),
                "'MissingJob', which is no discovered Job",
            ),
            (
                _set("lambda.functions.bad-name", _trigger("schedule", job="ImportInvoice")),
                (),
                "lambda.functions.bad-name must be named by a Python identifier",
            ),
            (
                _set("lambda.functions.función", _trigger("schedule", job="ImportInvoice")),
                (),
                "lambda.functions.función must be named by a Python identifier",
            ),
            (
                _set(_JWT_SECRET, "${secrets:${oc.env:JWT}}"),
                (),
                f"{_JWT_SECRET} nests a placeholder",
            ),
            (
                _set(_JWT_SECRET, "${ secrets : /shop/${oc.env:JWT} }"),
                (),
                f"{_JWT_SECRET} nests a placeholder",
            ),
            (_set(_JWT_SECRET, "${secrets:/shop/*}"), (), "'/shop/*' holds a wildcard"),
            (_set(_JWT_SECRET, "${ssm:/shop/key?}"), (), "'/shop/key?' holds a wildcard"),
            (
                _set("app.rest.disable_routes", [{"method": "GET", "path": "/nowhere"}]),
                (),
                "matches no route declared by a Python interface",
            ),
            (lambda config: config, ("--function", "billing"), "declares no function 'billing'"),
        ],
        ids=[
            "no-handler",
            "handler-placeholder",
            "handler-malformed",
            "queue-placeholder",
            "queue-as-bare-url",
            "no-function",
            "no-queue",
            "unknown-queue",
            "unknown-queue-on-event-trigger",
            "undiscovered-job",
            "function-name",
            "non-ascii-function-name",
            "nested",
            "nested-spaced",
            "wildcard-secret",
            "wildcard-parameter",
            "unmatched-disabled-route",
            "unknown-function",
        ],
    )
    def test_a_manifest_that_cannot_be_complete_is_refused(
        self, project: Project, edit: Edit, options: tuple[str, ...], message: str
    ) -> None:
        result = _manifest(project(edit), *options)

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
            pytest.param(
                "lambda.functions.invoices_in.trigger.job",
                "SettleInvoice",
                _UNRESOLVABLE_JOB_SOURCE,
                "lambda.functions.invoices_in",
                "SettleInvoice.execute annotations cannot be resolved "
                "(name 'InvoiceArrived' is not defined); import the names they use at runtime, "
                "not only under TYPE_CHECKING\n",
                id="unresolvable-event-trigger-job",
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

        result = _manifest(project(broken))

        assert (result.exit_code, result.stdout) == (1, "")
        assert f"{where} cannot be composed" in result.stderr
        assert message in result.stderr

    @pytest.mark.parametrize("function", ["public", "admin", "worker", "invoices_in", "alerts"])
    def test_a_broken_declaration_refuses_the_manifest_of_every_function(
        self, project: Project, declare: Declare, function: str
    ) -> None:
        broken = declare(None, None, _UNDISCOVERED_MODEL_SOURCE)

        result = _manifest(project(broken), "--function", function)

        assert (result.exit_code, result.stdout) == (1, "")
        assert f"{_REST} cannot be composed" in result.stderr

    def test_no_skip_hides_an_event_trigger_naming_no_job(self, project: Project) -> None:
        missing = _set("lambda.functions.invoices_in.trigger.job", "MissingJob")

        result = _manifest(project(missing), "--skip", "app.rest")

        assert result.exit_code == 1
        assert result.stdout == ""
        assert "'MissingJob', which is no discovered Job" in result.stderr

    @pytest.mark.parametrize(
        ("written", "named"),
        [
            ("${ secrets : /shop/spaced }", "/shop/spaced"),
            ("${secrets: '/shop/quoted' }", "/shop/quoted"),
            ('${ secrets:"/shop/json.key"}', "/shop/json"),
        ],
        ids=["spaces", "single-quotes", "double-quotes-json-tail"],
    )
    def test_a_placeholder_written_with_spaces_or_quotes_is_named(
        self, project: Project, written: str, named: str
    ) -> None:
        result = _manifest(project(_set(_JWT_SECRET, written)), "--function", "public")

        assert result.exit_code == 0, result.stderr
        assert json.loads(result.stdout)["functions"]["public"]["secrets"] == [named]

    def test_no_variable_is_read(self, project: Project, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("LEAK", _SENTINEL)
        leaking = _set(_JWT_SECRET, "${secrets:/shop/${oc.env:LEAK}}")

        result = _manifest(project(leaking))

        assert result.exit_code == 1
        assert _SENTINEL not in result.output

    def test_the_findings_go_to_stderr_and_the_manifest_alone_to_stdout(
        self, project: Project
    ) -> None:
        result = _manifest(project(_set("app.rest.docs_url", "/docs")))

        assert result.exit_code == 0, result.stderr
        assert json.loads(result.stdout)["manifest_version"] == 4
        assert "environment: production" in result.stderr
        assert "silenced: loom.cursors.E001" in result.stderr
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

        result = _manifest(project())

        assert result.exit_code == 0, result.stderr
        assert len(calls) == 1


class TestWrittenLambdaAuth:
    @pytest.mark.parametrize("auth_section", [_TRIGGER_AUTH], ids=["function"])
    @pytest.mark.parametrize("display", [repr, str, dump_config], ids=["repr", "str", "dump"])
    def test_lambda_config_displays_masked_keys(
        self, literal_auth_config: Path, auth_canary: str, display: Callable[[object], object]
    ) -> None:
        config = declared_lambda(LoomProject.as_written(str(literal_auth_config)).config)

        rendered = str(display(config))

        assert auth_canary not in rendered
        assert "***" in rendered

    @pytest.mark.parametrize("auth_section", [_TRIGGER_AUTH], ids=["function"])
    @pytest.mark.parametrize(
        "encode", [msgspec.json.encode, msgspec.to_builtins], ids=["json", "builtins"]
    )
    def test_native_serialization_refuses_written_auth(
        self, literal_auth_config: Path, auth_canary: str, encode: Callable[[object], object]
    ) -> None:
        config = declared_lambda(LoomProject.as_written(str(literal_auth_config)).config)

        with pytest.raises(TypeError, match="RedactedMap") as error:
            encode(config)

        assert auth_canary not in str(error.value)

    def test_config_decode_refuses_a_blank_trigger_key(
        self, project: Project, auth_canary: str
    ) -> None:
        auth = {"jwt": {"secret": "", "secret_path": auth_canary}}
        path = project(_set(_TRIGGER_AUTH, auth))

        with pytest.raises(
            ConfigError, match=r"a secret entry must not be empty.*trigger\.auth"
        ) as error:
            declared_lambda(LoomProject.as_written(str(path)).config)

        assert auth_canary not in str(error.value)


class TestHttpTrigger:
    def test_direct_construction_refuses_an_unwrapped_auth_mapping(self, auth_canary: str) -> None:
        raw_auth = {"jwt": {"secret": auth_canary}}

        with pytest.raises(InvalidType, match="auth must be RedactedMap") as error:
            HttpTrigger(interfaces=("OrdersInterface",), auth=cast(RedactedMap, raw_auth))

        assert auth_canary not in str(error.value)


class TestHttpFunction:
    def test_auth_section_is_derived(self) -> None:
        assert "auth_section" not in signature(HttpFunction).parameters


class TestDefaultConfigDirectory:
    def test_without_a_path_the_manifest_comes_from_the_default_directory(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        directory = tmp_path / "config"
        directory.mkdir()
        (directory / "base.yaml").write_text("app:\n  name: acme\n", encoding="utf-8")
        monkeypatch.delenv("LOOM_CONFIG_DIR", raising=False)
        monkeypatch.chdir(tmp_path)
        roots: list[Path] = []

        def build(cls: type, project: Any, function: Any = None) -> dict[str, Any]:
            roots.append(project.config_root)
            return {}

        monkeypatch.setattr("loom.cli.deploy.DeployManifest.from_project", classmethod(build))

        result = runner.invoke(app, ["deploy", "manifest", "--skip", "app.rest"])

        assert result.exit_code == 0, result.output
        assert roots == [directory.resolve()]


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


def _verify(config: Path, *options: str) -> Any:
    return runner.invoke(app, ["deploy", "verify", "--env", "production", *options, str(config)])


@pytest.fixture
def resolvable(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """The deployment's secrets and parameters, served locally; the JWT keys are files."""
    key_file = tmp_path / "jwt.key"
    key_file.write_text("a-signing-key-of-at-least-thirty-two-bytes", encoding="utf-8")
    placeholders = {
        "/shop/db-url": "sqlite+aiosqlite:///:memory:",
        "/shop/jwt.path": str(key_file),
        "/shop/admin-key": str(key_file),
        "/shop/admin-audience": "shop-admin",
    }

    def resolve(_resolver: object, key: str, _root_: object = None) -> str:
        return placeholders[key]

    _serve_placeholders(monkeypatch, resolve)


class TestDeployVerify:
    @pytest.mark.parametrize(
        ("options", "composed"),
        [
            ((), ("admin", "alerts", "invoices_in", "public", "worker")),
            (("--function", "public"), ("public",)),
        ],
        ids=("every-function", "one-function"),
    )
    def test_each_function_composes_with_its_placeholders_resolved(
        self,
        project: Project,
        resolvable: None,
        options: tuple[str, ...],
        composed: tuple[str, ...],
    ) -> None:
        result = _verify(project(), *options)

        assert result.exit_code == 0, result.stderr
        assert result.stdout.splitlines() == [
            f"lambda.functions.{name} composes" for name in composed
        ]
        assert "loom.composition.phase_ms" in result.stderr

    def test_an_unknown_function_is_refused_before_anything_resolves(
        self, project: Project
    ) -> None:
        result = _verify(project(), "--function", "billing")

        assert result.exit_code == 1
        assert "declares no function 'billing'" in result.stderr
        assert _JWT_SECRET not in result.stderr

    def test_an_observability_section_start_up_refuses_is_refused(
        self, project: Project, resolvable: None
    ) -> None:
        otel = _set("observability.otel", {"enabled": True, "export_logs": True})

        result = _verify(project(otel))

        assert result.exit_code == 1
        assert result.stdout.splitlines() == []
        assert "observability.otel.export_logs requires" in result.stderr

    def test_an_unresolvable_placeholder_is_named_by_its_key(self, project: Project) -> None:
        result = _verify(project())

        assert result.exit_code == 1
        assert result.stdout.splitlines() == []
        assert _JWT_SECRET in result.stderr

    @pytest.mark.parametrize(
        ("edit", "options", "refusal", "failing", "composed"),
        [
            (
                _set("stores.default", _DYNAMODB),
                ("--function", "catalog"),
                "Listable[Item] is not served by the repository of Item",
                "catalog",
                (),
            ),
            (
                _set("observability.prometheus.enabled", True),
                (),
                "observability.prometheus.enabled",
                "admin",
                (),
            ),
            (
                _set("lambda.functions.invoices_in.trigger.job", "MissingJob"),
                (),
                "MissingJob",
                "invoices_in",
                ("admin", "alerts", "catalog"),
            ),
        ],
        ids=("unserved-contract", "setting-lambda-refuses", "after-three-compose"),
    )
    def test_the_first_function_that_does_not_compose_stops_the_run_naming_its_refusal(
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
        catalog = _set("lambda.functions.catalog", _trigger("http", interfaces=["ItemInterface"]))
        config = project(lambda written: catalog(edit(written)))

        result = _verify(config, *options)

        assert result.exit_code == 1
        assert result.stdout.splitlines() == [
            f"lambda.functions.{name} composes" for name in composed
        ]
        assert f"lambda.functions.{failing} cannot be composed" in result.stderr
        assert refusal in result.stderr
