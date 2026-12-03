"""One configuration, several Lambdas: ``app.entry`` and ``lambda.functions``."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi import FastAPI

from loom.composition import create_app
from loom.core.checks import DeployCheckError
from loom.core.config import ConfigError
from loom.core.identity import Identity
from loom.rest.auth import RequestCredentials
from loom.rest.compiler import InterfaceCompilationError
from loom.rest.fastapi import FastAPIRuntime
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.serverless.aws.lambda_.triggers.http import LambdaHTTPHandler
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.lambda_jobs import jobs_queue, jobs_trigger
from tests.unit.serverless.aws.lambda_.http._clients import lambda_client
from tests.unit.serverless.aws.lambda_.http._contract_app import bearer

pytestmark = pytest.mark.filterwarnings("ignore:No function of lambda.functions serves")

_TEST = "test"


def _http(*interfaces: str, **options: Any) -> dict[str, Any]:
    return {"trigger": {"source": "http", "interfaces": list(interfaces), **options}}


_PUBLIC_AND_ADMIN = {"public_api": _http("ItemInterface"), "admin_api": _http("OpsInterface")}

Edit = Callable[[dict[str, Any], Path], None]


@pytest.fixture
def project(contract_project: Callable[..., str]) -> Callable[..., str]:
    """Write the contract project with *entry*, *functions* and any further edits."""

    def write(entry: str, functions: dict[str, Any], *edits: Edit) -> str:
        path = Path(contract_project())
        config = yaml.safe_load(path.read_text(encoding="utf-8"))
        config["app"]["entry"] = entry
        config["lambda"] = {"functions": functions}
        for edit in edits:
            edit(config, path.parent)
        path.write_text(yaml.safe_dump(config), encoding="utf-8")
        return str(path)

    return write


@pytest.fixture
def serve() -> Iterator[Callable[..., Any]]:
    """Compose from configuration alone; close every handler after the test."""
    closes: list[Callable[[], None]] = []

    def compose(path: str, **options: Any) -> Any:
        handler = create_app(path, **{"environment": _TEST, **options})
        close = getattr(handler, "close", None)
        if close is not None:
            closes.append(close)
        return handler

    yield compose
    for close in closes:
        close()


def _jobs_queue(config: dict[str, Any], _root: Path) -> None:
    config.update(jobs_queue())


def _module_of(config: dict[str, Any]) -> str:
    return str(config["app"]["packages"][0])


def _yaml_catalog(config: dict[str, Any], _root: Path) -> None:
    route = {"use_case": f"{_module_of(config)}:GetItem", "method": "GET", "path": "/{item_id}"}
    config["app"]["rest"]["interfaces"] = {"catalog": {"prefix": "/yaml", "routes": [route]}}


class _HeaderAuthenticator:
    """Authenticates exactly the requests carrying ``x-test: ok``."""

    name = "test"
    provides_roles = True

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        if credentials.headers.get("x-test") != "ok":
            return None
        return Identity(subject="tester", mechanism=self.name)


_OK = {"x-test": "ok"}


def _disable(method: str, route: str) -> Edit:
    def edit(config: dict[str, Any], _root: Path) -> None:
        config["app"]["rest"]["disable_routes"] = [{"method": method, "path": route}]

    return edit


def _manifest_discovery(config: dict[str, Any], root: Path) -> None:
    package = root / "lambda_manifest"
    package.mkdir()
    package.joinpath("__init__.py").write_text(
        f"from {_module_of(config)} import Item, ItemInterface\n"
        "MODELS = [Item]\nINTERFACES = [ItemInterface]\nJOBS = []\n",
        encoding="utf-8",
    )
    config["app"]["packages"].append("lambda_manifest")


def _second_item_interface(config: dict[str, Any], root: Path) -> None:
    package = root / "other_contract"
    package.mkdir()
    package.joinpath("__init__.py").write_text(
        "from loom.rest.model import RestInterface\n"
        "class ItemInterface(RestInterface[object]):\n"
        "    prefix = '/other'\n"
        "    routes = ()\n",
        encoding="utf-8",
    )
    config["app"]["packages"].append("other_contract")


_ITEM_ONLY = {"public_api": _http("ItemInterface")}


class _Secrets:
    """Serves ``${secret:<function>}`` as the contract key's path, recording each lookup."""

    name = "secret"

    def __init__(self) -> None:
        self.read: list[str] = []
        self.path = ""

    def resolve(self, key: str) -> object:
        self.read.append(key)
        return self.path


def _auth_through_secret(function: str) -> Edit:
    def edit(config: dict[str, Any], root: Path) -> None:
        jwt_auth = dict(config["app"]["rest"]["auth"]["jwt"], secret_path=f"${{secret:{function}}}")
        config["lambda"]["functions"][function]["trigger"]["auth"] = {"jwt": jwt_auth}

    return edit


class TestNamedFunctions:
    def test_a_dynamodb_function_serves_records_with_a_sibling_interface(
        self, dynamodb_sibling_project: str, serve: Callable[..., Any]
    ) -> None:
        call = lambda_client(serve(dynamodb_sibling_project))

        reply = call("GET", "/records/12")

        assert (reply.status, reply.json()) == (200, {"id": 12, "name": "Sample"})

    def test_an_http_function_serves_only_its_interfaces(
        self, project: Callable[..., str], serve: Callable[..., Any]
    ) -> None:
        call = lambda_client(serve(project("public_api", _PUBLIC_AND_ADMIN)))

        assert call("GET", "/items/12", headers=bearer("alice")).status == 200
        assert call("GET", "/ops/admin", headers=bearer("alice", "admin")).status == 404

    def test_a_yaml_interface_is_named_by_its_key(
        self, project: Callable[..., str], serve: Callable[..., Any]
    ) -> None:
        path = project("public_api", {"public_api": _http("catalog")}, _yaml_catalog)

        call = lambda_client(serve(path))

        assert call("GET", "/yaml/12", headers=bearer("alice")).status == 200
        assert call("GET", "/items/12", headers=bearer("alice")).status == 404

    def test_the_entry_variable_selects_the_function_in_production(
        self,
        project: Callable[..., str],
        serve: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def silence_cursor_check(config: dict[str, Any], _root: Path) -> None:
            config["checks"] = {"silenced": ["loom.cursors.E001"]}

        path = project("public_api", _PUBLIC_AND_ADMIN, silence_cursor_check)
        monkeypatch.setenv("LOOM__APP__ENTRY", "admin_api")

        call = lambda_client(serve(path, environment="production"))

        assert call("GET", "/items/12", headers=bearer("alice")).status == 404
        assert call("GET", "/ops/admin", headers=bearer("alice", "admin")).status == 200

    def test_a_function_authenticating_no_caller_stops_startup_in_production(
        self, project: Callable[..., str], serve: Callable[..., Any]
    ) -> None:
        def silence_cursor_check(config: dict[str, Any], _root: Path) -> None:
            config["checks"] = {"silenced": ["loom.cursors.E001"]}

        functions = {"public_api": _http("ItemInterface", auth={})}
        path = project("public_api", functions, silence_cursor_check)

        with pytest.raises(DeployCheckError, match="lambda.functions.public_api.trigger.auth"):
            serve(path, environment="production")

    @pytest.mark.parametrize(
        ("auth", "in_code", "headers", "status"),
        [
            pytest.param(None, False, {}, 401, id="application-jwt-applies"),
            pytest.param({}, False, {}, 200, id="function-without-authentication"),
            pytest.param({"custom": True}, True, _OK, 200, id="code-authenticates"),
            pytest.param({"custom": True}, True, {}, 401, id="code-refuses"),
        ],
    )
    def test_a_function_auth_replaces_the_application_auth(
        self,
        project: Callable[..., str],
        serve: Callable[..., Any],
        auth: dict[str, Any] | None,
        in_code: bool,
        headers: dict[str, str],
        status: int,
    ) -> None:
        function = _http("ItemInterface") if auth is None else _http("ItemInterface", auth=auth)
        path = project("public_api", {"public_api": function})
        authenticator = _HeaderAuthenticator() if in_code else None
        adapter = LambdaRuntime(function="public_api", authenticator=authenticator)

        reply = lambda_client(serve(path, runtime=adapter))("GET", "/items/12", headers=headers)

        assert reply.status == status

    def test_the_entry_selects_the_function_of_a_runtime_built_in_code(
        self,
        project: Callable[..., str],
        serve: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        functions = {
            "public_api": _http("ItemInterface", auth={"custom": True}),
            "admin_api": _http("OpsInterface"),
        }
        path = project("admin_api", functions)
        monkeypatch.setenv("LOOM__APP__ENTRY", "public_api")
        adapter = LambdaRuntime(authenticator=_HeaderAuthenticator())

        call = lambda_client(serve(path, runtime=adapter))

        assert call("GET", "/items/12", headers=_OK).status == 200
        assert call("GET", "/ops/admin", headers=_OK).status == 404

    def test_a_route_disabled_in_another_function_still_composes(
        self, project: Callable[..., str], serve: Callable[..., Any]
    ) -> None:
        path = project("public_api", _PUBLIC_AND_ADMIN, _disable("GET", "/ops/explode"))

        call = lambda_client(serve(path))

        assert call("GET", "/items/12", headers=bearer("alice")).status == 200

    def test_a_disabled_route_no_function_declares_is_refused(
        self, project: Callable[..., str], serve: Callable[..., Any]
    ) -> None:
        path = project("public_api", _PUBLIC_AND_ADMIN, _disable("GET", "/ops/nowhere"))

        with pytest.raises(InterfaceCompilationError, match="matches no route"):
            serve(path)

    def test_an_explicit_runtime_wins_over_the_entry(
        self, project: Callable[..., str], serve: Callable[..., Any]
    ) -> None:
        path = project("no_such_function", {})

        assert isinstance(serve(path, runtime=FastAPIRuntime()), FastAPI)

    @pytest.mark.parametrize(
        ("entry", "built"), [("fastapi", FastAPI), ("lambda", LambdaHTTPHandler)]
    )
    def test_a_built_in_http_entry_selects_its_runtime(
        self, project: Callable[..., str], serve: Callable[..., Any], entry: str, built: type
    ) -> None:
        assert isinstance(serve(project(entry, {})), built)

    def test_an_sqs_entry_serves_the_jobs(
        self, project: Callable[..., str], serve: Callable[..., Any], island: FakeAwsIsland
    ) -> None:
        worker = {"trigger": jobs_trigger()}
        path = project("worker", {"worker": worker}, _manifest_discovery, _jobs_queue)

        handler = serve(path)

        assert handler({"Records": []}, None) == {"batchItemFailures": []}

    def test_an_interface_no_function_serves_is_warned_about(
        self, project: Callable[..., str], serve: Callable[..., Any]
    ) -> None:
        path = project("public_api", {"public_api": _http("ItemInterface")})

        with pytest.warns(UserWarning, match="serves OpsInterface"):
            serve(path)

    @pytest.mark.parametrize(
        ("entry", "functions", "edits", "function", "message"),
        [
            pytest.param(
                "public_api",
                {"public_api": _http("MissingInterface")},
                (),
                None,
                "'MissingInterface': no discovered RestInterface",
                id="unknown-interface",
            ),
            pytest.param(
                "public_api",
                _ITEM_ONLY,
                (_second_item_interface,),
                None,
                "'ItemInterface', which is ambiguous",
                id="ambiguous-interface",
            ),
            pytest.param(
                "public_api",
                {"public_api": _http("ItemInterface"), "other": _http("ItemInterface")},
                (),
                None,
                r"'ItemInterface' is served by both lambda\.functions\.(other|public_api) and",
                id="interface-in-two-functions",
            ),
            pytest.param(
                "public_api",
                {"public_api": _http("ItemInterface", queue="orders")},
                (),
                None,
                "unknown field `queue`",
                id="http-with-a-queue",
            ),
            pytest.param(
                "public_api",
                {"public_api": {}},
                (),
                None,
                "missing required field `trigger`",
                id="neither",
            ),
            pytest.param(
                "worker",
                {"worker": {"trigger": {"source": "jobs", "auth": {}}}},
                (),
                None,
                "unknown field `auth`",
                id="auth-on-jobs",
            ),
            pytest.param(
                "missing",
                _ITEM_ONLY,
                (),
                None,
                r"declares no function 'missing' \(declared: public_api\)",
                id="undeclared-entry",
            ),
            pytest.param(
                "lambda",
                _ITEM_ONLY,
                (),
                "typo",
                r"declares no function 'typo'",
                id="http-adapter-on-undeclared-function",
            ),
        ],
    )
    def test_a_misdeclared_function_fails_at_startup(
        self,
        project: Callable[..., str],
        serve: Callable[..., Any],
        entry: str,
        functions: dict[str, Any],
        edits: tuple[Edit, ...],
        function: str | None,
        message: str,
    ) -> None:
        path = project(entry, functions, *edits)
        options = {} if function is None else {"runtime": LambdaRuntime(function=function)}

        with pytest.raises(ConfigError, match=message):
            serve(path, **options)

    def test_without_an_entry_create_app_needs_a_runtime(
        self, contract_project: Callable[..., str], serve: Callable[..., Any]
    ) -> None:
        path = contract_project()

        with pytest.raises(ConfigError, match="runtime= or app.entry"):
            serve(path)

    @pytest.mark.parametrize(
        ("entry", "read"),
        [pytest.param("public_api", [], id="another-function"), ("admin_api", ["admin_api"])],
    )
    def test_a_function_resolves_only_its_own_secrets(
        self, project: Callable[..., str], serve: Callable[..., Any], entry: str, read: list[str]
    ) -> None:
        secrets = _Secrets()
        path = project(entry, _PUBLIC_AND_ADMIN, _auth_through_secret("admin_api"))
        secrets.path = str(Path(path).parent / "jwt.key")

        serve(path, resolvers=[secrets])

        assert secrets.read == read
