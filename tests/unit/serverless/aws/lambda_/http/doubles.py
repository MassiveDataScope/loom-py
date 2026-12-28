"""Doubles for named-service Lambda tests."""

from __future__ import annotations

import asyncio
import sys
from collections.abc import Awaitable, Mapping, Sequence
from contextlib import ExitStack
from copy import deepcopy
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any, ClassVar, Self, TypedDict, Unpack, cast

import msgspec
import pytest
import uvicorn
import yaml
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from starlette.types import ASGIApp, Message, Receive, Scope, Send
from typer.testing import CliRunner, Result

from loom.cli.app import app as cli_app
from loom.composition import Runtime, create_app
from loom.core.config import ConfigResolver
from loom.core.di.container import LoomContainer
from loom.core.di.installer import ConfiguredInstaller
from loom.http.auth.abc import Authenticator
from loom.http.auth.errors import AuthenticationUnavailable
from loom.http.auth.middleware import RequestCaller
from loom.http.middleware import RequestMiddleware
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.serverless.aws.lambda_.triggers.http import LambdaHTTPHandler
from loom.testing import LambdaTestClient
from tests.helpers.auth_installer import CUSTOM_AUTH, AuthInstaller
from tests.helpers.authenticators import SUBJECT_HEADER
from tests.helpers.lambda_jobs import jobs_queue as jobs_queue_section
from tests.helpers.lambda_services import lambda_service
from tests.helpers.package_writer import ScanPackage
from tests.unit.serverless.aws.lambda_.http._clients import (
    Client,
    JwtAuthorizer,
    LambdaProject,
    driven_by,
    lambda_client,
)
from tests.unit.serverless.aws.lambda_.http._contract_app import (
    AUDIENCE,
    ISSUER,
    ListItems,
    write_contract_project,
)


@dataclass(frozen=True, slots=True)
class DefaultsCase:
    """Input settings and declared interfaces of an application defaults case."""

    defaults: Mapping[str, object]
    has_cursor_codec: bool = True
    interfaces: tuple[str, ...] = ("items",)

    def write(self, directory: Path) -> str:
        """Write the chosen interfaces and defaults as a deployment config."""
        module = ListItems.__module__
        route = {"use_case": f"{module}:ListItems", "method": "GET", "expose_profile": True}
        interfaces = {
            "items": {"prefix": "/items", "routes": [{**route, "path": "/"}]},
            "local": {
                "prefix": "/local",
                "pagination_mode": "offset",
                "allow_pagination_override": True,
                "profile_default": "interface",
                "allowed_profiles": ["interface"],
                "routes": [
                    {**route, "path": "/"},
                    {
                        **route,
                        "path": "/special",
                        "pagination_mode": "cursor",
                        "allow_pagination_override": False,
                        "profile_default": "route",
                        "allowed_profiles": ["route"],
                    },
                ],
            },
            "offset": {
                "prefix": "/offset",
                "routes": [{**route, "path": "/", "pagination_mode": "offset"}],
            },
        }
        stores = {
            "default": {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///"},
            "settings": {"cursors": {"signing": "ephemeral"}} if self.has_cursor_codec else {},
        }
        app = {
            "name": "defaults",
            "packages": [module],
            "job_service": "inline",
            "rest": {
                "defaults": dict(self.defaults),
                "interfaces": {name: interfaces[name] for name in self.interfaces},
            },
        }
        path = directory / "app.yaml"
        path.write_text(yaml.safe_dump({"app": app, "stores": stores}), encoding="utf-8")
        return str(path)


class ContractOptions(TypedDict, total=False):
    agents: tuple[str, ...]
    health_route: bool
    observability: Mapping[str, object]
    sql: Mapping[str, object]


class ContractProject:
    def __init__(self, directories: pytest.TempPathFactory) -> None:
        self._directories = directories

    def __call__(self, **options: Unpack[ContractOptions]) -> str:
        return write_contract_project(self._directories.mktemp("contract"), **options)

    def steps(self, config_path: str) -> list[tuple[str, str | int]]:
        config = yaml.safe_load(Path(config_path).read_text(encoding="utf-8"))
        return sys.modules[config["app"]["packages"][0]].REQUEST_STEPS


class OpenLambda:
    def __init__(self, project: ContractProject, stack: ExitStack) -> None:
        self._project = project
        self._stack = stack

    def __call__(self, **options: Unpack[ContractOptions]) -> LambdaProject:
        config = self._project(**options)
        handler = cast(
            LambdaHTTPHandler, create_app(config, runtime=LambdaRuntime(), environment="test")
        )
        self._stack.callback(handler.close)
        return LambdaProject(config, handler)


class OpenHTTP:
    def __init__(self, stack: ExitStack) -> None:
        self._stack = stack

    def __call__(self, entry: str, config: str) -> Client:
        with pytest.MonkeyPatch.context() as env:
            env.setenv("LOOM__APP__ENTRY", entry)
            app = create_app(config, environment="test")
        if isinstance(app, FastAPI):
            return driven_by(self._stack.enter_context(TestClient(app)))
        assert isinstance(app, LambdaHTTPHandler)
        self._stack.callback(app.close)
        return lambda_client(app)


class ServeOptions(TypedDict, total=False):
    environment: str
    resolvers: Sequence[ConfigResolver]
    runtime: Runtime[object]


class Serve:
    def __init__(self, stack: ExitStack) -> None:
        self._stack = stack

    def __call__(self, path: str, **options: Unpack[ServeOptions]) -> object:
        options.setdefault("environment", "test")
        handler = create_app(path, **options)
        close = getattr(handler, "close", None)
        if close is not None:
            self._stack.callback(close)
        return handler


class RecordingMiddleware:
    events: list[tuple[str, str | int]] = []
    constructed: list[str] = []
    installed: list[str] = []
    settings_seen: list[str] = []
    label: str

    def __init__(self, app: ASGIApp) -> None:
        self._app = app
        self.constructed.append(self.label)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        subject = await self.subject(scope)
        self.events.append((f"{self.label} in", subject))

        await self._app(scope, receive, partial(self.record_response_start, send))
        self.events.append((f"{self.label} out", subject))

    async def record_response_start(self, send: Send, message: Message) -> None:
        if message["type"] == "http.response.start":
            self.events.append((f"{self.label} response", message["status"]))
        await send(message)

    async def subject(self, scope: Scope) -> str:
        return (await RequestCaller.from_scope(scope).identity()).subject


class MiddlewareA(RecordingMiddleware):
    label = "A"


class MiddlewareB(RecordingMiddleware):
    label = "B"


class MiddlewareWithOption(MiddlewareB):
    def __init__(self, app: ASGIApp, option: str) -> None:
        super().__init__(app)
        self.settings_seen.append(option)


class PassiveMiddleware(RecordingMiddleware):
    label = "passive"

    async def subject(self, scope: Scope) -> str:
        return ""


class ReplacingMiddleware(RecordingMiddleware):
    label = "replace"

    async def subject(self, scope: Scope) -> str:
        scope["headers"] = [
            (key, value) for key, value in scope["headers"] if key != SUBJECT_HEADER.encode()
        ]
        return await super().subject(scope)


class OutageMiddleware(RecordingMiddleware):
    label = "outage"

    async def subject(self, scope: Scope) -> str:
        try:
            return await super().subject(scope)
        except AuthenticationUnavailable:
            return "unavailable"


class MiddlewareSettings(msgspec.Struct, frozen=True):
    option: str


class MiddlewareAProvider(RequestMiddleware):
    name = "a"

    def install(self, container: LoomContainer) -> None:
        RecordingMiddleware.installed.append(self.name)
        super().install(container)

    def wrap(self, app: ASGIApp) -> ASGIApp:
        return MiddlewareA(app)


class MiddlewareBProvider(ConfiguredInstaller[MiddlewareSettings], RequestMiddleware):
    name = "b"
    section = "orders.middleware"
    settings_type = MiddlewareSettings

    def wrap(self, app: ASGIApp) -> ASGIApp:
        return MiddlewareWithOption(app, self.settings.option)


class DuplicateMiddlewareProvider(MiddlewareBProvider):
    pass


class NamelessMiddlewareProvider(RequestMiddleware):
    def wrap(self, app: ASGIApp) -> ASGIApp:
        return app


class NonStringNameProvider(NamelessMiddlewareProvider):
    name = cast(str, [])


class InvalidMiddlewareProvider(RequestMiddleware):
    name = "result"
    result: object

    def wrap(self, app: ASGIApp) -> ASGIApp:
        return cast(ASGIApp, self.result)


class NullResultProvider(InvalidMiddlewareProvider):
    result = None


class NonCallableResultProvider(InvalidMiddlewareProvider):
    result = "not callable"


class WrongArityResultProvider(InvalidMiddlewareProvider):
    result = staticmethod(list.append)


class UninspectableResultProvider(InvalidMiddlewareProvider):
    result = staticmethod(getattr)


class RaisingMiddlewareProvider(RequestMiddleware):
    name = "result"

    def wrap(self, app: ASGIApp) -> ASGIApp:
        RecordingMiddleware.constructed.append(self.name)
        raise RuntimeError("bad setting")


class VoidApp:
    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    def __call__(self, scope: Scope, receive: Receive, send: Send) -> Awaitable[None]:
        return self._app(scope, receive, send)


class ProbeProvider(RequestMiddleware):
    name = "probe"
    wrapper: ClassVar[type[RecordingMiddleware] | type[VoidApp]]

    def wrap(self, app: ASGIApp) -> ASGIApp:
        return self.wrapper(app)


class SynchronousMiddlewareProvider(ProbeProvider):
    wrapper = VoidApp


class PassiveMiddlewareProvider(ProbeProvider):
    wrapper = PassiveMiddleware


class ReplacingMiddlewareProvider(ProbeProvider):
    wrapper = ReplacingMiddleware


class OutageMiddlewareProvider(ProbeProvider):
    wrapper = OutageMiddleware


class LifespanStartup:
    """Run Uvicorn's startup protocol without opening a listening socket."""

    should_exit = False

    def __call__(self, app: str, **options: Any) -> None:
        config = uvicorn.Config(app, **options)
        config.load()
        lifespan = config.lifespan_class(config)
        asyncio.run(lifespan.startup())
        self.should_exit = lifespan.should_exit


class NotFoundHandler:
    async def __call__(self, request: Request, error: Exception) -> JSONResponse:
        return JSONResponse({"detail": "custom not found"}, status_code=409)


class MiddlewareCheck:
    def __init__(self, runner: CliRunner) -> None:
        self._runner = runner

    def __call__(self, path: str) -> Result:
        return self._runner.invoke(
            cli_app,
            ["check", "--deploy", "--env", "test", "--skip", "stores.settings.cursors", path],
        )


class MiddlewareConfig:
    def __init__(
        self,
        project: ContractProject,
        scan: ScanPackage,
        auth: AuthInstaller,
        default_authenticator: Authenticator,
    ) -> None:
        self._project = project
        self._scan = scan
        self._auth = auth
        self._default_authenticator = default_authenticator

    def __call__(
        self,
        names: Sequence[str],
        *,
        providers: Sequence[type[RequestMiddleware]] = (),
        option: object = "configured",
        authenticator: Authenticator | None = None,
    ) -> str:
        path = Path(self._project())
        config = yaml.safe_load(path.read_text(encoding="utf-8"))
        config["app"]["rest"]["middleware"] = list(names)
        config["app"]["rest"]["auth"] = CUSTOM_AUTH
        config["app"]["packages"].extend(
            (
                self._scan(MiddlewareAProvider, MiddlewareBProvider, *providers),
                self._auth.package(authenticator or self._default_authenticator),
            )
        )
        config["orders"] = {"middleware": {"option": option}}
        path.write_text(yaml.safe_dump(config), encoding="utf-8")
        return str(path)


class HttpTriggerOptions(TypedDict, total=False):
    auth: Mapping[str, object]


class NamedProject:
    """One contract project's YAML and folder, mutated by named-service tests."""

    def __init__(self, config: dict[str, Any], path: Path) -> None:
        self.config = config
        self.path = path

    @staticmethod
    def http(*interfaces: str, **options: Unpack[HttpTriggerOptions]) -> dict[str, object]:
        """Build a service declaration with an HTTP trigger, opening the application's JWT key."""
        service = lambda_service({"source": "http", "interfaces": list(interfaces), **options})
        return {**service, "secrets": ["jwt"]}

    def save(self, *, packages: tuple[str, ...] = ()) -> str:
        config = {
            **self.config,
            "app": {**self.config["app"], "packages": [*self.config["app"]["packages"], *packages]},
        }
        self.path.write_text(yaml.safe_dump(config), encoding="utf-8")
        return str(self.path)

    def silence_cursor_check(self) -> Self:
        self.config["checks"] = {"silenced": ["loom.cursors.E001"]}
        return self

    def jobs_queue(self) -> Self:
        self.config.update(jobs_queue_section())
        return self

    def yaml_catalog(self) -> Self:
        module = str(self.config["app"]["packages"][0])
        route = {"use_case": f"{module}:GetItem", "method": "GET", "path": "/{item_id}"}
        self.config["app"]["rest"]["interfaces"] = {
            "catalog": {"prefix": "/yaml", "routes": [route]}
        }
        return self

    def disable(self, method: str, route: str) -> Self:
        self.config["app"]["rest"]["disable_routes"] = [{"method": method, "path": route}]
        return self

    def _add_package(self, name: str, source: str) -> Self:
        package = self.path.parent / name
        package.mkdir()
        package.joinpath("__init__.py").write_text(source, encoding="utf-8")
        self.config["app"]["packages"].append(name)
        return self

    def manifest_discovery(self) -> Self:
        module = str(self.config["app"]["packages"][0])
        return self._add_package(
            "lambda_manifest",
            f"from {module} import Item, ItemInterface\n"
            "MODELS = [Item]\nINTERFACES = [ItemInterface]\nJOBS = []\n",
        )

    def second_item_interface(self) -> Self:
        return self._add_package(
            "other_contract",
            "from loom.core.use_case.use_case import UseCase\n"
            "from loom.rest.model import RestInterface, RestRoute\n"
            "class OtherPing(UseCase[object, str]):\n"
            "    async def execute(self) -> str:\n"
            "        return 'pong'\n"
            "class ItemInterface(RestInterface[object]):\n"
            "    prefix = '/other'\n"
            "    routes = (RestRoute(use_case=OtherPing, method='GET', path='/'),)\n",
        )

    def auth_through_secret(self, service: str, key_file: str) -> Self:
        """Give *service* a JWT key of its own, ``<service>_jwt``, kept in *key_file*."""
        name = f"{service}_jwt"
        self.config.setdefault("secrets", {})[name] = {"file": key_file}
        self.config["services"][service]["secrets"].append(name)
        jwt_auth = dict(self.config["app"]["rest"]["auth"]["jwt"], secret=f"${{secrets:{name}}}")
        self.config["services"][service]["trigger"]["auth"] = {"jwt": jwt_auth}
        return self


class OpenNamedProject:
    def __init__(self, project: ContractProject) -> None:
        self._project = project

    def __call__(self, entry: str, services: Mapping[str, object]) -> NamedProject:
        path = Path(self._project())
        config = yaml.safe_load(path.read_text(encoding="utf-8"))
        config["app"]["entry"] = entry
        config["services"] = deepcopy(dict(services))
        return NamedProject(config, path)


ITEM_HTTP = NamedProject.http("ItemInterface")
PUBLIC_AND_ADMIN = {
    "public_api": ITEM_HTTP,
    "admin_api": NamedProject.http("OpsInterface"),
}
ITEM_ONLY = {"public_api": ITEM_HTTP}
OK_HEADERS = {SUBJECT_HEADER: "tester"}

GATEWAY_AUTH = {
    "api_gateway": {
        "issuer": ISSUER,
        "audience": AUDIENCE,
        "subject_claim": "person_id",
        "roles_claim": "role",
    }
}


@dataclass(frozen=True, slots=True)
class ServeBehindAuthorizer:
    """Serve *config* in production behind an authorizer that verified a token with *claims*.

    ``None`` stands for a route without an authorizer.
    """

    serve: Serve
    config: str

    def __call__(self, claims: Mapping[str, str] | None) -> Client:
        handler = cast(LambdaHTTPHandler, self.serve(self.config, environment="production"))
        if claims is None:
            return lambda_client(handler)
        verified = {"iss": ISSUER, "aud": AUDIENCE, "person_id": "person-1", **claims}
        return driven_by(LambdaTestClient(JwtAuthorizer(handler, verified)))


REST_DEFAULTS = {
    "pagination_mode": "cursor",
    "allow_pagination_override": False,
    "profile_default": "global",
    "allowed_profiles": ["global"],
    "max_limit": 7,
}
