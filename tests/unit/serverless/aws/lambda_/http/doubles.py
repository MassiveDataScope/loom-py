"""Doubles for named-function Lambda tests."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol, Self, TypedDict, Unpack

import yaml
from starlette.types import ASGIApp, Receive, Scope, Send

from loom.composition import Runtime
from loom.core.config import ConfigResolver
from loom.core.identity import Identity, current_identity
from loom.http.auth.abc import RequestCredentials
from loom.testing import make
from tests.helpers.lambda_jobs import jobs_queue as jobs_queue_section
from tests.unit.serverless.aws.lambda_.http._clients import LambdaProject
from tests.unit.serverless.aws.lambda_.http._contract_app import ListItems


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
    exclude_paths: tuple[str, ...] | None
    health_route: bool
    observability: Mapping[str, object]
    sql: Mapping[str, object]


class ContractProject(Protocol):
    def __call__(self, **options: Unpack[ContractOptions]) -> str: ...


class OpenLambda(Protocol):
    def __call__(self, **options: Unpack[ContractOptions]) -> LambdaProject: ...


class ServeOptions(TypedDict, total=False):
    environment: str
    resolvers: Sequence[ConfigResolver]
    runtime: Runtime[object]


class Serve(Protocol):
    def __call__(self, path: str, **options: Unpack[ServeOptions]) -> object: ...


class HeaderAuthenticator:
    """Authenticates exactly the requests carrying ``x-test: ok``."""

    name = "test"
    provides_roles = True

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        if credentials.headers.get("x-test") != "ok":
            return None
        return make(Identity, subject="tester", mechanism=self.name)


class RecordingMiddleware:
    events: list[tuple[str, str]] = []
    constructed: list[str] = []
    label: str

    def __init__(self, app: ASGIApp) -> None:
        self._app = app
        self.constructed.append(self.label)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            self.events.append((f"{self.label} in", current_identity().subject))
        await self._app(scope, receive, send)
        if scope["type"] == "http":
            self.events.append((f"{self.label} out", current_identity().subject))

    @classmethod
    def reference(cls) -> str:
        return f"{cls.__module__}:{cls.__name__}"


class MiddlewareA(RecordingMiddleware):
    label = "A"


class MiddlewareB(RecordingMiddleware):
    label = "B"


class MiddlewareWithOption(MiddlewareA):
    def __init__(self, app: ASGIApp, option: str) -> None:
        self.label = option
        super().__init__(app)


class FunctionSecrets:
    """Serves ``${secret:<function>}`` as the contract key's path, recording each lookup."""

    name = "secret"

    def __init__(self) -> None:
        self.read: list[str] = []
        self.path = ""

    def resolve(self, key: str) -> object:
        self.read.append(key)
        return self.path


class HttpTriggerOptions(TypedDict, total=False):
    auth: Mapping[str, object]


class NamedProject:
    """One contract project's YAML and folder, mutated by named-function tests."""

    def __init__(self, config: dict[str, Any], path: Path) -> None:
        self.config = config
        self.path = path

    @staticmethod
    def http(*interfaces: str, **options: Unpack[HttpTriggerOptions]) -> dict[str, object]:
        """Build a function declaration with an HTTP trigger."""
        return {"trigger": {"source": "http", "interfaces": list(interfaces), **options}}

    def save(self) -> str:
        self.path.write_text(yaml.safe_dump(self.config), encoding="utf-8")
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

    def auth_through_secret(self, function: str) -> Self:
        jwt_auth = dict(
            self.config["app"]["rest"]["auth"]["jwt"], secret_path=f"${{secret:{function}}}"
        )
        self.config["lambda"]["functions"][function]["trigger"]["auth"] = {"jwt": jwt_auth}
        return self


class OpenNamedProject(Protocol):
    def __call__(self, entry: str, functions: Mapping[str, object]) -> NamedProject: ...


ITEM_HTTP = NamedProject.http("ItemInterface")
PUBLIC_AND_ADMIN = {
    "public_api": ITEM_HTTP,
    "admin_api": NamedProject.http("OpsInterface"),
}
ITEM_ONLY = {"public_api": ITEM_HTTP}
OK_HEADERS = {"x-test": "ok"}


REST_DEFAULTS = {
    "pagination_mode": "cursor",
    "allow_pagination_override": False,
    "profile_default": "global",
    "allowed_profiles": ["global"],
    "max_limit": 7,
}
