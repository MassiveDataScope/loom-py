"""A discoverable application exercising every HTTP outcome the adapters must agree on."""

from __future__ import annotations

import asyncio
import importlib
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import jwt
import yaml

from loom.core.stores.repository.query import QuerySpec
from loom.core.use_case.use_case import UseCase

SECRET = "contract-suite-secret-of-at-least-32-bytes"
AUDIENCE = "loom-api"
ISSUER = "loom-contract-idp"
PUBLIC_PATH = "/public/whoami"
ORIGIN = "https://app.example"
MAX_BODY_BYTES = 256

_APP_SOURCE = '''\
"""Routes for the HTTP contract suite."""

from __future__ import annotations

import asyncio
from typing import Any

from loom.core.command import Command
from loom.core.errors import ForeignSessionError, NotFound
from loom.core.identity import IdentityContext
from loom.core.model import BaseModel, ColumnField
from loom.core.use_case.markers import Input
from loom.core.use_case.use_case import UseCase
from loom.http.auth.errors import AuthenticationUnavailable
from loom.rest.model import RestInterface, RestRoute
from loom.testing import make

SEEN: list[tuple[asyncio.AbstractEventLoop, object]] = []
REQUEST_STEPS: list[tuple[str, str | int]] = []


class Item(BaseModel):
    __tablename__ = "contract_items"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=50)


class NewItem(Command, frozen=True):
    name: str


class GetItem(UseCase[Item, dict[str, Any]]):
    async def execute(self, item_id: int) -> dict[str, Any]:
        REQUEST_STEPS.append(("handler", ""))
        if item_id == 404:
            raise NotFound("Item", id=item_id)
        return {"id": item_id, "type": type(item_id).__name__}


class CreateItem(UseCase[Item, dict[str, Any]]):
    async def execute(self, cmd: NewItem = Input()) -> dict[str, Any]:
        return {"name": cmd.name}


class Explode(UseCase[Item, str]):
    async def execute(self) -> str:
        raise RuntimeError("the database is on fire")


class Leak(UseCase[Item, str]):
    async def execute(self) -> str:
        raise ForeignSessionError("store 'orders' (postgresql://db.internal:5432/orders)")


class Unavailable(UseCase[Item, str]):
    async def execute(self) -> str:
        raise AuthenticationUnavailable("https://idp.internal/jwks is unreachable")


class AdminOnly(UseCase[Item, str]):
    async def execute(self) -> str:
        return "granted"


class AdminLevel(UseCase[Item, int]):
    async def execute(self, level: int) -> int:
        return level


class WhoAmI(UseCase[Item, dict[str, Any]]):
    async def execute(self) -> dict[str, Any]:
        SEEN.append((asyncio.get_running_loop(), self.main_repo.session_manager.active_session))
        return {"subject": IdentityContext.current().effective.subject}


class ItemInterface(RestInterface[Item]):
    prefix = "/items"
    routes = (
        make(RestRoute, use_case=GetItem, method="GET", path="/{item_id}"),
        make(RestRoute, use_case=CreateItem, method="POST", path="/"),
    )


class OpsInterface(RestInterface[Item]):
    prefix = "/ops"
    routes = (
        make(RestRoute, use_case=Explode, method="GET", path="/explode"),
        make(RestRoute, use_case=Leak, method="GET", path="/leak"),
        make(RestRoute, use_case=Unavailable, method="GET", path="/unavailable"),
        make(RestRoute, use_case=AdminOnly, method="GET", path="/admin", requires_roles=("admin",)),
        make(
            RestRoute,
            use_case=AdminLevel, method="GET", path="/admin/{level}", requires_roles=("admin",)
        ),
        make(RestRoute, use_case=WhoAmI, method="POST", path="/whoami"),
    )


class PublicInterface(RestInterface[Item]):
    prefix = "/public"
    routes = (make(RestRoute, use_case=WhoAmI, method="POST", path="/whoami", public=True),)
'''

_HEALTH_ROUTE_SOURCE = """

class HealthLikeInterface(RestInterface[Item]):
    prefix = "/health"
    routes = (make(RestRoute, use_case=WhoAmI, method="POST", path=""),)
"""


class ListItems(UseCase[Any, dict[str, Any]]):
    """Expose the resolved query settings through either HTTP adapter."""

    async def execute(self, query: QuerySpec, profile: str) -> dict[str, Any]:
        return {"limit": query.limit, "mode": query.pagination.value, "profile": profile}


def _module_of(directory: Path) -> str:
    # One module per project: the interpreter caches imports by name.
    return f"loom_contract_app_{directory.name}"


def write_contract_project(
    directory: Path,
    *,
    agents: tuple[str, ...] = (),
    health_route: bool = False,
    **sections: Any,
) -> str:
    """Write the contract module and its YAML config into *directory*; return the config path.

    Args:
        directory: Where the project lives.
        health_route: Also serve a business route at the literal ``/health``.
        agents: The ``app.agents`` globs; without them, only the
            package is scanned.
        **sections: Extra top-level configuration sections.
    """
    module = _module_of(directory)
    source = _APP_SOURCE + (_HEALTH_ROUTE_SOURCE if health_route else "")
    package = directory / module
    package.mkdir()
    (package / "__init__.py").write_text(source, encoding="utf-8")
    secret_path = directory / "jwt.key"
    secret_path.write_text(SECRET, encoding="utf-8")
    config: dict[str, Any] = {
        "secrets": {"jwt": {"file": str(secret_path)}},
        "app": {
            "name": "contract",
            "code_path": ".",
            "packages": [module],
            "agents": list(agents),
            "rest": {
                "docs_url": None,
                "redoc_url": None,
                "openapi_url": None,
                "max_body_bytes": MAX_BODY_BYTES,
                "auth": {
                    "jwt": {
                        "secret": "${secrets:jwt}",
                        "algorithms": ["HS256"],
                        "audience": AUDIENCE,
                        "issuer": ISSUER,
                        "roles_claim": "roles",
                    }
                },
                "cors": {
                    "allow_origins": [ORIGIN],
                    "allow_methods": ["GET", "POST"],
                    "allow_headers": ["authorization", "content-type"],
                    "expose_headers": ["x-request-id"],
                    "max_age": 600,
                },
            },
        },
        "stores": {
            "default": {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///"},
            "settings": {"cursors": {"signing": "ephemeral"}},
        },
        **sections,
    }
    config_path = directory / "app.yaml"
    config_path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return str(config_path)


def seen_by(config_path: str) -> list[tuple[asyncio.AbstractEventLoop, object]]:
    """The loop and active session of every ``/ops/whoami`` the project at *config_path* served."""
    module = importlib.import_module(_module_of(Path(config_path).parent))
    return list(module.SEEN)


def bearer(subject: str, *roles: str) -> dict[str, str]:
    """The ``Authorization`` header of a valid token for *subject* holding *roles*."""
    return bearer_of({"sub": subject, "aud": AUDIENCE, "iss": ISSUER, "roles": list(roles)})


def bearer_of(claims: Mapping[str, object]) -> dict[str, str]:
    """The ``Authorization`` header of a fresh token carrying *claims*."""
    token = jwt.encode({**claims, "exp": int(time.time()) + 600}, SECRET, algorithm="HS256")
    return {"authorization": f"Bearer {token}"}
