"""Doubles, factory signatures and expected refusals shared by the REST route binding tests."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Protocol, Self

import msgspec
import pydantic
from fastapi.testclient import TestClient

from loom.ai.errors import AgentRunErrorCode
from loom.core.command import Command, CommandField
from loom.core.di.container import LoomContainer
from loom.core.stores.repository.registration import classify_key
from loom.core.use_case.factory import UseCaseFactory, main_repository
from loom.core.use_case.use_case import UseCase
from loom.http.auth.abc import Authenticator
from loom.rest.model import RestInterface
from loom.testing import LambdaTestClient, make

UNSUPPORTED_QUERY = (400, "unsupported_query")
"""Status and code of a query the route does not accept."""

QUERY_VALIDATION = (400, "query_validation")
"""Status and code of a query value its declared type refuses."""

UNSUPPORTED_QUERY_MESSAGE = (
    "The request has a query parameter this route does not accept, or one given twice."
)


INTERNAL_TOKEN = {"token": make(CommandField, internal=True)}
"""Command markers that keep ``token`` out of the request body."""


class OwnMarkers(msgspec.Struct):
    """A struct, not a :class:`Command`, declaring its markers in its class body."""

    __command_fields__ = INTERNAL_TOKEN
    token: str

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> tuple[Self, frozenset[str]]:
        """Decode *payload* as this struct, as an ``Input()`` type must."""
        return msgspec.convert(payload, cls), frozenset(payload)


class InheritedMarkers(OwnMarkers):
    """A struct inheriting the markers of its base."""


class LateMarkers(Command, frozen=True):
    """A command whose markers a fixture assigns after the class exists."""

    token: str
    order_id: int


class ItemsClient(Protocol):
    """A client of a listing route reporting the pagination the router resolved."""

    def __call__(self, *, max_limit: int = ...) -> TestClient: ...


class NamedPayload(pydantic.BaseModel):
    """A request body that must carry a ``name``."""

    name: str


class MountedEndpoints(Protocol):
    """The endpoints an app mounting *interface* serves at *path*."""

    def __call__(
        self, interface: type[RestInterface[Any]], path: str
    ) -> list[Callable[..., object]]: ...


class RestClient(Protocol):
    """A test client of an app mounting one interface, optionally with its use case factory."""

    def __call__(
        self,
        interface: type[RestInterface[Any]],
        *,
        raise_server_exceptions: bool = ...,
        factory: UseCaseFactory | None = ...,
    ) -> TestClient: ...


class InterfaceFor(Protocol):
    """An interface serving *use_case* on one route, with interface-level *settings*."""

    def __call__(
        self,
        use_case: type[UseCase[Any, Any]],
        *,
        prefix: str = ...,
        method: str = ...,
        path: str = ...,
        **settings: object,
    ) -> type[RestInterface[Any]]: ...


class PathInterface(Protocol):
    """Declare one route whose execute parameter uses the supplied annotation."""

    def __call__(self, annotation: object, *, name: str = ...) -> type[RestInterface[Any]]: ...


class AnyPath(UseCase[Any, str]):
    """Declare no parameter, so its route may write any path."""

    async def execute(self) -> str:
        return ""


STRAY_BRACE = "path {} has a brace outside a placeholder; write '{{name}}'."
"""Refusal of a path, formatted with its repr, with a brace outside a placeholder."""

NOT_A_NAME = (
    "placeholder '{}' of path {} is not a parameter name: write an ASCII identifier "
    "that is not a Python keyword, without a converter."
)
"""Refusal of a placeholder, then its path repr, that ``execute`` cannot declare."""


class EntryClient(Protocol):
    """A client of the entries route served by *use_case*, answering failures as responses."""

    def __call__(self, use_case: type[UseCase[Any, Any]]) -> TestClient: ...


class RefusedRunInterface(Protocol):
    """An interface whose one route fails as an agent run refused with *code*."""

    def __call__(self, code: AgentRunErrorCode) -> type[RestInterface[Any]]: ...


class Whoami(Protocol):
    """Ask the identity route who a request with *headers* runs as."""

    async def __call__(self, headers: dict[str, str]) -> dict[str, str]: ...


@dataclass
class QueryLog:
    """What the entry use cases received, one item per request, in request order."""

    filters: list[dict[str, Any]] = field(default_factory=list)
    sorts: list[list[list[str]]] = field(default_factory=list)


class RecordingFactory(UseCaseFactory):
    """The use case factory a router is given, recording each use case it builds.

    It stands in at the factory seam the router takes, so a test can claim
    that a refused request never builds its use case.
    """

    def __init__(self) -> None:
        super().__init__(LoomContainer(classify_key=classify_key, implicit=main_repository))
        self.built: list[type[Any]] = []

    def build(self, use_case_type: type[Any]) -> Any:
        """Record *use_case_type*, then build it as the real factory does."""
        self.built.append(use_case_type)
        return super().build(use_case_type)


PUBLIC_APP_SOURCE = '''\
"""Routes an authenticated application serves with and without credentials."""

from __future__ import annotations

from loom.core.identity import ANONYMOUS, IdentityContext
from loom.core.model import BaseModel, ColumnField
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute


class Item(BaseModel):
    __tablename__ = "public_items"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=50)


class IsAnonymous(UseCase[Item, bool]):
    def __init__(self) -> None:
        super().__init__()

    async def execute(self, item_id: int) -> bool:
        return IdentityContext.current().effective == ANONYMOUS


class ShelfName(UseCase[Item, str]):
    def __init__(self) -> None:
        super().__init__()

    async def execute(self, shelf: str) -> str:
        return shelf


class ItemInterface(RestInterface[Item]):
    prefix = "/items"
    auto = True
    include = ("create", "get", "list")
    public = ("list", "get")


class ProductInterface(RestInterface[Item]):
    prefix = "/products"
    routes = (
        RestRoute(use_case=IsAnonymous, method="GET", path="/{item_id}", public=True),
        RestRoute(use_case=IsAnonymous, method="DELETE", path="/{item_id}"),
    )


class ShelfInterface(RestInterface[Item]):
    prefix = "/shelves"
    routes = (
        RestRoute(use_case=ShelfName, method="GET", path="/{shelf}"),
        RestRoute(use_case=IsAnonymous, method="GET", path="/{item_id}", public=True),
    )
'''
"""Public and private routes sharing templates, the private shelf mounted before the public one."""


class CustomClient(Protocol):
    """A client of :data:`PUBLIC_APP_SOURCE`, authenticated by *authenticator*."""

    def __call__(self, authenticator: Authenticator) -> TestClient | LambdaTestClient: ...


class AnonymousWalk(Protocol):
    """The status *client* answers each request of the walk with, sent without credentials."""

    def __call__(self, client: TestClient | LambdaTestClient) -> dict[tuple[str, str], int]: ...
