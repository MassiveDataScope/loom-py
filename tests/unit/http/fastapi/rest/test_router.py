"""How the router binds compiled routes to FastAPI: requests, queries, filters and OpenAPI."""

from __future__ import annotations

import asyncio
import functools
from dataclasses import dataclass, make_dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum, IntEnum, StrEnum
from inspect import Parameter, iscoroutinefunction, signature
from ipaddress import IPv4Address
from pathlib import Path
from typing import Annotated, Any, Literal, NewType, TypeVar
from uuid import UUID

import msgspec
import pydantic
import pytest
from pydantic.alias_generators import to_camel
from typer.testing import CliRunner

from loom.cli.app import app
from loom.core.command import Command, Internal
from loom.core.errors import UnsupportedBoundaryType, UnsupportedQuery
from loom.core.model import BaseModel, ColumnField, LoomStruct, String
from loom.core.observability.event import EventKind, Scope
from loom.core.observability.observability import Observability
from loom.core.stores.repository import CursorCodec
from loom.core.stores.repository.query import (
    PageParams,
    PageResult,
    PaginationMode,
    QuerySpec,
)
from loom.core.use_case.markers import Input
from loom.core.use_case.use_case import UseCase
from loom.rest._selection import DeclaredInterface, InterfaceCompilationError
from loom.rest.model import ALL, RestInterface, RestRoute
from loom.stores.sqlalchemy.query_compiler import QuerySpecCompiler
from loom.stores.sqlalchemy.schema import compile_all, get_compiled
from loom.testing import HttpTestHarness, make
from tests.helpers.asgi import HostSpanMiddleware
from tests.helpers.compiled_routes import MountedApp
from tests.helpers.lifecycle import EventCollector
from tests.helpers.openapi import InterfaceDocument
from tests.helpers.spans import build_recorder
from tests.unit.http.fastapi.doubles import ServeConfig
from tests.unit.http.fastapi.rest.doubles import (
    NOT_A_NAME,
    QUERY_VALIDATION,
    STRAY_BRACE,
    UNSUPPORTED_QUERY,
    AnyPath,
    EntryClient,
    InterfaceFor,
    MountedEndpoints,
    PathInterface,
    QueryLog,
    RestClient,
)


class AcmePingUseCase(UseCase[Any, str]):
    async def execute(self, **kwargs: Any) -> str:
        await asyncio.sleep(0)
        return "pong"


class EchoUseCase(UseCase[Any, dict[str, Any]]):
    async def execute(self, **kwargs: Any) -> dict[str, Any]:
        await asyncio.sleep(0)
        return {"status": "received"}


class CreateItemCmd(Command, frozen=True):
    full_name: str
    tenant_id: Internal[int] = 0


class StrictCreateItemCmd(CreateItemCmd, frozen=True, forbid_unknown_fields=True):
    pass


class CreateItemUseCase(UseCase[Any, dict[str, Any]]):
    async def execute(self, cmd: CreateItemCmd = Input()) -> dict[str, Any]:
        await asyncio.sleep(0)
        return {"full_name": cmd.full_name, "tenant_id": cmd.tenant_id}


class StrictCreateItemUseCase(UseCase[Any, None]):
    async def execute(self, cmd: StrictCreateItemCmd = Input()) -> None:
        await asyncio.sleep(0)


class ItemModel(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(
        extra="forbid", alias_generator=to_camel, populate_by_name=True
    )

    full_name: str


class ItemRootModel(pydantic.RootModel[ItemModel]):
    pass


class ModelResultUseCase(UseCase[Any, ItemModel]):
    async def execute(self, **kwargs: Any) -> ItemModel:
        await asyncio.sleep(0)
        return ItemModel(full_name="Alice")


class ModelListResultUseCase(UseCase[Any, list[ItemModel]]):
    async def execute(self, **kwargs: Any) -> list[ItemModel]:
        await asyncio.sleep(0)
        return [ItemModel(full_name="Alice"), ItemModel(full_name="Bob")]


class RootModelResultUseCase(UseCase[Any, ItemRootModel]):
    async def execute(self, **kwargs: Any) -> ItemRootModel:
        await asyncio.sleep(0)
        return ItemRootModel(ItemModel(full_name="Alice"))


@dataclass(frozen=True)
class PlainCreateCmd:
    full_name: str

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> tuple[PlainCreateCmd, frozenset[str]]:
        return cls(full_name=str(payload["full_name"])), frozenset({"full_name"})


class PlainCreateUseCase(UseCase[Any, dict[str, Any]]):
    async def execute(self, cmd: PlainCreateCmd = Input()) -> dict[str, Any]:
        await asyncio.sleep(0)
        return {"full_name": cmd.full_name}


class ItemUseCase(UseCase[Any, dict[str, Any]]):
    async def execute(self, item_id: str, **kwargs: Any) -> dict[str, Any]:
        await asyncio.sleep(0)
        return {"item_id": item_id}


class OrderLineUseCase(UseCase[Any, dict[str, Any]]):
    async def execute(self, order_id: str, line_id: str) -> dict[str, Any]:
        await asyncio.sleep(0)
        return {"order_id": order_id, "line_id": line_id}


class ProfileAwareUseCase(UseCase[Any, dict[str, Any]]):
    async def execute(self, profile: str, **kwargs: Any) -> dict[str, Any]:
        await asyncio.sleep(0)
        return {"profile": profile}


class QueryAwareUseCase(UseCase[Any, dict[str, Any]]):
    async def execute(self, query: QuerySpec, **kwargs: Any) -> dict[str, Any]:
        first_filter = query.filters.filters[0] if query.filters else None
        first_sort = query.sort[0] if query.sort else None
        return {
            "pagination": query.pagination.value,
            "page": query.page,
            "limit": query.limit,
            "cursor": query.cursor,
            "filter_field": first_filter.field if first_filter else None,
            "filter_op": first_filter.op.value if first_filter else None,
            "filter_value": first_filter.value if first_filter else None,
            "sort_field": first_sort.field if first_sort else None,
            "sort_direction": first_sort.direction if first_sort else None,
        }


class _FilterRow(BaseModel):
    __tablename__ = "router_runtime_filter_rows"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    rank: int = ColumnField()


class CompiledFilterUseCase(UseCase[_FilterRow, str]):
    allowed_fields: frozenset[str] = frozenset()
    cursor_codec: CursorCodec

    def __init__(self) -> None:
        super().__init__()

    async def execute(self, query: QuerySpec, **kwargs: Any) -> str:
        compile_all(_FilterRow)
        sa_model = get_compiled(_FilterRow)
        assert sa_model is not None
        assert query.filters is not None
        compiler = QuerySpecCompiler(
            sa_model,
            sa_model.id,
            self.allowed_fields,
            backend="sqlalchemy",
            model=_FilterRow,
            cursor_codec=self.cursor_codec,
            scope="",
            columns={},
        )
        return str(compiler.compile_filter(query.filters))


class _Tone(Enum):
    LIGHT = "light"
    DARK = "dark"


class _Phase(StrEnum):
    OPEN = "open"
    CLOSED = "closed"


class _Entry(BaseModel):
    __tablename__ = "router_runtime_entries"

    id: int = ColumnField(primary_key=True)
    code: str = ColumnField()
    rank: Annotated[int, msgspec.Meta(ge=1)] = ColumnField()
    quota: Annotated[int, msgspec.Meta(ge=1)] | None = ColumnField()
    active: bool = ColumnField()
    tone: _Tone = ColumnField(String(5))
    phase: _Phase = ColumnField()
    due: date = ColumnField()
    seen_at: datetime = ColumnField()
    sort_order: int = ColumnField()
    nickname: str | msgspec.UnsetType = msgspec.UNSET


class EntryFilterValuesUseCase(UseCase[_Entry, PageResult[_Entry]]):
    """Answers with entries, so a column it filters on must be one they show."""

    def __init__(self, log: QueryLog) -> None:
        super().__init__()
        self._log = log

    async def execute(self, query: QuerySpec, **kwargs: Any) -> PageResult[_Entry]:
        await asyncio.sleep(0)
        assert query.filters is not None
        self._log.filters.append(
            self.seen({spec.field: spec.value for spec in query.filters.filters})
        )
        return PageResult.from_page([], 0, make(PageParams, page=1, limit=1))

    def seen(self, values: dict[str, Any]) -> dict[str, Any]:
        return values


class EntryFilterTypesUseCase(EntryFilterValuesUseCase):
    def seen(self, values: dict[str, Any]) -> dict[str, Any]:
        return {field: type(value).__name__ for field, value in values.items()}


class EntrySortUseCase(UseCase[_Entry, PageResult[_Entry]]):
    """Answers with entries, so a column it sorts by must be one they show."""

    def __init__(self, log: QueryLog) -> None:
        super().__init__()
        self._log = log

    async def execute(self, query: QuerySpec, **kwargs: Any) -> PageResult[_Entry]:
        await asyncio.sleep(0)
        self._log.sorts.append([[spec.field, spec.direction] for spec in query.sort])
        return PageResult.from_page([], 0, make(PageParams, page=1, limit=1))


class DocUseCase(UseCase[Any, str]):
    """Doc summary from use case.

    Extended documentation for OpenAPI description.
    """

    async def execute(self, **kwargs: Any) -> str:
        await asyncio.sleep(0)
        return "ok"


class _AutoItem(LoomStruct):
    id: int
    name: str


class _LookupByName(UseCase[Any, str]):
    read_only = True

    async def execute(self) -> str:
        raise UnsupportedQuery(
            "only the key 'id' can be queried", backend="dynamodb", model="LookupRecord"
        )


class PingInterface(RestInterface[str]):
    prefix = "/ping"
    routes = (make(RestRoute, use_case=AcmePingUseCase, method="GET", path="/"),)


class CreateItemInterface(RestInterface[dict[str, Any]]):
    prefix = "/items"
    routes = (make(RestRoute, use_case=CreateItemUseCase, method="POST", path="/"),)


class ModelInterface(RestInterface[Any]):
    prefix = "/model"
    routes = (make(RestRoute, use_case=ModelResultUseCase, method="GET", path="/"),)


class AutoItems(RestInterface[_AutoItem]):
    prefix = "/auto-items"
    auto = True
    include = ("list", "get")


class LookupInterface(RestInterface[str]):
    prefix = "/lookups"
    routes = (make(RestRoute, use_case=_LookupByName, method="GET", path="/"),)


_FIRST_PAGE = {
    "pagination": "offset",
    "page": 1,
    "limit": 50,
    "cursor": None,
    "filter_field": None,
    "filter_op": None,
    "filter_value": None,
    "sort_field": None,
    "sort_direction": None,
}
"""What ``QueryAwareUseCase`` answers for a request without query parameters."""


class TestMountInterfacesRouting:
    def test_mount_interfaces_registers_route(self, rest_client: RestClient) -> None:
        response = rest_client(PingInterface).get("/ping/")

        assert (response.status_code, response.json()) == (200, "pong")

    def test_mount_interfaces_content_type_is_json(self, rest_client: RestClient) -> None:
        response = rest_client(PingInterface).get("/ping/")

        assert response.headers["content-type"] == "application/json"

    def test_every_path_placeholder_reaches_execute(
        self, rest_client: RestClient, interface_for: InterfaceFor
    ) -> None:
        interface = interface_for(OrderLineUseCase, path="/{order_id}/lines/{line_id}")

        response = rest_client(interface).get("/items/o-1/lines/l-2")

        assert (response.status_code, response.json()) == (
            200,
            {"order_id": "o-1", "line_id": "l-2"},
        )

    def test_mount_interfaces_status_code_respected(self, rest_client: RestClient) -> None:
        class ThingsInterface(RestInterface[str]):
            prefix = "/things"
            routes = (
                make(RestRoute, use_case=AcmePingUseCase, method="POST", path="/", status_code=201),
            )

        assert rest_client(ThingsInterface).post("/things/").status_code == 201

    def test_mount_interfaces_multiple_routes(self, rest_client: RestClient) -> None:
        class VersionedInterface(RestInterface[Any]):
            prefix = "/v1"
            routes = (
                make(RestRoute, use_case=AcmePingUseCase, method="GET", path="/ping"),
                make(RestRoute, use_case=ItemUseCase, method="GET", path="/items/{item_id}"),
            )

        client = rest_client(VersionedInterface)

        assert (client.get("/v1/ping").json(), client.get("/v1/items/7").json()) == (
            "pong",
            {"item_id": "7"},
        )


_PathNumber = IntEnum("_PathNumber", {"ONE": 1})
_PlainPathNumber = Enum("_PlainPathNumber", {"ONE": 1})
_UnresolvedPath = make_dataclass("_UnresolvedPath", [("value", "MissingPathType")])
_PathId = NewType("_PathId", int)
_OpaquePath = type("OpaquePath", (), {})
_REFUSED_PATH = "PathItemInterface: route (GET, '/{item_id}'): path parameter 'item_id'"


class RequestNamedUseCase(UseCase[Any, dict[str, Any]]):
    async def execute(self, request: str, _request: str) -> dict[str, Any]:
        return {"request": request, "_request": _request}


class TestPathParameters:
    @pytest.mark.parametrize(
        ("annotations", "segment", "bound"),
        [
            pytest.param((str,), "hello", "str:hello", id="str"),
            pytest.param((bool,), "true", "bool:True", id="bool"),
            pytest.param((float,), "1.5", "float:1.5", id="float"),
            pytest.param((Decimal,), "1.5", "Decimal:1.5", id="decimal"),
            pytest.param((UUID,), "0" * 32, "UUID:00000000-0000-0000-0000-000000000000", id="uuid"),
            pytest.param((date,), "2026-01-02", "date:2026-01-02", id="date"),
            pytest.param((datetime,), "2026-01-02", "datetime:2026-01-02 00:00:00", id="datetime"),
            pytest.param((time,), "03:04:05", "time:03:04:05", id="time"),
            pytest.param((timedelta,), "PT1H", "timedelta:1:00:00", id="timedelta"),
            pytest.param((_Tone,), "light", "_Tone:_Tone.LIGHT", id="plain-string-enum"),
            pytest.param((_Phase,), "open", "_Phase:open", id="str-enum"),
            pytest.param((_PathNumber,), "1", "_PathNumber:1", id="int-enum"),
            pytest.param(
                (int, Annotated[int | None, "doc"]), "42", "int:42", id="int-and-optional"
            ),
            pytest.param((int | msgspec.UnsetType,), "42", "int:42", id="unset"),
            pytest.param((Literal["a"],), "a", "str:a", id="string-literal"),
            pytest.param((Literal[1, 2],), "1", "str:1", id="integer-literal"),
            pytest.param((_PathId, Any, Parameter.empty), "42", "str:42", id="fallback-to-text"),
        ],
    )
    def test_the_segment_reaches_execute_with_its_existing_binding(
        self,
        path_interface: PathInterface,
        rest_client: RestClient,
        annotations: tuple[object, ...],
        segment: str,
        bound: str,
    ) -> None:
        for annotation in annotations:
            response = rest_client(path_interface(annotation)).get(f"/items/{segment}")
            assert (response.status_code, response.json()) == (200, bound), annotation

    def test_a_placeholder_absent_from_execute_binds_as_text(
        self, path_interface: PathInterface
    ) -> None:
        declared = DeclaredInterface.from_interface(path_interface(int, name="absent"))

        assert declared.routes[0].path_parameters[0].validates_as is str

    def test_bad_integer_answers_422(
        self, path_interface: PathInterface, rest_client: RestClient
    ) -> None:
        assert rest_client(path_interface(int)).get("/items/not-an-int").status_code == 422

    @pytest.mark.parametrize(
        ("annotations", "cause"),
        [
            pytest.param((list, list[int], dict[str, int]), None, id="containers"),
            pytest.param((_AutoItem, PlainCreateCmd), None, id="records"),
            pytest.param((ItemModel, pydantic.RootModel[str]), TypeError, id="pydantic-models"),
            pytest.param((_OpaquePath, object, complex), TypeError, id="plain-classes"),
            pytest.param((Path, IPv4Address, pydantic.SecretStr), TypeError, id="no-scalar-schema"),
            pytest.param((bytes, bytearray, memoryview), None, id="binary"),
            pytest.param((int | str, int | float), None, id="unions"),
            pytest.param((TypeVar("PathType"),), None, id="type-var"),
            pytest.param((TypeVar("BoundPath", bound=int),), None, id="bound-type-var"),
            pytest.param((TypeVar("ConstrainedPath", str, int),), None, id="constrained-type-var"),
            pytest.param((_PlainPathNumber,), None, id="plain-integer-enum"),
            pytest.param((_UnresolvedPath,), NameError, id="unresolved-field"),
            pytest.param((Literal[1.1],), UnsupportedBoundaryType, id="float-literal"),
        ],
    )
    def test_the_declaration_refuses_an_unsupported_annotation(
        self,
        path_interface: PathInterface,
        annotations: tuple[object, ...],
        cause: type[Exception] | None,
    ) -> None:
        for annotation in annotations:
            interface = path_interface(annotation)
            with pytest.raises(InterfaceCompilationError) as raised:
                DeclaredInterface.from_interface(interface)

            assert str(raised.value).startswith(f"{_REFUSED_PATH} is annotated {annotation!r}")
            error = raised.value.__cause__
            assert error is not None
            assert type(error.__cause__) is (cause or type(None))

    def test_refusal_explains_the_supported_path_types(self, path_interface: PathInterface) -> None:
        interface = path_interface(Literal[1.1])

        with pytest.raises(InterfaceCompilationError) as raised:
            DeclaredInterface.from_interface(interface)

        assert str(raised.value) == (
            "PathItemInterface: route (GET, '/{item_id}'): path parameter 'item_id' is annotated "
            "typing.Literal[1.1]. A path parameter must be a non-binary string, integer, number, "
            "boolean, an IntEnum or an enum with string values, or a Literal of strings, "
            "integers, booleans or None. The annotation may be optional."
        )

    def test_startup_refuses(
        self, serve_config: ServeConfig, refused_converter: tuple[str, str]
    ) -> None:
        config, refusal = refused_converter

        with pytest.raises(InterfaceCompilationError) as raised:
            serve_config(config)

        assert str(raised.value) == refusal

    @pytest.mark.parametrize(
        "command", [("deploy", "manifest"), ("check", "--deploy")], ids=["manifest", "check"]
    )
    def test_the_cli_reports_the_same_declaration_fault(
        self, refused_converter: tuple[str, str], command: tuple[str, ...]
    ) -> None:
        config, refusal = refused_converter

        result = CliRunner().invoke(app, [*command, config])

        assert (result.exit_code, type(result.exception)) == (1, SystemExit)
        assert f"app.rest declarations cannot be composed: {refusal}" in result.stderr

    @pytest.mark.parametrize(
        ("path", "url", "names"),
        [
            pytest.param("", "/items", (), id="empty"),
            pytest.param("/", "/items/", (), id="root"),
            pytest.param("/{id}", "/items/7", ("id",), id="one"),
            pytest.param("/{a}/x/{b}", "/items/1/x/2", ("a", "b"), id="two"),
            pytest.param("/{match}", "/items/m", ("match",), id="soft-keyword"),
            pytest.param("/{_x1}", "/items/q", ("_x1",), id="underscored"),
        ],
    )
    def test_a_well_formed_path_is_served_with_its_placeholders(
        self,
        rest_client: RestClient,
        interface_for: InterfaceFor,
        path: str,
        url: str,
        names: tuple[str, ...],
    ) -> None:
        interface = interface_for(AnyPath, path=path)

        response = rest_client(interface).get(url, follow_redirects=False)

        declared = DeclaredInterface.from_interface(interface).routes[0].path_parameters
        assert (response.status_code, tuple(p.name for p in declared)) == (200, names)

    @pytest.mark.parametrize(
        ("path", "rule"),
        [
            pytest.param("/{id}/{id}", "path '/{id}/{id}' writes id more than once.", id="twice"),
            pytest.param("/{id:int}", NOT_A_NAME.format("{id:int}", "'/{id:int}'"), id="converter"),
            pytest.param("/{id", STRAY_BRACE.format("'/{id'"), id="unclosed"),
            pytest.param("/id}", STRAY_BRACE.format("'/id}'"), id="unopened"),
            pytest.param("/{}", NOT_A_NAME.format("{}", "'/{}'"), id="empty"),
            pytest.param("/{{id}}", STRAY_BRACE.format("'/{{id}}'"), id="doubled"),
            pytest.param("/{class}", NOT_A_NAME.format("{class}", "'/{class}'"), id="keyword"),
            pytest.param("/{café}", NOT_A_NAME.format("{café}", "'/{café}'"), id="non-ascii"),
            pytest.param("/{1x}", NOT_A_NAME.format("{1x}", "'/{1x}'"), id="digit-first"),
            pytest.param("/{a b}", NOT_A_NAME.format("{a b}", "'/{a b}'"), id="space"),
            pytest.param(
                "/{profile}",
                "placeholder '{profile}' of path '/{profile}' has the name loom passes the "
                "selected profile under; rename the placeholder.",
                id="profile",
            ),
        ],
    )
    def test_a_malformed_path_is_refused_when_declared(
        self, interface_for: InterfaceFor, path: str, rule: str
    ) -> None:
        interface = interface_for(AnyPath, path=path)

        with pytest.raises(InterfaceCompilationError) as raised:
            DeclaredInterface.from_interface(interface)

        assert str(raised.value) == f"AnyPathInterface: route (GET, {path!r}): {rule}"

    def test_placeholders_named_like_the_request_reach_execute(
        self, rest_client: RestClient, interface_for: InterfaceFor
    ) -> None:
        interface = interface_for(RequestNamedUseCase, path="/{request}/{_request}")

        client = rest_client(interface)
        response = client.get("/items/a/b")
        route = next(r for r in client.app.routes if r.path == "/items/{request}/{_request}")
        published = [(p.name, p.kind) for p in signature(route.endpoint).parameters.values()]

        assert (response.status_code, response.json()) == (200, {"request": "a", "_request": "b"})
        assert published == [
            ("__request", Parameter.KEYWORD_ONLY),
            ("request", Parameter.KEYWORD_ONLY),
            ("_request", Parameter.KEYWORD_ONLY),
        ]


class TestMountInterfacesRequestBody:
    def test_mount_interfaces_request_body_decoded(
        self, rest_client: RestClient, interface_for: InterfaceFor
    ) -> None:
        interface = interface_for(EchoUseCase, prefix="/echo", method="POST")

        response = rest_client(interface).post("/echo/", json={"name": "loom"})

        assert (response.status_code, response.json()) == (200, {"status": "received"})

    @pytest.mark.parametrize("key", ["tenant_id", "tenantId"], ids=["python", "wire"])
    def test_body_cannot_set_an_internal_field(self, rest_client: RestClient, key: str) -> None:
        response = rest_client(CreateItemInterface).post("/items/", json={"fullName": "a", key: 42})

        assert (response.status_code, response.json()) == (
            200,
            {"full_name": "a", "tenant_id": 0},
        )

    def test_mount_interfaces_empty_body_no_payload(self, rest_client: RestClient) -> None:
        assert rest_client(PingInterface).get("/ping/").status_code == 200


class TestMountInterfacesProfile:
    @pytest.mark.parametrize(
        ("settings", "url", "expected"),
        [
            pytest.param({"profile_default": "summary"}, "/items/", "summary", id="default"),
            pytest.param(
                {
                    "expose_profile": True,
                    "allowed_profiles": ("summary", "detail"),
                    "profile_default": "summary",
                },
                "/items/?profile=detail",
                "detail",
                id="exposed",
            ),
        ],
    )
    def test_the_use_case_runs_under_the_profile_the_route_selects(
        self,
        rest_client: RestClient,
        interface_for: InterfaceFor,
        settings: dict[str, Any],
        url: str,
        expected: str,
    ) -> None:
        response = rest_client(interface_for(ProfileAwareUseCase, **settings)).get(url)

        assert (response.status_code, response.json()) == (200, {"profile": expected})

    @pytest.mark.parametrize(
        ("use_case", "settings", "message"),
        [
            pytest.param(
                AcmePingUseCase,
                {},
                "Query parameter 'profile' is not allowed for this route.",
                id="not-exposed",
            ),
            pytest.param(
                ProfileAwareUseCase,
                {"expose_profile": True, "allowed_profiles": ("summary",)},
                "Invalid profile 'detail'. Allowed: summary",
                id="disallowed",
            ),
        ],
    )
    def test_a_profile_the_route_does_not_allow_is_refused(
        self,
        rest_client: RestClient,
        interface_for: InterfaceFor,
        use_case: type[UseCase[Any, Any]],
        settings: dict[str, Any],
        message: str,
    ) -> None:
        response = rest_client(interface_for(use_case, **settings)).get("/items/?profile=detail")

        assert (response.status_code, response.json()["detail"]["message"]) == (400, message)


class TestMountInterfacesPagination:
    @pytest.mark.parametrize(
        ("url", "expected"),
        [
            pytest.param("/items/?page=2&limit=10", {"page": 2, "limit": 10}, id="offset"),
            pytest.param(
                "/items/?after=abc123&limit=1",
                {"pagination": "cursor", "limit": 1, "cursor": "abc123"},
                id="cursor",
            ),
        ],
    )
    def test_mount_interfaces_builds_query_spec_from_url_params(
        self,
        rest_client: RestClient,
        interface_for: InterfaceFor,
        url: str,
        expected: dict[str, object],
    ) -> None:
        response = rest_client(interface_for(QueryAwareUseCase)).get(url)

        assert (response.status_code, response.json()) == (200, {**_FIRST_PAGE, **expected})

    def test_mount_interfaces_refuses_a_page_whose_offset_overflows(
        self, rest_client: RestClient, interface_for: InterfaceFor
    ) -> None:
        client = rest_client(interface_for(QueryAwareUseCase), raise_server_exceptions=False)

        response = client.get(f"/items/?page={2**63}&limit=2")

        detail = response.json()["detail"]
        assert (response.status_code, detail["code"], detail["violations"]) == (
            *QUERY_VALIDATION,
            [{"field": "page", "message": "Page is beyond the largest offset a query can skip."}],
        )

    def test_mount_interfaces_uses_compiled_default_pagination_mode(
        self, rest_client: RestClient, interface_for: InterfaceFor
    ) -> None:
        interface = interface_for(QueryAwareUseCase, pagination_mode=PaginationMode.CURSOR)

        response = rest_client(interface).get("/items/?limit=1")

        assert (response.status_code, response.json()["pagination"]) == (200, "cursor")

    def test_mount_interfaces_rejects_pagination_override_when_disabled(
        self, rest_client: RestClient, interface_for: InterfaceFor
    ) -> None:
        interface = interface_for(
            QueryAwareUseCase,
            pagination_mode=PaginationMode.OFFSET,
            allow_pagination_override=False,
        )

        response = rest_client(interface).get("/items/?pagination=cursor")

        assert (response.status_code, response.json()["detail"]["message"]) == (
            400,
            "Query parameter 'pagination' cannot override this route's default mode ('offset').",
        )


class TestMountInterfacesFilters:
    def test_mount_interfaces_answers_400_when_the_repository_refuses_a_filter_field(
        self,
        rest_client: RestClient,
        interface_for: InterfaceFor,
        ephemeral_cursor_codec: CursorCodec,
    ) -> None:
        class IdOnlyFilterUseCase(CompiledFilterUseCase):
            allowed_fields = frozenset({"id"})
            cursor_codec = ephemeral_cursor_codec

        interface = interface_for(
            IdOnlyFilterUseCase, prefix="/rows", filterable=ALL, allow_pagination_override=False
        )

        response = rest_client(interface, raise_server_exceptions=False).get("/rows/?rank=7")

        detail = response.json()["detail"]
        assert (response.status_code, detail["code"], detail["message"]) == (
            *UNSUPPORTED_QUERY,
            "Filtering on field 'rank' is not allowed by this repository.",
        )

    @pytest.mark.parametrize(
        ("query", "expected"),
        [
            pytest.param("sort=seenAt", [["seen_at", "ASC"]], id="declared"),
            pytest.param("sort=id&direction=DESC", [["id", "DESC"]], id="primary-key"),
        ],
    )
    def test_mount_interfaces_sorts_by_a_declared_column_or_the_primary_key(
        self, entry_client: EntryClient, query_log: QueryLog, query: str, expected: list[list[str]]
    ) -> None:
        response = entry_client(EntrySortUseCase).get(f"/entries/?{query}")

        assert (response.status_code, query_log.sorts) == (200, [expected])

    @pytest.mark.parametrize(
        ("query", "message"),
        [
            pytest.param(
                "sort=code",
                "Sorting on field 'code' is not allowed by this route.",
                id="sort-shown",
            ),
            pytest.param(
                "sort=nope",
                "Sorting on field 'nope' is not allowed by this route.",
                id="sort-unknown",
            ),
            pytest.param(
                "id=1", "Filtering on field 'id' is not allowed by this route.", id="filter-eq"
            ),
            pytest.param(
                "id__like=1%25",
                "Filtering on field 'id' is not allowed by this route.",
                id="filter-like",
            ),
            pytest.param(
                "id__is_null=true",
                "Filtering on field 'id' is not allowed by this route.",
                id="filter-is-null",
            ),
            pytest.param(
                "code__exists=true",
                "Operator 'exists' is not supported by this route.",
                id="exists",
            ),
            pytest.param(
                "code__not_exists=true",
                "Operator 'not_exists' is not supported by this route.",
                id="not-exists",
            ),
            pytest.param(
                "rank__like=1%25", "Operator 'like' applies to text fields only.", id="like"
            ),
            pytest.param(
                "rank__ilike=1%25", "Operator 'ilike' applies to text fields only.", id="ilike"
            ),
        ],
    )
    def test_mount_interfaces_refuses_an_undeclared_column_or_an_operator_it_cannot_take(
        self, entry_client: EntryClient, query: str, message: str
    ) -> None:
        response = entry_client(EntrySortUseCase).get(f"/entries/?{query}")

        detail = response.json()["detail"]
        assert (response.status_code, detail["code"], detail["message"]) == (
            *UNSUPPORTED_QUERY,
            message,
        )

    @pytest.mark.parametrize(
        ("use_case", "query", "expected"),
        [
            pytest.param(EntryFilterValuesUseCase, "code=0123", {"code": "0123"}, id="text-digits"),
            pytest.param(EntryFilterValuesUseCase, "code=true", {"code": "true"}, id="text-bool"),
            pytest.param(EntryFilterValuesUseCase, "code=1.5", {"code": "1.5"}, id="text-float"),
            pytest.param(EntryFilterValuesUseCase, "rank=7", {"rank": 7}, id="int"),
            pytest.param(
                EntryFilterValuesUseCase, "sortOrder=4", {"sort_order": 4}, id="camel-name"
            ),
            pytest.param(EntryFilterValuesUseCase, "quota__gt=0", {"quota": 0}, id="optional-int"),
            pytest.param(EntryFilterValuesUseCase, "code__like=01%25", {"code": "01%"}, id="like"),
            pytest.param(
                EntryFilterValuesUseCase, "nickname=ann", {"nickname": "ann"}, id="unset-text"
            ),
            pytest.param(
                EntryFilterValuesUseCase,
                "nickname__like=an%25",
                {"nickname": "an%"},
                id="unset-text-like",
            ),
            pytest.param(
                EntryFilterValuesUseCase, "rank__in=1,2,3", {"rank": [1, 2, 3]}, id="int-in"
            ),
            pytest.param(
                EntryFilterValuesUseCase,
                "code__in=01,true,2.5",
                {"code": ["01", "true", "2.5"]},
                id="text-in",
            ),
            pytest.param(
                EntryFilterValuesUseCase, "phase=closed", {"phase": "closed"}, id="str-enum-value"
            ),
            pytest.param(
                EntryFilterTypesUseCase, "phase=closed", {"phase": "_Phase"}, id="str-enum-type"
            ),
            pytest.param(
                EntryFilterTypesUseCase,
                "tone=dark&due=2026-01-02&seen_at__gte=2026-01-02T03:04:05Z",
                {"tone": "_Tone", "due": "date", "seen_at": "datetime"},
                id="enum-and-temporal-types",
            ),
        ],
    )
    def test_mount_interfaces_types_a_filter_value_by_its_field(
        self,
        entry_client: EntryClient,
        query_log: QueryLog,
        use_case: type[UseCase[Any, Any]],
        query: str,
        expected: dict[str, Any],
    ) -> None:
        response = entry_client(use_case).get(f"/entries/?{query}")

        assert (response.status_code, query_log.filters) == (200, [expected])

    @pytest.mark.parametrize(
        ("query", "field"),
        [
            pytest.param("rank=s3cr3t", "rank", id="int"),
            pytest.param("active=1", "active", id="bool"),
            pytest.param("rank__in=1,s3cr3t", "rank", id="int-in"),
        ],
    )
    def test_mount_interfaces_answers_400_when_a_filter_value_is_not_its_field_type(
        self, entry_client: EntryClient, query: str, field: str
    ) -> None:
        response = entry_client(EntryFilterValuesUseCase).get(f"/entries/?{query}")

        detail = response.json()["detail"]
        observed = (
            response.status_code,
            detail["code"],
            [violation["field"] for violation in detail["violations"]],
            "s3cr3t" in response.text,
        )
        assert observed == (400, "query_validation", [field], False)


class TestMountInterfacesOpenApi:
    def test_mount_interfaces_tags_on_routes(
        self, openapi_document: InterfaceDocument, interface_for: InterfaceFor
    ) -> None:
        interface = interface_for(AcmePingUseCase, prefix="/ping", tags=("Pings",))

        assert openapi_document(interface).operation("/ping/")["tags"] == ["Pings"]

    def test_the_operation_is_named_after_the_use_case(
        self, openapi_document: InterfaceDocument
    ) -> None:
        document = openapi_document(PingInterface)

        assert document.operation("/ping/")["operationId"] == "handle_AcmePingUseCase_ping__get"

    def test_every_route_endpoint_is_a_coroutine_function(
        self, mounted_endpoints: MountedEndpoints
    ) -> None:
        endpoints = mounted_endpoints(PingInterface, "/ping/")

        assert [iscoroutinefunction(endpoint) for endpoint in endpoints] == [True]

    def test_mount_interfaces_uses_use_case_docstring_for_route_docs(
        self, openapi_document: InterfaceDocument, interface_for: InterfaceFor
    ) -> None:
        operation = openapi_document(interface_for(DocUseCase, prefix="/docs")).operation("/docs/")

        assert (operation["summary"], operation["description"]) == (
            "Doc summary from use case.",
            "Extended documentation for OpenAPI description.",
        )

    def test_openapi_response_schema_inferred_from_use_case_return_type(
        self, openapi_document: InterfaceDocument
    ) -> None:
        response_schema = openapi_document(PingInterface).response_schema("/ping/")

        assert response_schema["type"] == "string"

    def test_openapi_request_schema_from_command_excludes_internal_fields(
        self, openapi_document: InterfaceDocument
    ) -> None:
        document = openapi_document(CreateItemInterface)

        request_schema = document.resolved(document.request_schema("/items/"))

        assert sorted(request_schema["properties"]) == ["fullName"]

    def test_openapi_request_schema_for_plain_command_type(
        self, openapi_document: InterfaceDocument, interface_for: InterfaceFor
    ) -> None:
        interface = interface_for(PlainCreateUseCase, prefix="/plain", method="POST")
        document = openapi_document(interface)

        request_schema = document.resolved(document.request_schema("/plain/"))

        assert (request_schema["type"], sorted(request_schema["properties"])) == (
            "object",
            ["full_name"],
        )


class TestMountFastApiDocumentation:
    @pytest.mark.parametrize(
        ("options", "documented"),
        [
            pytest.param({"openapi_url": None}, True, id="schema-url-disabled"),
            pytest.param({"documented": False}, False, id="undocumented"),
        ],
    )
    def test_only_an_undocumented_app_exports_no_request_body(
        self, mounted_app: MountedApp, options: dict[str, Any], documented: bool
    ) -> None:
        app = mounted_app(CreateItemInterface, **options)

        assert ("requestBody" in app.openapi()["paths"]["/items/"]["post"]) is documented

    def test_an_undocumented_app_has_no_documentation_urls(self, mounted_app: MountedApp) -> None:
        app = mounted_app(PingInterface, documented=False, openapi_url="/openapi.json")

        assert (app.openapi_url, app.docs_url, app.redoc_url) == (None, None, None)


class TestMountInterfacesBoundaryValidation:
    @pytest.mark.parametrize(
        ("body", "violation"),
        [
            pytest.param(
                {"fullName": 12},
                {"field": "fullName", "message": "Expected `str`, got `int`"},
                id="wrong-type",
            ),
            pytest.param(
                {},
                {"field": "fullName", "message": "Object missing required field `fullName`"},
                id="missing",
            ),
        ],
    )
    def test_a_bad_body_field_is_a_422_naming_that_field(
        self, rest_client: RestClient, body: dict[str, Any], violation: dict[str, str]
    ) -> None:
        response = rest_client(CreateItemInterface).post("/items/", json=body)

        detail = response.json()["detail"]
        assert (response.status_code, detail["code"], detail["violations"]) == (
            422,
            "boundary_validation",
            [violation],
        )

    def test_a_strict_command_refuses_an_internal_field_as_unknown(
        self, rest_client: RestClient, interface_for: InterfaceFor
    ) -> None:
        interface = interface_for(StrictCreateItemUseCase, method="POST")

        response = rest_client(interface).post("/items/", json={"fullName": "a", "tenantId": 42})

        detail = response.json()["detail"]
        assert (response.status_code, detail["code"], detail["violations"]) == (
            422,
            "boundary_validation",
            [{"field": "tenantId", "message": "Object contains unknown field `tenantId`"}],
        )


class TestMountInterfacesBaseModelResult:
    def test_mount_interfaces_basemodel_result_renders_as_json_object(
        self, rest_client: RestClient
    ) -> None:
        response = rest_client(ModelInterface).get("/model/")

        assert (response.status_code, response.json()) == (200, {"fullName": "Alice"})


class TestOpenApiPydanticSchemas:
    def test_openapi_response_schema_for_basemodel_return_type(
        self, openapi_document: InterfaceDocument
    ) -> None:
        document = openapi_document(ModelInterface)

        response_schema = document.resolved(document.response_schema("/model/"))

        assert ("title" in response_schema, sorted(response_schema["properties"])) == (
            False,
            ["fullName"],
        )

    def test_openapi_response_schema_for_basemodel_list_return_type(
        self, openapi_document: InterfaceDocument, interface_for: InterfaceFor
    ) -> None:
        document = openapi_document(interface_for(ModelListResultUseCase, prefix="/models"))

        response_schema = document.response_schema("/models/")

        items = document.resolved(response_schema["items"])
        assert (response_schema["type"], sorted(items["properties"])) == ("array", ["fullName"])

    def test_openapi_response_schema_for_root_model_return_type(
        self, openapi_document: InterfaceDocument, interface_for: InterfaceFor
    ) -> None:
        document = openapi_document(interface_for(RootModelResultUseCase, prefix="/root"))

        response_schema = document.resolved(document.response_schema("/root/"))

        assert sorted(response_schema["properties"]) == ["fullName"]

    def test_openapi_autocrud_list_has_response_schema_and_query_parameters(
        self, openapi_document: InterfaceDocument
    ) -> None:
        document = openapi_document(AutoItems)

        parameters = [parameter["name"] for parameter in document.parameters("/auto-items/")]

        assert (document.response_schema("/auto-items/"), parameters) == (
            {
                "anyOf": [
                    {"$ref": "#/components/schemas/PageResult__AutoItem_"},
                    {"$ref": "#/components/schemas/CursorResult__AutoItem_"},
                ]
            },
            ["page", "limit", "pagination", "after", "cursor", "sort", "direction"],
        )

    def test_openapi_autocrud_summary_uses_generated_docstring(
        self, openapi_document: InterfaceDocument
    ) -> None:
        operation = openapi_document(AutoItems).operation("/auto-items/")

        assert operation["summary"] == "List _AutoItem with filtering, sorting and pagination."

    def test_openapi_autocrud_get_path_param_uses_model_id_type(
        self, openapi_document: InterfaceDocument
    ) -> None:
        id_param = openapi_document(AutoItems).parameter("/auto-items/{id}", "id")

        assert id_param["schema"]["type"] == "integer"


class TestUseCaseSpans:
    def test_a_request_emits_a_use_case_span(self) -> None:
        observer = EventCollector()
        client = HttpTestHarness().build_app(
            interfaces=[PingInterface], observability=Observability([observer])
        )

        client.get("/ping/")

        (start,) = observer.of(Scope.USE_CASE, EventKind.START)
        (end,) = observer.of(Scope.USE_CASE, EventKind.END)
        assert (len(observer.events), start.name, start.meta["route"], end.meta["status_code"]) == (
            2,
            "AcmePingUseCase",
            "/ping/",
            200,
        )

    def test_use_case_span_nests_under_the_request_span_of_a_host_sdk(self) -> None:
        """A host's request span parents the use case span, in the host's own trace.

        The ASGI middleware stands in for what an OTEL HTTP instrumentation does in
        production. Loom never installs a tracer provider globally, so the two
        providers export separately while sharing one context and one trace.
        """
        host = build_recorder()
        loom = build_recorder()
        client = HttpTestHarness().build_app(
            interfaces=[PingInterface],
            observability=loom.runtime,
            middleware=[functools.partial(HostSpanMiddleware, tracer=host.tracer)],
        )

        client.get("/ping/")

        (request,) = host.spans()
        (use_case,) = loom.spans()
        assert (request.name, use_case.name, use_case.parent) == (
            "host:request",
            "use_case:AcmePingUseCase",
            request.get_span_context(),
        )


class TestUnsupportedQueryResponse:
    def test_unsupported_query_answers_400_without_naming_the_store(
        self, rest_client: RestClient
    ) -> None:
        response = rest_client(LookupInterface, raise_server_exceptions=False).get("/lookups/")

        detail = response.json()["detail"]
        assert (response.status_code, detail["code"], detail["message"]) == (
            *UNSUPPORTED_QUERY,
            "The query cannot be served on LookupRecord: only the key 'id' can be queried",
        )
