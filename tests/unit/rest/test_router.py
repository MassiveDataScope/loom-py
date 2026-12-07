"""Unit tests for mount_interfaces and create_fastapi_app."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import date, datetime
from enum import Enum, StrEnum
from typing import Annotated, Any

import msgspec
import pydantic
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from pydantic.alias_generators import to_camel

from loom.core.bootstrap import Kernel, create_kernel
from loom.core.command import Command, Internal
from loom.core.di.container import LoomContainer
from loom.core.di.scope import Scope
from loom.core.errors import InvalidType
from loom.core.model import BaseModel, ColumnField, LoomStruct, String
from loom.core.observability.event import EventKind as ObservabilityEventKind
from loom.core.observability.event import LifecycleEvent as ObservabilityLifecycleEvent
from loom.core.observability.event import Scope as ObservabilityScope
from loom.core.observability.observability import Observability
from loom.core.stores.repository import CursorCodec
from loom.core.stores.repository.query import (
    PageParams,
    PageResult,
    PaginationMode,
    QuerySpec,
)
from loom.core.use_case.field_ref import F
from loom.core.use_case.markers import Exists, Input
from loom.core.use_case.use_case import UseCase
from loom.rest.compiler import (
    InterfaceCompilationError,
    RouteSources,
)
from loom.rest.fastapi.app import create_fastapi_app
from loom.rest.fastapi.router import path_param_annotation
from loom.rest.model import ALL, RestApiDefaults, RestInterface, RestRoute
from loom.stores.sqlalchemy.query_compiler import QuerySpecCompiler
from loom.stores.sqlalchemy.schema import compile_all, get_compiled
from loom.testing import make
from tests.unit.rest.doubles import CompileColumns, MakeRouterApp

# ---------------------------------------------------------------------------
# Dummy use cases
# ---------------------------------------------------------------------------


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


class CreateItemUseCase(UseCase[Any, dict[str, Any]]):
    async def execute(self, cmd: CreateItemCmd = Input()) -> dict[str, Any]:
        await asyncio.sleep(0)
        return {"full_name": cmd.full_name}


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


class IntItemUseCase(UseCase[Any, dict[str, Any]]):
    async def execute(self, item_id: int, **kwargs: Any) -> dict[str, Any]:
        await asyncio.sleep(0)
        return {"item_id": item_id}


class UnsetIntItemUseCase(IntItemUseCase):
    async def execute(  # type: ignore[override]
        self, item_id: int | msgspec.UnsetType, **kwargs: Any
    ) -> dict[str, Any]:
        return {"item_id": item_id}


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


FILTERS_SEEN: list[dict[str, Any]] = []
"""The filter values each entry filter double received, in call order."""


class EntryFilterValuesUseCase(UseCase[_Entry, PageResult[_Entry]]):
    """Answers with entries, so a column it filters on must be one they show."""

    def __init__(self) -> None:
        super().__init__()

    async def execute(self, query: QuerySpec, **kwargs: Any) -> PageResult[_Entry]:
        await asyncio.sleep(0)
        assert query.filters is not None
        FILTERS_SEEN.append(self.seen({spec.field: spec.value for spec in query.filters.filters}))
        return PageResult.from_page([], 0, make(PageParams, page=1, limit=1))

    def seen(self, values: dict[str, Any]) -> dict[str, Any]:
        return values


class EntryFilterTypesUseCase(EntryFilterValuesUseCase):
    def seen(self, values: dict[str, Any]) -> dict[str, Any]:
        return {field: type(value).__name__ for field, value in values.items()}


SORTS_SEEN: list[list[list[str]]] = []
"""The sort each ``EntrySortUseCase`` call received, in call order."""


class EntrySortUseCase(UseCase[_Entry, PageResult[_Entry]]):
    """Answers with entries, so a column it sorts by must be one they show."""

    def __init__(self) -> None:
        super().__init__()

    async def execute(self, query: QuerySpec, **kwargs: Any) -> PageResult[_Entry]:
        await asyncio.sleep(0)
        SORTS_SEEN.append([[spec.field, spec.direction] for spec in query.sort])
        return PageResult.from_page([], 0, make(PageParams, page=1, limit=1))


class DocUseCase(UseCase[Any, str]):
    """Doc summary from use case.

    Extended documentation for OpenAPI description.
    """

    async def execute(self, **kwargs: Any) -> str:
        await asyncio.sleep(0)
        return "ok"


class _ExistsUserRecord(LoomStruct):
    email: str


class _ExistsCheckEmailCmd(Command, frozen=True):
    email: str


class _ExistsCheckEmailUseCase(UseCase[_ExistsUserRecord, bool]):
    async def execute(
        self,
        cmd: _ExistsCheckEmailCmd = Input(),
        email_exists: bool = Exists(_ExistsUserRecord, from_command="email", against="email"),
    ) -> bool:
        await asyncio.sleep(0)
        return email_exists


class _AutoItem(LoomStruct):
    id: int
    name: str


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _resolve_schema(schema_ref: dict[str, Any], openapi_doc: dict[str, Any]) -> dict[str, Any]:
    """Follow a ``$ref`` to its component definition when present."""
    ref = schema_ref.get("$ref", "")
    if ref.startswith("#/components/schemas/"):
        name = ref.removeprefix("#/components/schemas/")
        return openapi_doc["components"]["schemas"][name]  # type: ignore[no-any-return]
    return schema_ref


class RecordingObservabilityObserver:
    def __init__(self) -> None:
        self.events: list[ObservabilityLifecycleEvent] = []

    def on_event(self, event: ObservabilityLifecycleEvent) -> None:
        self.events.append(event)


# ---------------------------------------------------------------------------
# create_fastapi_app — integration
# ---------------------------------------------------------------------------


class _FakeConfig:
    debug: bool = False

    @classmethod
    def build_kernel(cls, *use_cases: type[UseCase[Any, Any]]) -> Kernel:
        return create_kernel(config=cls(), use_cases=list(use_cases))


class TestRoutesArgument:
    """``routes`` is the one way to name the interfaces to mount."""

    def test_routes_are_required(self) -> None:
        result = _FakeConfig.build_kernel(AcmePingUseCase)
        observability = Observability.noop()
        with pytest.raises(TypeError, match="routes"):
            create_fastapi_app(result, observability=observability)  # type: ignore[call-arg]

    def test_the_interfaces_keyword_is_refused(self) -> None:
        class IFace(RestInterface[str]):
            prefix = "/ping"
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        result = _FakeConfig.build_kernel(AcmePingUseCase)
        observability = Observability.noop()
        with pytest.raises(TypeError, match="routes"):
            create_fastapi_app(  # type: ignore[call-arg]
                result,
                interfaces=[IFace],
                observability=observability,
            )

    def test_a_bare_sequence_names_route_sources(self) -> None:
        class IFace(RestInterface[str]):
            prefix = "/ping"
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        result = _FakeConfig.build_kernel(AcmePingUseCase)
        observability = Observability.noop()
        with pytest.raises(TypeError, match="RouteSources"):
            create_fastapi_app(
                result,
                [IFace],  # type: ignore[arg-type]
                observability=observability,
            )


class TestMountInterfacesRouting:
    def test_mount_interfaces_registers_route(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/ping"
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        response = client.get("/ping/")
        assert response.status_code == 200
        assert response.json() == "pong"

    def test_mount_interfaces_content_type_is_json(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/ping"
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        response = client.get("/ping/")
        assert "application/json" in response.headers["content-type"]

    @pytest.mark.parametrize(
        ("annotation", "expected"),
        [
            pytest.param(int, int, id="plain"),
            pytest.param(Annotated[int | None, "doc"], int, id="annotated-optional"),
            pytest.param(int | msgspec.UnsetType, int, id="unset"),
            pytest.param(int | str, str, id="union"),
            pytest.param(Any, str, id="any"),
        ],
    )
    def test_a_path_parameter_validates_as_the_class_its_annotation_stands_for(
        self, annotation: object, expected: type
    ) -> None:
        assert path_param_annotation("id", {"id": annotation}) is expected

    def test_mount_interfaces_path_param_extracted(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[dict[str, Any]]):
            prefix = "/items"
            routes = (RestRoute(use_case=ItemUseCase, method="GET", path="/{item_id}"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        response = client.get("/items/42")
        assert response.status_code == 200
        assert response.json()["item_id"] == "42"

    @pytest.mark.parametrize(
        "use_case",
        [
            pytest.param(IntItemUseCase, id="plain"),
            pytest.param(UnsetIntItemUseCase, id="unset"),
        ],
    )
    def test_mount_interfaces_path_param_typed_from_execute_signature(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
        use_case: type[UseCase[Any, dict[str, Any]]],
    ) -> None:
        class IFace(RestInterface[dict[str, Any]]):
            prefix = "/typed-items"
            routes = (RestRoute(use_case=use_case, method="GET", path="/{item_id}"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        response = client.get("/typed-items/42")
        assert response.status_code == 200
        assert response.json()["item_id"] == 42

    @pytest.mark.parametrize(
        "use_case",
        [
            pytest.param(IntItemUseCase, id="plain"),
            pytest.param(UnsetIntItemUseCase, id="unset"),
        ],
    )
    def test_mount_interfaces_path_param_validation_uses_typed_signature(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
        use_case: type[UseCase[Any, dict[str, Any]]],
    ) -> None:
        class IFace(RestInterface[dict[str, Any]]):
            prefix = "/typed-items"
            routes = (RestRoute(use_case=use_case, method="GET", path="/{item_id}"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        assert client.get("/typed-items/not-an-int").status_code == 422

    def test_mount_interfaces_status_code_respected(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/things"
            routes = (
                RestRoute(use_case=AcmePingUseCase, method="POST", path="/", status_code=201),
            )

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        response = client.post("/things/")
        assert response.status_code == 201

    def test_mount_interfaces_multiple_routes(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[Any]):
            prefix = "/v1"
            routes = (
                RestRoute(use_case=AcmePingUseCase, method="GET", path="/ping"),
                RestRoute(use_case=ItemUseCase, method="GET", path="/items/{item_id}"),
            )

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        assert client.get("/v1/ping").json() == "pong"
        assert client.get("/v1/items/7").json()["item_id"] == "7"


class TestMountInterfacesRequestBody:
    def test_mount_interfaces_request_body_decoded(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[dict[str, Any]]):
            prefix = "/echo"
            routes = (RestRoute(use_case=EchoUseCase, method="POST", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        response = client.post("/echo/", json={"name": "loom"})
        assert response.status_code == 200
        assert response.json() == {"status": "received"}

    def test_mount_interfaces_empty_body_no_payload(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/ping"
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        response = client.get("/ping/")
        assert response.status_code == 200


class TestMountInterfacesProfile:
    def test_mount_interfaces_rejects_profile_query_when_not_exposed(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/ping"
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        response = client.get("/ping/?profile=detail")
        assert response.status_code == 400
        assert "not allowed" in response.json()["detail"]

    def test_mount_interfaces_passes_default_profile_when_use_case_accepts_it(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[dict[str, Any]]):
            prefix = "/items"
            profile_default = "summary"
            routes = (RestRoute(use_case=ProfileAwareUseCase, method="GET", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        response = client.get("/items/")
        assert response.status_code == 200
        assert response.json() == {"profile": "summary"}

    def test_mount_interfaces_accepts_profile_query_when_exposed(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[dict[str, Any]]):
            prefix = "/items"
            expose_profile = True
            allowed_profiles = ("summary", "detail")
            profile_default = "summary"
            routes = (RestRoute(use_case=ProfileAwareUseCase, method="GET", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        response = client.get("/items/?profile=detail")
        assert response.status_code == 200
        assert response.json() == {"profile": "detail"}

    def test_mount_interfaces_rejects_disallowed_profile_query(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[dict[str, Any]]):
            prefix = "/items"
            expose_profile = True
            allowed_profiles = ("summary",)
            routes = (RestRoute(use_case=ProfileAwareUseCase, method="GET", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        response = client.get("/items/?profile=detail")
        assert response.status_code == 400
        assert "Invalid profile" in response.json()["detail"]


class TestMountInterfacesPagination:
    def test_mount_interfaces_builds_query_spec_from_offset_url_params(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[dict[str, Any]]):
            prefix = "/items"
            routes = (RestRoute(use_case=QueryAwareUseCase, method="GET", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        response = client.get("/items/?page=2&limit=10")
        assert response.status_code == 200
        assert response.json() == {
            "pagination": PaginationMode.OFFSET.value,
            "page": 2,
            "limit": 10,
            "cursor": None,
            "filter_field": None,
            "filter_op": None,
            "filter_value": None,
            "sort_field": None,
            "sort_direction": None,
        }

    def test_mount_interfaces_builds_query_spec_from_cursor_url_params(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[dict[str, Any]]):
            prefix = "/items"
            routes = (RestRoute(use_case=QueryAwareUseCase, method="GET", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        response = client.get("/items/?after=abc123&limit=1")
        assert response.status_code == 200
        assert response.json() == {
            "pagination": PaginationMode.CURSOR.value,
            "page": 1,
            "limit": 1,
            "cursor": "abc123",
            "filter_field": None,
            "filter_op": None,
            "filter_value": None,
            "sort_field": None,
            "sort_direction": None,
        }

    def test_mount_interfaces_refuses_a_page_whose_offset_overflows(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[dict[str, Any]]):
            prefix = "/items"
            routes = (RestRoute(use_case=QueryAwareUseCase, method="GET", path="/"),)

        client = TestClient(make_router_app(*compile_columns(IFace)), raise_server_exceptions=False)

        response = client.get(f"/items/?page={2**63}&limit=2")

        assert response.status_code == 400
        detail = response.json()["detail"]
        assert detail["code"] == "query_validation"
        assert [violation["field"] for violation in detail["violations"]] == ["page"]

    def test_mount_interfaces_uses_compiled_default_pagination_mode(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[dict[str, Any]]):
            prefix = "/items"
            pagination_mode = PaginationMode.CURSOR
            routes = (RestRoute(use_case=QueryAwareUseCase, method="GET", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        response = client.get("/items/?limit=1")
        assert response.status_code == 200
        assert response.json()["pagination"] == PaginationMode.CURSOR.value

    def test_mount_interfaces_rejects_pagination_override_when_disabled(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[dict[str, Any]]):
            prefix = "/items"
            pagination_mode = PaginationMode.OFFSET
            allow_pagination_override = False
            routes = (RestRoute(use_case=QueryAwareUseCase, method="GET", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        response = client.get("/items/?pagination=cursor")
        assert response.status_code == 400
        assert "cannot override" in response.json()["detail"]


class TestMountInterfacesFilters:
    def _entry_client(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
        use_case: type[UseCase[_Entry, Any]] = EntryFilterValuesUseCase,
    ) -> TestClient:
        class IFace(RestInterface[_Entry]):
            prefix = "/entries"
            filterable = (
                F(_Entry).code,
                F(_Entry).rank,
                F(_Entry).quota,
                "active",
                "tone",
                "phase",
                "due",
                "seen_at",
                "sort_order",
                "nickname",
            )
            routes = (
                RestRoute(
                    use_case=use_case,
                    method="GET",
                    path="/",
                    sortable=(F(_Entry).seen_at,) if use_case is EntrySortUseCase else None,
                ),
            )

        return TestClient(make_router_app(*compile_columns(IFace)), raise_server_exceptions=False)

    def _filters_seen(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
        query: str,
        use_case: type[EntryFilterValuesUseCase] = EntryFilterValuesUseCase,
    ) -> dict[str, Any]:
        FILTERS_SEEN.clear()
        response = self._entry_client(make_router_app, compile_columns, use_case).get(
            f"/entries/?{query}"
        )
        assert response.status_code == 200, response.text
        (values,) = FILTERS_SEEN
        return values

    @staticmethod
    def _refusal(response: Any) -> dict[str, Any]:
        assert response.status_code == 400
        detail: dict[str, Any] = response.json()["detail"]
        assert detail["code"] == "unsupported_query"
        return {key: value for key, value in detail.items() if key != "trace_id"}

    def test_mount_interfaces_answers_400_when_the_repository_refuses_a_filter_field(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
        ephemeral_cursor_codec: CursorCodec,
    ) -> None:
        class IdOnlyFilterUseCase(CompiledFilterUseCase):
            allowed_fields = frozenset({"id"})
            cursor_codec = ephemeral_cursor_codec

        class IFace(RestInterface[str]):
            prefix = "/rows"
            filterable = ALL
            allow_pagination_override = False
            routes = (RestRoute(use_case=IdOnlyFilterUseCase, method="GET", path="/"),)

        client = TestClient(make_router_app(*compile_columns(IFace)), raise_server_exceptions=False)

        response = client.get("/rows/?rank=7")

        assert response.status_code == 400
        body = response.json()["detail"]
        assert body["code"] == "unsupported_query"
        assert "rank" in body["message"]

    @pytest.mark.parametrize(
        ("query", "expected"),
        [
            ("sort=seenAt", [["seen_at", "ASC"]]),
            ("sort=id&direction=DESC", [["id", "DESC"]]),
        ],
    )
    def test_mount_interfaces_sorts_by_a_declared_column_or_the_primary_key(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
        query: str,
        expected: list[list[str]],
    ) -> None:
        SORTS_SEEN.clear()
        response = self._entry_client(make_router_app, compile_columns, EntrySortUseCase).get(
            f"/entries/?{query}"
        )

        assert response.status_code == 200
        assert [expected] == SORTS_SEEN

    def test_mount_interfaces_refuses_a_sort_on_any_undeclared_column_alike(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        client = self._entry_client(make_router_app, compile_columns, EntrySortUseCase)

        existing = self._refusal(client.get("/entries/?sort=code"))
        missing = self._refusal(client.get("/entries/?sort=nope"))

        assert existing["message"].replace("'code'", "'nope'") == missing["message"]

    @pytest.mark.parametrize("query", ["id=1", "id__like=1%25", "id__is_null=true"])
    def test_mount_interfaces_refuses_a_filter_on_an_undeclared_field_for_every_operator(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
        query: str,
    ) -> None:
        detail = self._refusal(
            self._entry_client(make_router_app, compile_columns).get(f"/entries/?{query}")
        )

        assert detail["message"] == "Filtering on field 'id' is not allowed by this route."

    @pytest.mark.parametrize(
        ("query", "message"),
        [
            ("code__exists=true", "Operator 'exists' is not supported by this route."),
            ("code__not_exists=true", "Operator 'not_exists' is not supported by this route."),
            ("rank__like=1%25", "Operator 'like' applies to text fields only."),
            ("rank__ilike=1%25", "Operator 'ilike' applies to text fields only."),
        ],
    )
    def test_mount_interfaces_refuses_an_operator_the_declared_field_cannot_take(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
        query: str,
        message: str,
    ) -> None:
        assert (
            self._refusal(
                self._entry_client(make_router_app, compile_columns).get(f"/entries/?{query}")
            )["message"]
            == message
        )

    @pytest.mark.parametrize("raw", ["0123", "true", "1.5"])
    def test_mount_interfaces_keeps_a_string_field_filter_value_as_sent(
        self, make_router_app: MakeRouterApp, compile_columns: CompileColumns, raw: str
    ) -> None:
        assert self._filters_seen(make_router_app, compile_columns, f"code={raw}") == {"code": raw}

    @pytest.mark.parametrize(
        ("query", "expected"),
        [
            ("rank=7", {"rank": 7}),
            ("sortOrder=4", {"sort_order": 4}),
            ("quota__gt=0", {"quota": 0}),
            ("code__like=01%25", {"code": "01%"}),
        ],
    )
    def test_mount_interfaces_converts_a_filter_value_by_its_field_type(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
        query: str,
        expected: dict[str, Any],
    ) -> None:
        assert self._filters_seen(make_router_app, compile_columns, query) == expected

    @pytest.mark.parametrize(
        ("query", "expected"),
        [("nickname=ann", {"nickname": "ann"}), ("nickname__like=an%25", {"nickname": "an%"})],
    )
    def test_mount_interfaces_filters_an_unset_text_column_by_value_and_pattern(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
        query: str,
        expected: dict[str, Any],
    ) -> None:
        assert self._filters_seen(make_router_app, compile_columns, query) == expected

    def test_mount_interfaces_builds_enum_and_temporal_filter_values(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        seen = self._filters_seen(
            make_router_app,
            compile_columns,
            "tone=dark&due=2026-01-02&seen_at__gte=2026-01-02T03:04:05Z",
            EntryFilterTypesUseCase,
        )

        assert seen == {"tone": "_Tone", "due": "date", "seen_at": "datetime"}

    def test_mount_interfaces_filters_a_str_enum_column_declared_filterable_by_its_value(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        assert self._filters_seen(make_router_app, compile_columns, "phase=closed") == {
            "phase": "closed"
        }
        assert self._filters_seen(
            make_router_app, compile_columns, "phase=closed", EntryFilterTypesUseCase
        ) == {"phase": "_Phase"}

    @pytest.mark.parametrize(
        ("query", "field"),
        [("rank=s3cr3t", "rank"), ("active=1", "active"), ("rank__in=1,s3cr3t", "rank")],
    )
    def test_mount_interfaces_answers_400_when_a_filter_value_is_not_its_field_type(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
        query: str,
        field: str,
    ) -> None:
        response = self._entry_client(make_router_app, compile_columns).get(f"/entries/?{query}")

        assert response.status_code == 400
        body = response.json()["detail"]
        assert body["code"] == "query_validation"
        assert [violation["field"] for violation in body["violations"]] == [field]
        assert "s3cr3t" not in response.text

    @pytest.mark.parametrize(
        ("query", "expected"),
        [
            ("rank__in=1,2,3", {"rank": [1, 2, 3]}),
            ("code__in=01,true,2.5", {"code": ["01", "true", "2.5"]}),
        ],
    )
    def test_mount_interfaces_converts_each_in_filter_item_by_its_field_type(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
        query: str,
        expected: dict[str, Any],
    ) -> None:
        assert self._filters_seen(make_router_app, compile_columns, query) == expected


class TestMountInterfacesOpenApi:
    def test_mount_interfaces_tags_on_routes(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/ping"
            tags = ("Pings",)
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        # Verify OpenAPI schema has the tag on the route
        client = TestClient(app)
        schema = client.get("/openapi.json").json()
        operation = schema["paths"]["/ping/"]["get"]
        assert "Pings" in operation.get("tags", [])

    def test_the_operation_is_named_after_the_use_case(
        self, make_router_app: MakeRouterApp, compile_columns: CompileColumns
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/ping"
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        schema = TestClient(make_router_app(*compile_columns(IFace))).get("/openapi.json").json()

        assert schema["paths"]["/ping/"]["get"]["operationId"] == "handle_AcmePingUseCase_ping__get"

    def test_every_route_endpoint_is_a_coroutine_function(
        self, make_router_app: MakeRouterApp, compile_columns: CompileColumns
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/ping"
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        app = make_router_app(*compile_columns(IFace))
        endpoints = [r.endpoint for r in app.routes if getattr(r, "path", "") == "/ping/"]

        assert endpoints
        assert all(asyncio.iscoroutinefunction(endpoint) for endpoint in endpoints)

    def test_mount_interfaces_uses_use_case_docstring_for_route_docs(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/docs"
            routes = (RestRoute(use_case=DocUseCase, method="GET", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        schema = client.get("/openapi.json").json()
        operation = schema["paths"]["/docs/"]["get"]
        assert operation["summary"] == "Doc summary from use case."
        assert "Extended documentation" in operation["description"]

    def test_openapi_response_schema_inferred_from_use_case_return_type(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/ping"
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        schema = client.get("/openapi.json").json()
        response_schema = schema["paths"]["/ping/"]["get"]["responses"]["200"]["content"][
            "application/json"
        ]["schema"]
        assert response_schema["type"] == "string"

    def test_openapi_request_schema_from_command_excludes_internal_fields(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[dict[str, Any]]):
            prefix = "/items"
            routes = (RestRoute(use_case=CreateItemUseCase, method="POST", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        schema = client.get("/openapi.json").json()
        raw_schema = schema["paths"]["/items/"]["post"]["requestBody"]["content"][
            "application/json"
        ]["schema"]
        request_schema = _resolve_schema(raw_schema, schema)
        properties = request_schema["properties"]
        assert "fullName" in properties
        assert "tenant_id" not in properties

    def test_openapi_request_schema_for_plain_command_type(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[dict[str, Any]]):
            prefix = "/plain"
            routes = (RestRoute(use_case=PlainCreateUseCase, method="POST", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        schema = client.get("/openapi.json").json()
        raw_schema = schema["paths"]["/plain/"]["post"]["requestBody"]["content"][
            "application/json"
        ]["schema"]
        request_schema = _resolve_schema(raw_schema, schema)
        assert request_schema["type"] == "object"
        assert "full_name" in request_schema["properties"]


class TestMountInterfacesBoundaryValidation:
    def test_mount_interfaces_bad_body_field_maps_to_422_boundary_validation(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[dict[str, Any]]):
            prefix = "/items"
            routes = (RestRoute(use_case=CreateItemUseCase, method="POST", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        response = client.post("/items/", json={"fullName": 12})
        assert response.status_code == 422
        detail = response.json()["detail"]
        assert detail["code"] == "boundary_validation"
        assert detail["violations"] == [
            {"field": "fullName", "message": "Expected `str`, got `int`"}
        ]

    def test_mount_interfaces_missing_body_field_reports_that_field(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[dict[str, Any]]):
            prefix = "/items"
            routes = (RestRoute(use_case=CreateItemUseCase, method="POST", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        response = client.post("/items/", json={})
        assert response.status_code == 422
        assert response.json()["detail"]["violations"][0]["field"] == "fullName"


class TestMountInterfacesBaseModelResult:
    def test_mount_interfaces_basemodel_result_renders_as_json_object(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[Any]):
            prefix = "/model"
            routes = (RestRoute(use_case=ModelResultUseCase, method="GET", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        response = client.get("/model/")
        assert response.status_code == 200
        assert response.json() == {"fullName": "Alice"}


class TestOpenApiPydanticSchemas:
    def test_openapi_response_schema_for_basemodel_return_type(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[Any]):
            prefix = "/model"
            routes = (RestRoute(use_case=ModelResultUseCase, method="GET", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        schema = client.get("/openapi.json").json()
        raw_schema = schema["paths"]["/model/"]["get"]["responses"]["200"]["content"][
            "application/json"
        ]["schema"]
        response_schema = _resolve_schema(raw_schema, schema)
        assert "fullName" in response_schema["properties"]
        assert "title" not in response_schema

    def test_openapi_response_schema_for_basemodel_list_return_type(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[Any]):
            prefix = "/models"
            routes = (RestRoute(use_case=ModelListResultUseCase, method="GET", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        schema = client.get("/openapi.json").json()
        response_schema = schema["paths"]["/models/"]["get"]["responses"]["200"]["content"][
            "application/json"
        ]["schema"]
        assert response_schema["type"] == "array"
        items_schema = _resolve_schema(response_schema["items"], schema)
        assert "fullName" in items_schema["properties"]

    def test_openapi_response_schema_for_root_model_return_type(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[Any]):
            prefix = "/root"
            routes = (RestRoute(use_case=RootModelResultUseCase, method="GET", path="/"),)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        schema = client.get("/openapi.json").json()
        raw_schema = schema["paths"]["/root/"]["get"]["responses"]["200"]["content"][
            "application/json"
        ]["schema"]
        response_schema = _resolve_schema(raw_schema, schema)
        assert "fullName" in response_schema["properties"]

    def test_openapi_autocrud_list_has_response_schema_and_query_parameters(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[_AutoItem]):
            prefix = "/auto-items"
            auto = True
            include = ("list",)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        schema = client.get("/openapi.json").json()
        operation = schema["paths"]["/auto-items/"]["get"]

        response_schema = operation["responses"]["200"]["content"]["application/json"]["schema"]
        assert response_schema

        parameter_names = {parameter["name"] for parameter in operation["parameters"]}
        expected_params = {"page", "limit", "pagination", "after", "cursor", "sort", "direction"}
        assert expected_params <= parameter_names

    def test_openapi_autocrud_summary_uses_generated_docstring(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[_AutoItem]):
            prefix = "/auto-docs"
            auto = True
            include = ("list",)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        schema = client.get("/openapi.json").json()
        operation = schema["paths"]["/auto-docs/"]["get"]
        assert operation["summary"] == "List _AutoItem with filtering, sorting and pagination."

    def test_openapi_autocrud_get_path_param_uses_model_id_type(
        self,
        make_router_app: MakeRouterApp,
        compile_columns: CompileColumns,
    ) -> None:
        class IFace(RestInterface[_AutoItem]):
            prefix = "/auto-item"
            auto = True
            include = ("get",)

        routes = compile_columns(IFace)
        app = make_router_app(*routes)
        client = TestClient(app)
        schema = client.get("/openapi.json").json()
        operation = schema["paths"]["/auto-item/{id}"]["get"]
        id_param = next(param for param in operation["parameters"] if param["name"] == "id")
        assert id_param["schema"]["type"] == "integer"


class TestCreateFastApiApp:
    def test_invalid_route_sources_report_a_rest_compilation_error(self) -> None:
        kernel = _FakeConfig.build_kernel(AcmePingUseCase)

        with pytest.raises(InvalidType, match="REST compilation requires routes as RouteSources"):
            create_fastapi_app(kernel, routes=[])  # type: ignore[arg-type]

    def test_create_fastapi_app_returns_fastapi_instance(
        self,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/ping"
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        result = _FakeConfig.build_kernel(AcmePingUseCase)
        app = create_fastapi_app(
            result,
            routes=RouteSources(python=[IFace]),
            observability=Observability.noop(),
        )
        assert isinstance(app, FastAPI)

    def test_create_fastapi_app_routes_work(
        self,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/ping"
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        result = _FakeConfig.build_kernel(AcmePingUseCase)
        app = create_fastapi_app(
            result,
            routes=RouteSources(python=[IFace]),
            observability=Observability.noop(),
        )
        client = TestClient(app)
        assert client.get("/ping/").json() == "pong"

    def test_create_fastapi_app_accepts_fastapi_kwargs(
        self,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/ping"
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        result = _FakeConfig.build_kernel(AcmePingUseCase)
        app = create_fastapi_app(
            result,
            routes=RouteSources(python=[IFace]),
            observability=Observability.noop(),
            title="My API",
            version="2.0.0",
        )
        assert app.title == "My API"
        assert app.version == "2.0.0"

    def test_create_fastapi_app_multiple_interfaces(
        self,
    ) -> None:
        class PingIFace(RestInterface[str]):
            prefix = "/ping"
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        class ItemIFace(RestInterface[dict[str, Any]]):
            prefix = "/items"
            routes = (RestRoute(use_case=ItemUseCase, method="GET", path="/{item_id}"),)

        result = _FakeConfig.build_kernel(AcmePingUseCase, ItemUseCase)
        app = create_fastapi_app(
            result,
            routes=RouteSources(python=[PingIFace, ItemIFace]),
            observability=Observability.noop(),
        )
        client = TestClient(app)
        assert client.get("/ping/").json() == "pong"
        assert client.get("/items/99").json()["item_id"] == "99"

    def test_create_fastapi_app_uncompiled_use_case_raises(
        self,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/ping"
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        # bootstrap with NO use cases — AcmePingUseCase not compiled
        result = _FakeConfig.build_kernel()
        observability = Observability.noop()
        route_sources = RouteSources(python=[IFace])
        with pytest.raises(InterfaceCompilationError, match="not been compiled"):
            create_fastapi_app(
                result,
                routes=route_sources,
                observability=observability,
            )

    def test_create_fastapi_app_accepts_defaults(
        self,
        ephemeral_cursor_codec: CursorCodec,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/ping"
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        result = _FakeConfig.build_kernel(AcmePingUseCase)
        result.container.register_instance(CursorCodec, ephemeral_cursor_codec)
        defaults = RestApiDefaults(pagination_mode=PaginationMode.CURSOR)
        app = create_fastapi_app(
            result,
            routes=RouteSources(python=[IFace]),
            observability=Observability.noop(),
            defaults=defaults,
        )
        assert isinstance(app, FastAPI)

    @pytest.mark.parametrize(
        "registered",
        [None, CursorCodec.disabled()],
        ids=["no-codec-registered", "disabled-codec-registered"],
    )
    def test_a_cursor_route_without_a_cursor_key_fails_at_start_up_naming_it(
        self, registered: CursorCodec | None
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/ping"
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        defaults = RestApiDefaults(pagination_mode=PaginationMode.CURSOR)
        result = _FakeConfig.build_kernel(AcmePingUseCase)
        if registered is not None:
            result.container.register_instance(CursorCodec, registered)

        with pytest.raises(
            InterfaceCompilationError, match=r"IFace.*GET.*stores\.settings\.cursors"
        ):
            create_fastapi_app(
                result,
                routes=RouteSources(python=[IFace]),
                observability=Observability.noop(),
                defaults=defaults,
            )

    def test_a_paging_route_that_lets_callers_choose_cursor_compiles_without_a_cursor_key(
        self,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/items"
            routes = (RestRoute(use_case=QueryAwareUseCase, method="GET", path="/"),)

        app = create_fastapi_app(
            _FakeConfig.build_kernel(QueryAwareUseCase),
            routes=RouteSources(python=[IFace]),
            observability=Observability.noop(),
            defaults=RestApiDefaults(allow_pagination_override=True),
        )

        assert isinstance(app, FastAPI)

    def test_an_offset_route_without_a_cursor_key_compiles(self) -> None:
        class IFace(RestInterface[str]):
            prefix = "/ping"
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        app = create_fastapi_app(
            _FakeConfig.build_kernel(AcmePingUseCase),
            routes=RouteSources(python=[IFace]),
            observability=Observability.noop(),
        )

        assert isinstance(app, FastAPI)

    def test_create_fastapi_app_exists_marker_uses_registered_repository(
        self,
    ) -> None:
        class _UsersIFace(RestInterface[bool]):
            prefix = "/users"
            routes = (RestRoute(use_case=_ExistsCheckEmailUseCase, method="POST", path="/exists"),)

        class _FakeRepo:
            model = _ExistsUserRecord

            async def exists_by(self, field: str, value: Any) -> bool:
                await asyncio.sleep(0)
                return field == "email" and value == "taken@example.com"

        _repo = _FakeRepo()
        _token = ("repo", _ExistsUserRecord)

        def _register_repo(container: LoomContainer) -> None:
            container.register(_token, lambda: _repo, scope=Scope.APPLICATION)
            container.register_repo(_ExistsUserRecord, _token)

        result = create_kernel(
            config=_FakeConfig(),
            use_cases=[_ExistsCheckEmailUseCase],
            modules=[_register_repo],
        )
        app = create_fastapi_app(
            result,
            routes=RouteSources(python=[_UsersIFace]),
            observability=Observability.noop(),
        )
        client = TestClient(app)

        response = client.post("/users/exists", json={"email": "taken@example.com"})
        assert response.status_code == 200
        assert response.json() is True


class TestUseCaseSpans:
    def test_create_fastapi_app_emits_use_case_span(
        self,
    ) -> None:
        class IFace(RestInterface[str]):
            prefix = "/ping"
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        observer = RecordingObservabilityObserver()
        runtime = Observability([observer])
        result = _FakeConfig.build_kernel(AcmePingUseCase)
        app = create_fastapi_app(
            result,
            routes=RouteSources(python=[IFace]),
            observability=runtime,
        )
        client = TestClient(app)
        response = client.get("/ping/")

        assert response.status_code == 200
        assert [event.kind for event in observer.events] == [
            ObservabilityEventKind.START,
            ObservabilityEventKind.END,
        ]
        assert observer.events[0].scope is ObservabilityScope.USE_CASE
        assert observer.events[0].name == "AcmePingUseCase"
        assert observer.events[0].meta["route"] == "/ping/"
        assert observer.events[1].meta["status_code"] == 200

    def test_use_case_span_nests_under_the_request_span_of_a_host_sdk(
        self,
    ) -> None:
        """A host's request span parents the use case span, in the host's own trace.

        The ASGI middleware stands in for what an OTEL HTTP instrumentation does in
        production. Loom never installs a tracer provider globally, so the two
        providers export separately while sharing one context and one trace.
        """

        class IFace(RestInterface[str]):
            prefix = "/ping"
            routes = (RestRoute(use_case=AcmePingUseCase, method="GET", path="/"),)

        host_exporter = InMemorySpanExporter()
        host_provider = TracerProvider()
        host_provider.add_span_processor(SimpleSpanProcessor(host_exporter))
        loom_exporter = InMemorySpanExporter()
        loom_provider = TracerProvider()
        loom_provider.add_span_processor(SimpleSpanProcessor(loom_exporter))
        host_tracer = host_provider.get_tracer("host.sdk")

        class _HostSpanMiddleware:
            """Pure-ASGI middleware, so its span is current in the endpoint's task."""

            def __init__(self, app: Any) -> None:
                self.app = app

            async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
                if scope["type"] != "http":
                    await self.app(scope, receive, send)
                    return
                with host_tracer.start_as_current_span("host:request"):
                    await self.app(scope, receive, send)

        result = _FakeConfig.build_kernel(AcmePingUseCase)
        app = create_fastapi_app(
            result,
            routes=RouteSources(python=[IFace]),
            observability=Observability([], tracer=loom_provider.get_tracer("loom.rest")),
        )
        app.add_middleware(_HostSpanMiddleware)

        assert TestClient(app).get("/ping/").status_code == 200

        host_spans = host_exporter.get_finished_spans()
        loom_spans = loom_exporter.get_finished_spans()
        assert [span.name for span in host_spans] == ["host:request"]
        assert [span.name for span in loom_spans] == ["use_case:AcmePingUseCase"]

        request_context = host_spans[0].get_span_context()
        use_case_context = loom_spans[0].get_span_context()
        use_case_parent = loom_spans[0].parent
        assert request_context is not None
        assert use_case_context is not None
        assert use_case_parent is not None
        assert use_case_parent.span_id == request_context.span_id
        assert use_case_context.trace_id == request_context.trace_id
