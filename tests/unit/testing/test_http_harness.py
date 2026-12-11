"""Unit tests for HttpTestHarness."""

from __future__ import annotations

from typing import Any, Protocol, cast

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.core.command.base import Command
from loom.core.config import ConfigError
from loom.core.environment import Environment
from loom.core.errors import Conflict, NotFound
from loom.core.logger import LogIdentity, LogRuntime
from loom.core.model import BaseModel, ColumnField
from loom.core.observability.observability import Observability
from loom.core.stores.repository import CursorCodec, Readable
from loom.core.stores.repository.query import PaginationMode, QuerySpec
from loom.core.use_case.constants import CrudOp
from loom.core.use_case.markers import Exists, Input
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestApiDefaults, RestInterface, RestRoute
from loom.testing import make
from loom.testing.http_harness import HttpTestHarness
from loom.testing.in_memory import InMemoryRepository
from loom.testing.overrides import Override
from tests.helpers.jobs import JobActivity
from tests.helpers.store_plugins import NO_PLUGIN
from tests.unit.testing._doubles import (
    AcmeUserRecord,
    BuiltHarness,
    Product,
    ProductInterface,
    TakenEmailRepository,
)


class Tag(BaseModel):
    __tablename__ = "harness_tags"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    label: str = ColumnField(length=64)


class GetTagUseCase(UseCase[Tag, Tag | None]):
    async def execute(self, tag_id: int) -> Tag | None:
        return await self.main_repo.get_by_id(tag_id)


class TagInterface(RestInterface[Tag]):
    prefix = "/tags"
    routes = (make(RestRoute, use_case=GetTagUseCase, method="GET", path="/{tag_id}"),)


class TestGetWithInMemoryRepo:
    def test_returns_seeded_entity(self) -> None:
        repo: InMemoryRepository[Product] = InMemoryRepository(Product)
        repo.seed(make(Product, id=1, name="Widget"))

        harness = HttpTestHarness()
        harness.inject_repo(Product, repo)
        client = harness.build_app(interfaces=[ProductInterface])

        resp = client.get("/products/1")
        assert resp.status_code == 200
        assert resp.json()["name"] == "Widget"
        assert resp.json()["id"] == 1

    def test_returns_null_for_missing_entity(self) -> None:
        repo: InMemoryRepository[Product] = InMemoryRepository(Product)

        harness = HttpTestHarness()
        harness.inject_repo(Product, repo)
        client = harness.build_app(interfaces=[ProductInterface])

        resp = client.get("/products/99")
        assert resp.status_code == 200
        assert resp.json() is None

    def test_path_param_forwarded_correctly(self) -> None:
        repo: InMemoryRepository[Product] = InMemoryRepository(Product)
        repo.seed(make(Product, id=42, name="FortyTwo"))

        harness = HttpTestHarness()
        harness.inject_repo(Product, repo)
        client = harness.build_app(interfaces=[ProductInterface])

        resp = client.get("/products/42")
        assert resp.json()["id"] == 42


class TestCreateWithInMemoryRepo:
    def test_returns_201_with_created_entity(self) -> None:
        harness = HttpTestHarness()
        harness.inject_repo(Product, InMemoryRepository(Product))
        client = harness.build_app(interfaces=[ProductInterface])

        resp = client.post("/products/", json={"name": "NewProduct"})
        assert resp.status_code == 201
        assert resp.json()["name"] == "NewProduct"

    def test_created_entity_has_auto_assigned_id(self) -> None:
        harness = HttpTestHarness()
        harness.inject_repo(Product, InMemoryRepository(Product))
        client = harness.build_app(interfaces=[ProductInterface])

        resp = client.post("/products/", json={"name": "X"})
        assert isinstance(resp.json()["id"], int)

    def test_sequential_creates_get_different_ids(self) -> None:
        repo: InMemoryRepository[Product] = InMemoryRepository(Product)
        harness = HttpTestHarness()
        harness.inject_repo(Product, repo)
        client = harness.build_app(interfaces=[ProductInterface])

        r1 = client.post("/products/", json={"name": "A"})
        r2 = client.post("/products/", json={"name": "B"})
        assert r1.json()["id"] != r2.json()["id"]


class TestWithCustomFakeRepo:
    def test_custom_fake_is_used(self) -> None:
        class FakeProductRepo:
            async def get_by_id(self, obj_id: Any, profile: str = "default") -> Product | None:
                return make(Product, id=int(obj_id), name="from-fake")

            async def create(self, cmd: Any) -> Product:
                return make(Product, id=99, name=cmd.name)

            async def delete(self, obj_id: Any) -> bool:
                return True

        harness = HttpTestHarness()
        harness.inject_repo(Product, FakeProductRepo())
        client = harness.build_app(interfaces=[ProductInterface])

        resp = client.get("/products/5")
        assert resp.json()["name"] == "from-fake"


class TestGeneratedRouteWithCustomFakeRepo:
    class ProductReadInterface(RestInterface[Product]):
        prefix = "/products"
        auto = True
        include = (CrudOp.GET,)

    class ProductReader:
        async def get_by_id(self, obj_id: int, profile: str = "default") -> Product:
            return make(Product, id=obj_id, name="from-fake")

    def test_a_generated_route_accepts_a_duck_typed_repository(self) -> None:
        harness = HttpTestHarness()
        harness.inject_repo(Product, self.ProductReader())
        client = harness.build_app(interfaces=[self.ProductReadInterface])

        assert client.get("/products/5").json() == {"id": 5, "name": "from-fake"}


class TestForceError:
    def test_not_found_maps_to_404(self) -> None:
        harness = HttpTestHarness()
        harness.inject_repo(Product, InMemoryRepository(Product))
        harness.force_error(Product, "get_by_id", NotFound("Product", id=1))
        client = harness.build_app(interfaces=[ProductInterface])

        resp = client.get("/products/1")
        assert resp.status_code == 404

    def test_conflict_maps_to_409(self) -> None:
        harness = HttpTestHarness()
        harness.inject_repo(Product, InMemoryRepository(Product))
        harness.force_error(Product, "create", Conflict("duplicate product"))
        client = harness.build_app(interfaces=[ProductInterface])

        resp = client.post("/products/", json={"name": "X"})
        assert resp.status_code == 409

    def test_unaffected_method_still_works(self) -> None:
        repo: InMemoryRepository[Product] = InMemoryRepository(Product)
        repo.seed(make(Product, id=1, name="Widget"))

        harness = HttpTestHarness()
        harness.inject_repo(Product, repo)
        harness.force_error(Product, "create", Conflict("dup"))
        client = harness.build_app(interfaces=[ProductInterface])

        resp = client.get("/products/1")
        assert resp.status_code == 200


class TestSimulateSystemError:
    def test_system_error_returns_500(self) -> None:
        harness = HttpTestHarness()
        harness.inject_repo(Product, InMemoryRepository(Product))
        harness.simulate_system_error(Product, "get_by_id")
        client = harness.build_app(interfaces=[ProductInterface])

        resp = client.get("/products/1")
        assert resp.status_code == 500


class TestMultipleInterfaces:
    def test_both_interfaces_work(self) -> None:
        product_repo: InMemoryRepository[Product] = InMemoryRepository(Product)
        product_repo.seed(make(Product, id=1, name="Widget"))

        tag_repo: InMemoryRepository[Tag] = InMemoryRepository(Tag)
        tag_repo.seed(make(Tag, id=10, label="python"))

        harness = HttpTestHarness()
        harness.inject_repo(Product, product_repo)
        harness.inject_repo(Tag, tag_repo)
        client = harness.build_app(interfaces=[ProductInterface, TagInterface])

        assert client.get("/products/1").json()["name"] == "Widget"
        assert client.get("/tags/10").json()["label"] == "python"

    def test_models_are_isolated(self) -> None:
        harness = HttpTestHarness()
        harness.inject_repo(Product, InMemoryRepository(Product))
        harness.inject_repo(Tag, InMemoryRepository(Tag))
        client = harness.build_app(interfaces=[ProductInterface, TagInterface])

        assert client.get("/products/99").json() is None
        assert client.get("/tags/99").json() is None


class TestFastAPIKwargs:
    def test_title_forwarded(self) -> None:
        harness = HttpTestHarness()
        harness.inject_repo(Product, InMemoryRepository(Product))
        client = harness.build_app(
            interfaces=[ProductInterface],
            title="My Test API",
        )
        schema = client.get("/openapi.json").json()
        assert schema["info"]["title"] == "My Test API"


class ConfigStyleTagInterface(RestInterface[Tag]):
    """Stands in for an interface built by ``RestInterfaceConfig.build_interface``.

    The harness treats a config-declared interface no differently from a
    Python one at this point in the pipeline — both are plain
    ``RestInterface`` subclasses — so this fixture exercises the same code
    path without needing a real YAML file.
    """

    prefix = "/tags"
    routes = (make(RestRoute, use_case=GetTagUseCase, method="GET", path="/{tag_id}"),)


class TestInstalledEntryPoints:
    def test_the_application_resolves_its_store_plugin_from_the_given_entry_points(self) -> None:
        harness = HttpTestHarness()

        with pytest.raises(ConfigError, match="Unknown store plugin 'none'. No store plugins"):
            harness.build_app(interfaces=[ProductInterface], installed=NO_PLUGIN)


class TestConfigInterfacesForwarding:
    def test_a_config_declared_interface_is_reachable(self) -> None:
        repo: InMemoryRepository[Tag] = InMemoryRepository(Tag)
        repo.seed(make(Tag, id=1, label="python"))

        harness = HttpTestHarness()
        harness.inject_repo(Tag, repo)
        client = harness.build_app(interfaces=[], config_interfaces=[ConfigStyleTagInterface])

        resp = client.get("/tags/1")
        assert resp.status_code == 200
        assert resp.json()["label"] == "python"

    def test_python_and_config_interfaces_coexist(self) -> None:
        product_repo: InMemoryRepository[Product] = InMemoryRepository(Product)
        product_repo.seed(make(Product, id=1, name="Widget"))
        tag_repo: InMemoryRepository[Tag] = InMemoryRepository(Tag)
        tag_repo.seed(make(Tag, id=1, label="python"))

        harness = HttpTestHarness()
        harness.inject_repo(Product, product_repo)
        harness.inject_repo(Tag, tag_repo)
        client = harness.build_app(
            interfaces=[ProductInterface], config_interfaces=[ConfigStyleTagInterface]
        )

        assert client.get("/products/1").json()["name"] == "Widget"
        assert client.get("/tags/1").json()["label"] == "python"


class TestDisableRoutesForwarding:
    def test_a_disabled_route_answers_404(self) -> None:
        harness = HttpTestHarness()
        harness.inject_repo(Product, InMemoryRepository(Product))
        client = harness.build_app(
            interfaces=[ProductInterface],
            disable_routes=[("GET", "/products/{product_id}")],
        )

        assert client.get("/products/1").status_code == 404
        assert client.post("/products/", json={"name": "still-here"}).status_code == 201


class AcmeItem(BaseModel):
    __tablename__ = "harness_acme_items"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=64)


class AcmeItemLookup(Readable[AcmeItem], Protocol):
    async def get_by_name(self, name: str) -> AcmeItem | None: ...


# Declared as a store's repository is, over a subscripted base: capability
# detection reads the class's own ``__orig_bases__``.
class AcmeItemFake(InMemoryRepository[AcmeItem], AcmeItemLookup):
    def __init__(self) -> None:
        super().__init__(AcmeItem)

    async def get_by(self, field: str, value: Any, profile: str = "default") -> AcmeItem | None:
        return None

    async def get_by_name(self, name: str) -> AcmeItem | None:
        return None


class GetAcmeItemUseCase(UseCase[AcmeItem, AcmeItem | None]):
    async def execute(self, item_id: int) -> AcmeItem | None:
        return await self.main_repo.get_by_id(item_id)


class AcmeItemInterface(RestInterface[AcmeItem]):
    prefix = "/items"
    routes = (make(RestRoute, use_case=GetAcmeItemUseCase, method="GET", path="/{item_id}"),)


class TestCapabilityKeys:
    def test_the_fake_is_bound_under_its_standard_and_custom_capabilities(self) -> None:
        fake = AcmeItemFake()
        harness = HttpTestHarness()
        harness.inject_repo(AcmeItem, fake)
        harness.build_app(interfaces=[AcmeItemInterface])
        application = harness.application
        assert application is not None

        container = application.kernel.container

        assert (container.resolve(Readable[AcmeItem]), container.resolve(AcmeItemLookup)) == (
            fake,
            fake,
        )


class TestHarnessOverride:
    def test_instance_override_restores_the_previous_value(self) -> None:
        harness = HttpTestHarness(
            overrides=[
                Override.repository(Product, InMemoryRepository(Product)),
                Override.instance(str, "baseline"),
            ]
        )
        with harness.build_app(interfaces=[ProductInterface]):
            application = harness.application
            assert application is not None
            container = application.kernel.container

            with harness.overriding(Override.instance(str, "temporary")):
                overridden = container.resolve(str)

            assert (overridden, container.resolve(str)) == ("temporary", "baseline")

    @pytest.mark.parametrize("name", ["first", "second", "third"])
    def test_each_double_uses_one_composition_and_restores(
        self, override_harness: BuiltHarness, name: str
    ) -> None:
        double = InMemoryRepository(Product)
        double.seed(make(Product, id=1, name=name))

        with override_harness.harness.overriding(Override.repository(Product, double)):
            overridden = override_harness.client.get("/products/1").json()["name"]

        restored = override_harness.client.get("/products/1").json()["name"]
        same_composition = override_harness.harness.application is override_harness.composed
        assert (overridden, restored, same_composition) == (name, "baseline", True)


class TestHarnessJobs:
    def test_a_request_returns_once_the_jobs_it_dispatched_and_theirs_have_run(
        self, restock_client: TestClient, activity: JobActivity
    ) -> None:
        response = restock_client.post("/restocks/1")

        assert (response.status_code, activity.entries) == (200, ["stocked 1", "stocked 2"])


class AcmePingUseCase(UseCase[Any, str]):
    async def execute(self) -> str:
        return "pong"


class PingInterface(RestInterface[str]):
    prefix = "/ping"
    routes = (make(RestRoute, use_case=AcmePingUseCase, method="GET", path="/"),)


class GetItemUseCase(UseCase[Any, dict[str, str]]):
    async def execute(self, item_id: str) -> dict[str, str]:
        return {"item_id": item_id}


class ItemInterface(RestInterface[dict[str, str]]):
    prefix = "/items"
    routes = (make(RestRoute, use_case=GetItemUseCase, method="GET", path="/{item_id}"),)


class ListPagesUseCase(UseCase[Any, int]):
    async def execute(self, query: QuerySpec) -> int:
        return query.limit


class PagesInterface(RestInterface[int]):
    prefix = "/pages"
    routes = (make(RestRoute, use_case=ListPagesUseCase, method="GET", path="/"),)


class CheckEmailCmd(Command, frozen=True):
    email: str


class CheckEmailUseCase(UseCase[AcmeUserRecord, bool]):
    async def execute(
        self,
        cmd: CheckEmailCmd = Input(),
        email_exists: bool = Exists(AcmeUserRecord, from_command="email", against="email"),
    ) -> bool:
        return email_exists


class UsersInterface(RestInterface[bool]):
    prefix = "/users"
    routes = (make(RestRoute, use_case=CheckEmailUseCase, method="POST", path="/exists"),)


class TestHttpApp:
    @pytest.mark.parametrize(
        ("interface", "defaults"),
        [
            pytest.param(PingInterface, make(RestApiDefaults), id="offset-without-cursor-key"),
            pytest.param(
                PagesInterface,
                make(RestApiDefaults, allow_pagination_override=True),
                id="cursor-choice-without-cursor-key",
            ),
        ],
    )
    def test_build_serves_a_fastapi_app(
        self, interface: type[RestInterface[Any]], defaults: RestApiDefaults
    ) -> None:
        client = HttpTestHarness().build_app(interfaces=[interface], defaults=defaults)

        assert isinstance(client.app, FastAPI)

    def test_build_accepts_cursor_defaults_with_a_cursor_key(
        self, ephemeral_cursor_codec: CursorCodec
    ) -> None:
        harness = HttpTestHarness(
            overrides=[Override.instance(CursorCodec, ephemeral_cursor_codec)]
        )
        defaults = make(RestApiDefaults, pagination_mode=PaginationMode.CURSOR)

        client = harness.build_app(interfaces=[PingInterface], defaults=defaults)

        assert isinstance(client.app, FastAPI)

    def test_the_built_app_serves_every_interface(self) -> None:
        client = HttpTestHarness().build_app(interfaces=[PingInterface, ItemInterface])

        assert (client.get("/ping/").json(), client.get("/items/99").json()) == (
            "pong",
            {"item_id": "99"},
        )

    @pytest.mark.parametrize(
        ("runtime", "expected"),
        [(LogRuntime.FASTAPI, "fastapi"), (LogRuntime.LAMBDA, "lambda")],
        ids=["fastapi", "lambda"],
    )
    def test_build_preserves_the_supplied_log_identity(
        self, runtime: LogRuntime, expected: str
    ) -> None:
        identity = make(LogIdentity, environment=Environment.TEST, runtime=runtime)
        observability = Observability([], _log_identity=identity)

        HttpTestHarness().build_app(interfaces=[PingInterface], observability=observability)

        assert observability.log_runtime.value == identity.fields()["loom.runtime"] == expected

    def test_build_accepts_fastapi_kwargs(self) -> None:
        client = HttpTestHarness().build_app(
            interfaces=[PingInterface], title="My API", version="2.0.0"
        )

        app = cast(FastAPI, client.app)
        assert (app.title, app.version) == ("My API", "2.0.0")

    def test_exists_marker_uses_registered_repository(self) -> None:
        harness = HttpTestHarness()
        harness.inject_repo(AcmeUserRecord, TakenEmailRepository("taken@example.com"))
        client = harness.build_app(interfaces=[UsersInterface])

        response = client.post("/users/exists", json={"email": "taken@example.com"})

        assert (response.status_code, response.json()) == (200, True)
