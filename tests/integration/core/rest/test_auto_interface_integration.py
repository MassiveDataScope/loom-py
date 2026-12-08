"""Integration tests for auto=True RestInterface discovery and CRUD endpoints.

These tests verify that:
- ``__init_subclass__`` populates routes when ``auto=True``
- All three discovery engines pick up auto-generated UseCases
- Generated HTTP endpoints behave correctly end-to-end
"""

from __future__ import annotations

from datetime import time

import pytest
from httpx import AsyncClient

from loom.core.model import BaseModel, ColumnField
from loom.rest.autocrud import GeneratedCrud
from loom.rest.model import RestInterface

# ---------------------------------------------------------------------------
# Test domain model
# ---------------------------------------------------------------------------


class AutoProduct(BaseModel):
    __tablename__ = "auto_products"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=120)
    opens_at: time | None = ColumnField(nullable=True, default=None)


# ---------------------------------------------------------------------------
# Test interface (auto-populated at class definition time)
# ---------------------------------------------------------------------------


class AutoProductInterface(RestInterface[AutoProduct]):
    prefix = "/auto-products"
    tags = ("AutoProducts",)
    auto = True
    filterable = ("opens_at",)


class TestAutoInterfaceDiscovery:
    def test_interface_routes_are_populated_by_init_subclass(self) -> None:
        assert len(AutoProductInterface.routes) == 5

    def test_use_cases_have_correct_names(self) -> None:
        names = {r.use_case.__name__ for r in AutoProductInterface.routes}
        assert any("AutoProduct" in n for n in names)

    def test_generated_routes_reuse_the_interfaces_use_cases(self) -> None:
        direct = GeneratedCrud(AutoProduct).routes(include=())
        from_iface = AutoProductInterface.routes
        direct_ucs = {r.use_case for r in direct}
        iface_ucs = {r.use_case for r in from_iface}
        # Since __init_subclass__ already generated routes with the
        # same model and include=(), the UC classes should be the same objects
        # (cached by model).
        assert direct_ucs == iface_ucs


# ---------------------------------------------------------------------------
# TestAutoInterfaceCRUD
# ---------------------------------------------------------------------------


class TestAutoInterfaceCRUD:
    async def test_post_returns_201(self, auto_product_client: AsyncClient) -> None:
        resp = await auto_product_client.post("/auto-products/", json={"name": "Widget"})
        assert resp.status_code == 201
        data = resp.json()
        assert data["name"] == "Widget"
        assert "id" in data

    async def test_get_returns_200(self, auto_product_client: AsyncClient) -> None:
        create = await auto_product_client.post("/auto-products/", json={"name": "Gadget"})
        assert create.status_code == 201
        item_id = create.json()["id"]

        resp = await auto_product_client.get(f"/auto-products/{item_id}")
        assert resp.status_code == 200
        assert resp.json()["name"] == "Gadget"

    async def test_list_returns_page_result(self, auto_product_client: AsyncClient) -> None:
        await auto_product_client.post("/auto-products/", json={"name": "A"})
        await auto_product_client.post("/auto-products/", json={"name": "B"})

        resp = await auto_product_client.get("/auto-products/")
        assert resp.status_code == 200
        data = resp.json()
        assert "totalCount" in data
        assert "items" in data

    async def test_patch_updates_item(self, auto_product_client: AsyncClient) -> None:
        create = await auto_product_client.post("/auto-products/", json={"name": "Old"})
        assert create.status_code == 201
        item_id = create.json()["id"]

        resp = await auto_product_client.patch(f"/auto-products/{item_id}", json={"name": "New"})
        assert resp.status_code == 200
        updated = resp.json()
        assert updated["name"] == "New"

    async def test_delete_returns_bool(self, auto_product_client: AsyncClient) -> None:
        create = await auto_product_client.post("/auto-products/", json={"name": "ToDelete"})
        assert create.status_code == 201
        item_id = create.json()["id"]

        resp = await auto_product_client.delete(f"/auto-products/{item_id}")
        assert resp.status_code == 200
        assert resp.json() is True

    @pytest.mark.parametrize(
        ("method", "body"),
        [("GET", None), ("PATCH", {"name": "ghost"})],
        ids=["get", "patch"],
    )
    async def test_missing_product_returns_404(
        self, auto_product_client: AsyncClient, method: str, body: dict[str, str] | None
    ) -> None:
        resp = await auto_product_client.request(method, "/auto-products/999", json=body)
        assert resp.status_code == 404

    async def test_manual_interface_can_resolve_non_base_model_main_repo(
        self, logical_client: AsyncClient
    ) -> None:
        resp = await logical_client.get("/task-views/t-1")

        assert resp.status_code == 200
        assert resp.json() == {
            "taskId": "t-1",
            "state": "done",
        }


# ---------------------------------------------------------------------------
# TestAutoInterfaceInclude
# ---------------------------------------------------------------------------


class TestAutoInterfaceInclude:
    def test_ops_not_in_include_not_registered(self) -> None:
        class ReadOnlyInterface(RestInterface[AutoProduct]):
            prefix = "/ro-products"
            auto = True
            include = ("get", "list")

        assert len(ReadOnlyInterface.routes) == 2
        methods = {r.method for r in ReadOnlyInterface.routes}
        assert "POST" not in methods
        assert "DELETE" not in methods


# ---------------------------------------------------------------------------
# TestAwareTimeRefusal
# ---------------------------------------------------------------------------


class TestAwareTimeRefusal:
    """A time with a UTC offset never reaches a Time column; the client gets a 4xx."""

    async def test_an_aware_time_filter_value_answers_400(
        self, auto_product_client: AsyncClient
    ) -> None:
        resp = await auto_product_client.get(
            "/auto-products/", params={"opensAt": "08:30:00+02:00"}
        )

        assert resp.status_code == 400
        assert resp.json()["detail"]["code"] == "query_validation"
        assert "08:30" not in resp.text

    async def test_an_aware_time_in_a_create_body_answers_422(
        self, auto_product_client: AsyncClient
    ) -> None:
        resp = await auto_product_client.post(
            "/auto-products/", json={"name": "Shop", "opensAt": "08:30:00+02:00"}
        )

        assert resp.status_code == 422
        assert resp.json()["detail"]["code"] == "boundary_validation"
        assert "08:30" not in resp.text

    async def test_an_aware_time_in_an_update_body_answers_422(
        self, auto_product_client: AsyncClient
    ) -> None:
        created = await auto_product_client.post("/auto-products/", json={"name": "Shop"})
        item_id = created.json()["id"]

        resp = await auto_product_client.patch(
            f"/auto-products/{item_id}", json={"opensAt": "08:30:00+02:00"}
        )

        assert resp.status_code == 422
        assert resp.json()["detail"]["code"] == "boundary_validation"
        assert "08:30" not in resp.text


@pytest.mark.parametrize("auto_product_client", [None], indirect=True, ids=["keyless"])
class TestAutoInterfaceWithoutCursorKeys:
    async def test_a_cursor_request_answers_400_unsupported_query(
        self, auto_product_client: AsyncClient
    ) -> None:
        await auto_product_client.post("/auto-products/", json={"name": "A"})

        response = await auto_product_client.get("/auto-products/?pagination=cursor")

        assert response.status_code == 400
        assert response.json()["detail"]["code"] == "unsupported_query"

    async def test_an_offset_request_still_answers_the_page(
        self, auto_product_client: AsyncClient
    ) -> None:
        await auto_product_client.post("/auto-products/", json={"name": "A"})

        response = await auto_product_client.get("/auto-products/")

        assert response.status_code == 200
        assert response.json()["totalCount"] == 1
