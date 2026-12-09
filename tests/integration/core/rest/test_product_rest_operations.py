"""The product REST API over the in-memory repository: what a successful call answers."""

from __future__ import annotations

from http import HTTPStatus

from fastapi.testclient import TestClient


class TestSuccessfulOperations:
    def test_create_returns_201_with_the_stored_product(self, product_client: TestClient) -> None:
        resp = product_client.post("/products/", json={"name": "Gadget", "price": 25.0})

        assert (resp.status_code, resp.json()) == (
            HTTPStatus.CREATED,
            {"id": 1, "name": "Gadget", "price": 25.0},
        )

    def test_create_normalizes_name(self, product_client: TestClient) -> None:
        resp = product_client.post("/products/", json={"name": "  keyboard  ", "price": 50.0})

        assert (resp.status_code, resp.json()["name"]) == (HTTPStatus.CREATED, "keyboard")

    def test_find_by_name_returns_the_created_product(self, product_client: TestClient) -> None:
        created = product_client.post("/products/", json={"name": "  Keyboard ", "price": 50.0})

        resp = product_client.get("/products/by-name/keyboard")

        assert (resp.status_code, resp.json()) == (HTTPStatus.OK, created.json())

    def test_get_missing_returns_none_not_404(self, product_client: TestClient) -> None:
        resp = product_client.get("/products/999")

        assert (resp.status_code, resp.json()) == (HTTPStatus.OK, None)

    def test_delete_missing_entity_returns_false(self, product_client: TestClient) -> None:
        resp = product_client.delete("/products/999")

        assert (resp.status_code, resp.json()) == (HTTPStatus.OK, False)
