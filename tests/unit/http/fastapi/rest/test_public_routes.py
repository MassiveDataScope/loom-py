"""Routes a developer declares public: served without credentials, by method, in each runtime."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from loom.testing import LambdaTestClient
from tests.unit.http.doubles import SignToken

PublicClient = TestClient | LambdaTestClient


class TestPublicRoutes:
    def test_a_public_template_is_served_by_method(self, public_client: PublicClient) -> None:
        read, delete = public_client.get("/products/7"), public_client.delete("/products/7")

        assert (read.status_code, read.json(), delete.status_code) == (200, True, 401)

    @pytest.mark.parametrize("prefix", ["/items", "/yaml-items"], ids=["python", "yaml"])
    def test_auto_crud_opens_only_the_named_operations(
        self, public_client: PublicClient, prefix: str
    ) -> None:
        listed = public_client.get(f"{prefix}/")
        read = public_client.get(f"{prefix}/7")
        created = public_client.post(f"{prefix}/", json={"name": "lamp"})

        assert (listed.status_code, read.status_code, created.status_code) == (200, 404, 401)

    def test_a_public_route_ignores_credentials(
        self, public_client: PublicClient, sign: SignToken
    ) -> None:
        expired = {"authorization": f"Bearer {sign(expires_in=-60)}"}

        reply = public_client.get("/products/7", headers=expired)

        assert (reply.status_code, reply.json()) == (200, True)

    def test_a_private_route_refuses_an_anonymous_caller(self, public_client: PublicClient) -> None:
        """``GET /shelves/east`` passes the public template but reaches the private route first."""
        reply = public_client.get("/shelves/east")

        assert reply.status_code == 401
