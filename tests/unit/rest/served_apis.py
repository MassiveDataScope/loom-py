"""The package an application scans for the served-route checks: two APIs and an auto-CRUD one.

``OrdersApi`` and ``RefundsApi`` each serve a public ``POST``; ``OrdersApi``
also serves a public ``GET``. ``ParcelsApi`` generates CRUD over ``Parcel``
and serves ``create`` without credentials. :data:`SERVED_REST` adds a YAML
interface serving a public ``POST``.
"""

from __future__ import annotations

from typing import Any

from loom.core.model import BaseModel, ColumnField
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute
from loom.testing import make


class PlaceOrder(UseCase[Any, str]):
    async def execute(self) -> str:
        return "placed"


class ReadOrder(UseCase[Any, str]):
    async def execute(self, order_id: str) -> str:
        return order_id


class OrdersApi(RestInterface[str]):
    prefix = "/orders"
    routes = (
        make(RestRoute, use_case=PlaceOrder, method="POST", path="", public=True),
        make(RestRoute, use_case=ReadOrder, method="GET", path="/{order_id}", public=True),
    )


class RefundsApi(RestInterface[str]):
    prefix = "/refunds"
    routes = (make(RestRoute, use_case=PlaceOrder, method="POST", path="", public=True),)


class Parcel(BaseModel):
    __tablename__ = "served_route_check_parcels"

    id: int = ColumnField(primary_key=True)


class ParcelsApi(RestInterface[Parcel]):
    prefix = "/parcels"
    auto = True
    include = ("create", "get")
    public = ("create",)


SERVED_REST = {
    "docs_url": None,
    "redoc_url": None,
    "openapi_url": None,
    "auth": {
        "jwt": {
            "secret_path": "/acme/jwt",
            "algorithms": ["HS256"],
            "audience": "acme-api",
            "issuer": "acme-idp",
        }
    },
    "interfaces": {
        "yaml_orders": {
            "prefix": "/yaml-orders",
            "routes": [
                {"use_case": f"{__name__}:PlaceOrder", "method": "POST", "path": "", "public": True}
            ],
        }
    },
}
"""The ``app.rest`` section of the application: authenticated, no schema, one YAML public write."""
