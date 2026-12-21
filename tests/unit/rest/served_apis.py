"""The package an application scans for the served-route checks: two APIs and an auto-CRUD one.

``OrdersApi`` serves a public ``POST``, a public ``GET`` and a ``DELETE``
that needs credentials; ``RefundsApi`` serves a public ``DELETE``.
``ParcelsApi`` generates CRUD over ``Parcel`` and serves ``create`` and
``update`` without credentials. :data:`SERVED_REST` adds a YAML interface
serving a public ``PUT``.
"""

from __future__ import annotations

from typing import Any

from loom.core.model import BaseModel, ColumnField
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute
from loom.testing import make
from tests.helpers.composition import NO_DOCS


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
        make(RestRoute, use_case=ReadOrder, method="DELETE", path="/{order_id}"),
    )


class RefundsApi(RestInterface[str]):
    prefix = "/refunds"
    routes = (make(RestRoute, use_case=PlaceOrder, method="DELETE", path="", public=True),)


class Parcel(BaseModel):
    __tablename__ = "served_route_check_parcels"

    id: int = ColumnField(primary_key=True)


class ParcelsApi(RestInterface[Parcel]):
    prefix = "/parcels"
    auto = True
    include = ("create", "update", "get")
    public = ("create", "update")


SERVED_REST = {
    **NO_DOCS,
    "auth": {
        "jwt": {
            "secret": "acme-jwt-secret-of-at-least-32-bytes",
            "algorithms": ["HS256"],
            "audience": "acme-api",
            "issuer": "acme-idp",
        }
    },
    "interfaces": {
        "yaml_orders": {
            "prefix": "/yaml-orders",
            "routes": [
                {"use_case": f"{__name__}:PlaceOrder", "method": "PUT", "path": "", "public": True}
            ],
        }
    },
}
"""The ``app.rest`` section of the application: authenticated, no schema, one YAML public write."""
