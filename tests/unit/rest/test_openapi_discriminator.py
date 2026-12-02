"""OpenAPI publication of discriminated (tagged) unions.

A discriminator ``mapping`` value is a schema reference like ``$ref``, so it
must point at a component that exists in the published document.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Annotated, Any, Literal

import msgspec
import pydantic
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.core.command import Command, CommandField
from loom.core.di.container import LoomContainer
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.observability.observability import Observability
from loom.core.stores.repository.registration import classify_key
from loom.core.use_case.factory import UseCaseFactory, main_repository
from loom.core.use_case.markers import Input
from loom.core.use_case.use_case import UseCase
from loom.rest.compiler import RestInterfaceCompiler
from loom.rest.fastapi.app import _register_openapi_components
from loom.rest.fastapi.openapi import _command_request_schema
from loom.rest.fastapi.router import mount_interfaces
from loom.rest.model import RestInterface, RestRoute
from loom.testing import make

_COMPONENT_PREFIX = "#/components/schemas/"
_DISCRIMINATOR = "discriminator"
_MAPPING = "mapping"


class _TokenMarkers:
    __command_fields__ = {"token": make(CommandField, internal=True)}


class _OwnMarkers(msgspec.Struct):
    __command_fields__ = _TokenMarkers.__command_fields__
    token: str


class _InheritedMarkers(msgspec.Struct, _TokenMarkers):
    token: str


class FooRequest(msgspec.Struct):
    value: str


class Foo(msgspec.Struct):
    nested: FooRequest


class TestRequestSchema:
    @pytest.mark.parametrize("command", [_OwnMarkers, _InheritedMarkers], ids=["own", "inherited"])
    def test_omits_fields_marked_internal(self, command: type) -> None:
        components: dict[str, Any] = {}
        _command_request_schema(command, components)
        assert components[f"{command.__name__}Request"]["properties"] == {}

    def test_does_not_mutate_an_unmarked_struct(self) -> None:
        class Plain(msgspec.Struct):
            value: str

        original_attributes = dict(vars(Plain))
        _command_request_schema(Plain)
        assert dict(vars(Plain)) == original_attributes

    def test_uses_command_markers_assigned_after_class_creation(self) -> None:
        class SubmitOrder(Command):
            token: str
            order_id: int

        SubmitOrder.__command_fields__ = _TokenMarkers.__command_fields__
        components: dict[str, Any] = {}
        _command_request_schema(SubmitOrder, components)

        assert set(components["SubmitOrderRequest"]["properties"]) == {"orderId"}

    def test_keeps_the_rest_component_reference_on_a_name_collision(self) -> None:
        assert _command_request_schema(Foo, {}) == {
            "$ref": "#/components/schemas/loom.rest.fastapi.openapi.FooRequest"
        }


class Card(msgspec.Struct, frozen=True, tag="card"):
    last4: str


class Transfer(msgspec.Struct, frozen=True, tag="transfer"):
    iban: str


class Payment(msgspec.Struct, frozen=True):
    method: Card | Transfer
    fallback: Card | Transfer | None = None


class PayOrder(Command, frozen=True):
    method: Card | Transfer
    fallback: Card | Transfer | None = None


class CardModel(pydantic.BaseModel):
    kind: Literal["card"]
    last4: str


class TransferModel(pydantic.BaseModel):
    kind: Literal["transfer"]
    iban: str


class PaymentModel(pydantic.BaseModel):
    method: Annotated[CardModel | TransferModel, pydantic.Field(discriminator="kind")]
    fallback: Annotated[CardModel | TransferModel, pydantic.Field(discriminator="kind")] | None = (
        None
    )


class PayOrderUseCase(UseCase[Any, Payment]):
    async def execute(self, cmd: PayOrder = Input()) -> Payment:
        return Payment(method=cmd.method, fallback=cmd.fallback)


class ReadPayment(UseCase[Any, Payment]):
    async def execute(self, payment_id: str) -> Payment:
        return Payment(method=Card(last4=payment_id))


class ReadPaymentModel(UseCase[Any, PaymentModel]):
    async def execute(self, payment_id: str) -> PaymentModel:
        return PaymentModel(method=CardModel(kind="card", last4=payment_id))


class Payments(RestInterface[Any]):
    prefix = "/payments"
    routes = (
        RestRoute(use_case=PayOrderUseCase, method="POST", path="/"),
        RestRoute(use_case=ReadPayment, method="GET", path="/{payment_id}"),
        RestRoute(use_case=ReadPaymentModel, method="GET", path="/{payment_id}/model"),
    )


def _openapi() -> dict[str, Any]:
    compiler = UseCaseCompiler()
    factory = UseCaseFactory(LoomContainer(classify_key=classify_key, implicit=main_repository))
    for route in Payments.routes:
        compiler.compile(route.use_case)
        factory.register(route.use_case)
    app = FastAPI()
    registry = mount_interfaces(
        app,
        RestInterfaceCompiler(compiler).compile(Payments),
        factory,
        UseCaseExecutor(compiler),
        Observability.noop(),
    )
    _register_openapi_components(app, registry)
    document: dict[str, Any] = TestClient(app).get("/openapi.json").json()
    return document


def _references(node: Any) -> Iterator[str]:
    """Yield every ``$ref`` value and every discriminator mapping value in *node*."""
    if isinstance(node, list):
        for item in node:
            yield from _references(item)
        return
    if not isinstance(node, dict):
        return
    for key, value in node.items():
        if key == "$ref" and isinstance(value, str):
            yield value
        elif key == _DISCRIMINATOR and isinstance(value, dict):
            yield from value.get(_MAPPING, {}).values()
        yield from _references(value)


def _resolves(document: dict[str, Any], reference: str) -> bool:
    if not reference.startswith("#/"):
        return False
    node: Any = document
    for token in reference.removeprefix("#/").split("/"):
        if not isinstance(node, dict) or token not in node:
            return False
        node = node[token]
    return True


def _body_schema(document: dict[str, Any], operation: tuple[str, str]) -> dict[str, Any]:
    """Return the request body schema of a POST, else the 200 schema, dereferenced once."""
    path, method = operation
    entry = document["paths"][path][method]
    body = entry["requestBody"] if method == "post" else entry["responses"]["200"]
    schema: dict[str, Any] = body["content"]["application/json"]["schema"]
    ref = schema.get("$ref")
    if ref is None:
        return schema
    return dict(document["components"]["schemas"][ref.removeprefix(_COMPONENT_PREFIX)])


def _mapping(document: dict[str, Any], operation: tuple[str, str], field: str) -> dict[str, str]:
    prop = _body_schema(document, operation)["properties"][field]
    if _DISCRIMINATOR in prop:
        return dict(prop[_DISCRIMINATOR][_MAPPING])
    (union,) = [option for option in prop["anyOf"] if _DISCRIMINATOR in option]
    return dict(union[_DISCRIMINATOR][_MAPPING])


_OPERATIONS = pytest.mark.parametrize(
    "operation",
    [
        pytest.param(("/payments/", "post"), id="msgspec-request"),
        pytest.param(("/payments/{payment_id}", "get"), id="msgspec-response"),
        pytest.param(("/payments/{payment_id}/model", "get"), id="pydantic-response"),
    ],
)


class TestOpenApiDocumentReferences:
    @_OPERATIONS
    @pytest.mark.parametrize("field", ["method", "fallback"])
    def test_each_tag_of_a_union_maps_to_an_existing_component(
        self, operation: tuple[str, str], field: str
    ) -> None:
        document = _openapi()

        mapping = _mapping(document, operation, field)

        assert set(mapping) == {"card", "transfer"}
        assert all(_resolves(document, target) for target in mapping.values())

    def test_every_reference_in_the_document_resolves(
        self,
    ) -> None:
        document = _openapi()

        references = list(_references(document))

        assert references
        assert [ref for ref in references if not _resolves(document, ref)] == []
