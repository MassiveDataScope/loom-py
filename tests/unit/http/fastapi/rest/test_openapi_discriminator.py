"""OpenAPI publication of command request bodies and discriminated (tagged) unions.

A discriminator ``mapping`` value is a schema reference like ``$ref``, so it
must point at a component that exists in the published document.
"""

from __future__ import annotations

from typing import Annotated, Any, Literal

import msgspec
import pydantic
import pytest

from loom.core.command import Command
from loom.core.use_case.markers import Input
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute
from loom.testing import make
from tests.helpers.openapi import COMPONENT_REF, InterfaceDocument
from tests.unit.http.fastapi.rest.doubles import InheritedMarkers, LateMarkers, OwnMarkers


class FooRequest(msgspec.Struct):
    value: str


class Foo(Command, frozen=True):
    nested: FooRequest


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


class SendOwnMarkers(UseCase[Any, None]):
    async def execute(self, cmd: OwnMarkers = Input()) -> None:
        return None


class SendInheritedMarkers(UseCase[Any, None]):
    async def execute(self, cmd: InheritedMarkers = Input()) -> None:
        return None


class SendLateMarkers(UseCase[Any, None]):
    async def execute(self, cmd: LateMarkers = Input()) -> None:
        return None


class SendFoo(UseCase[Any, None]):
    async def execute(self, cmd: Foo = Input()) -> None:
        return None


class PayOrderUseCase(UseCase[Any, Payment]):
    async def execute(self, cmd: PayOrder = Input()) -> Payment:
        return Payment(method=cmd.method, fallback=cmd.fallback)


class ReadPayment(UseCase[Any, Payment]):
    async def execute(self, payment_id: str) -> Payment:
        return Payment(method=Card(last4=payment_id))


class ReadPaymentModel(UseCase[Any, PaymentModel]):
    async def execute(self, payment_id: str) -> PaymentModel:
        return PaymentModel(method=CardModel(kind="card", last4=payment_id))


class MarkedCommands(RestInterface[Any]):
    prefix = "/commands"
    routes = (
        make(RestRoute, use_case=SendOwnMarkers, method="POST", path="/own"),
        make(RestRoute, use_case=SendInheritedMarkers, method="POST", path="/inherited"),
        make(RestRoute, use_case=SendLateMarkers, method="POST", path="/late"),
    )


class FooCommands(RestInterface[Any]):
    prefix = "/foo"
    routes = (RestRoute(use_case=SendFoo, method="POST", path="/"),)


class Payments(RestInterface[Any]):
    prefix = "/payments"
    routes = (
        make(RestRoute, use_case=PayOrderUseCase, method="POST", path="/"),
        make(RestRoute, use_case=ReadPayment, method="GET", path="/{payment_id}"),
        make(RestRoute, use_case=ReadPaymentModel, method="GET", path="/{payment_id}/model"),
    )


class TestRequestSchema:
    @pytest.mark.usefixtures("late_markers")
    @pytest.mark.parametrize(
        ("path", "properties"),
        [("/commands/own", []), ("/commands/inherited", []), ("/commands/late", ["orderId"])],
        ids=["own", "inherited", "late"],
    )
    def test_omits_internal_fields(
        self, openapi_document: InterfaceDocument, path: str, properties: list[str]
    ) -> None:
        document = openapi_document(MarkedCommands)

        assert sorted(document.body_schema(path, "post")["properties"]) == properties

    def test_keeps_the_rest_component_reference(self, openapi_document: InterfaceDocument) -> None:
        document = openapi_document(FooCommands)

        assert document.request_schema("/foo/") == {
            "$ref": f"{COMPONENT_REF}loom.http.fastapi._rest.openapi.FooRequest"
        }

    def test_publishing_leaves_the_command_class_unchanged(
        self, openapi_document: InterfaceDocument
    ) -> None:
        declared = dict(vars(Foo))

        openapi_document(FooCommands)

        assert dict(vars(Foo)) == declared


_OPERATIONS = pytest.mark.parametrize(
    ("path", "method"),
    [
        pytest.param("/payments/", "post", id="msgspec-request"),
        pytest.param("/payments/{payment_id}", "get", id="msgspec-response"),
        pytest.param("/payments/{payment_id}/model", "get", id="pydantic-response"),
    ],
)


class TestOpenApiDocumentReferences:
    @_OPERATIONS
    @pytest.mark.parametrize("field", ["method", "fallback"], ids=["required", "optional"])
    def test_each_tag_of_a_union_maps_to_an_existing_component(
        self, openapi_document: InterfaceDocument, path: str, method: str, field: str
    ) -> None:
        document = openapi_document(Payments)

        mapping = document.discriminator_mapping(path, method, field)

        assert (sorted(mapping), document.unresolved(mapping.values())) == (
            ["card", "transfer"],
            [],
        )

    def test_every_reference_in_the_document_resolves(
        self, openapi_document: InterfaceDocument
    ) -> None:
        document = openapi_document(Payments)

        references = document.references()

        assert (bool(references), document.unresolved(references)) == (True, [])
