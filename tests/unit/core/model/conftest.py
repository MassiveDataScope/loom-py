"""Factories for model declaration tests."""

from collections.abc import Callable
from typing import Any, Generic, Protocol, TypeVar

import msgspec
import pytest

from loom.core.model import (
    Audited,
    BaseModel,
    BusinessKey,
    ColumnField,
    EncryptedField,
    LoomStructMeta,
    ModelConstraints,
    ModelKeys,
    ProjectionField,
)
from loom.core.projection.loaders import JoinFieldsLoader
from loom.testing import make


class ModelFactory(Protocol):
    def __call__(self, **attributes: Any) -> type[BaseModel]: ...


@pytest.fixture
def model_factory() -> ModelFactory:
    def declare(**attributes: Any) -> type[BaseModel]:
        return LoomStructMeta(
            "AcmeDraft", (BaseModel,), {"__tablename__": "acme_drafts", **attributes}
        )

    return declare


class RecordingOpener:
    """Opens secrets from *values* by name, recording each name it is asked for."""

    def __init__(self, values: dict[str, Any]) -> None:
        self._values = values
        self.opened: list[str] = []

    def open(self, name: str, kind: Any = Any) -> Any:
        self.opened.append(name)
        return self._values[name]


@pytest.fixture
def opener() -> RecordingOpener:
    """An opener holding ``api_key`` and a ``db_url`` with a password."""
    return RecordingOpener({"api_key": "key-1", "db_url": "postgresql://app:pw@db:5432/app"})


class Invoice(BaseModel, Audited):
    __tablename__ = "invoices"

    id: int = ColumnField(primary_key=True)
    number: str = ColumnField(length=20)
    iban: str = EncryptedField()
    notes: str | None = EncryptedField(default=None)


class Dossier(msgspec.Struct):
    invoice: Invoice


type InvoiceBody = Invoice | None

_Item = TypeVar("_Item")


class Page(msgspec.Struct, Generic[_Item]):  # noqa: UP046
    owner: Invoice
    items: list[_Item]


class Statement(BaseModel):
    __tablename__ = "statements"

    id: int = ColumnField(primary_key=True)
    accounts: list[dict[str, Any]] = ProjectionField(
        loader=JoinFieldsLoader(model=lambda: Invoice, value_columns=("iban",)), default=[]
    )


class Folder(BaseModel):
    __tablename__ = "folders"

    id: int = ColumnField(primary_key=True)
    folders: list["Folder"] = ColumnField()


UNKNOWN_NAME = msgspec.defstruct("UnknownName", [("other", "Undeclared")])
UNKNOWN_ATTRIBUTE = msgspec.defstruct("UnknownAttribute", [("other", "msgspec.Undeclared")])


@pytest.fixture
def invoice_model() -> type[Invoice]:
    return Invoice


@pytest.fixture
def invoice(invoice_model: type[Invoice]) -> Invoice:
    return make(invoice_model, id=1, number="F-1", iban="ES9121000418450200051332", notes=None)


ClassDeclaration = tuple[str, object, Callable[[type[BaseModel]], object]]

_CLASS_DECLARATIONS: dict[str, tuple[object, Callable[[type[BaseModel]], object]]] = {
    "__unique__": ((("iban",),), lambda model: ModelConstraints(model).unique()),
    "__indexes__": ((("iban",),), lambda model: ModelConstraints(model).indexes()),
    "__partial_unique__": (
        {"open": (("iban",), "id > 0")},
        lambda model: ModelConstraints(model).partial_unique(),
    ),
    "__partial_indexes__": (
        {"open": (("iban",), "id > 0")},
        lambda model: ModelConstraints(model).partial_indexes(),
    ),
    "__business_key__": (BusinessKey("iban"), ModelKeys.business_key),
}


@pytest.fixture(params=_CLASS_DECLARATIONS)
def class_declaration(request: pytest.FixtureRequest) -> ClassDeclaration:
    """A class attribute naming the column ``iban``, its value and what reads it."""
    return (request.param, *_CLASS_DECLARATIONS[request.param])
