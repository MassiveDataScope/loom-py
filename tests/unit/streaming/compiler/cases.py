"""Shared compiler test models and config helpers."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, ClassVar

from loom.core.model import BaseModel, ColumnField, LoomStruct, ProjectionField
from loom.core.projection.loaders import JoinFieldsLoader
from loom.streaming import IntoTable, RecordStep, TableEngine
from loom.streaming.core._message import Message
from tests.helpers.encrypted_models import AcmeSealedAccount
from tests.unit.streaming.doubles import Order


class VaultStatement(BaseModel):
    __tablename__ = "vault_statements_sunk"

    id: int = ColumnField(primary_key=True)
    accounts: list[dict[str, Any]] = ProjectionField(
        loader=JoinFieldsLoader(model=AcmeSealedAccount, value_columns=("iban",)), default=[]
    )


@dataclass(frozen=True)
class IntoVaultCollection:
    """A sink of its own, as a document store's would be."""

    payload: type[VaultStatement] = VaultStatement
    name: str = "s"
    router_branch_safe: ClassVar[bool] = True

    def build_partition(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError


VAULT_SINKS = (
    *(
        IntoTable(payload=AcmeSealedAccount, table="orders", engine=engine, name="s")
        for engine in TableEngine
    ),
    IntoVaultCollection(),
)


class Result(LoomStruct):
    value: str


class FakeStep(RecordStep[Order, Result]):
    def execute(self, message: Message[Order], **kwargs: object) -> Result:
        return Result(value=message.payload.order_id)
