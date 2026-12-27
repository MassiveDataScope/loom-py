"""``EncryptedField``: what it declares, what it refuses and where its value stays hidden."""

from __future__ import annotations

from typing import Annotated, Any, Optional

import pytest

from loom.core.errors import InvalidType, InvalidValue
from loom.core.model import (
    ColumnField,
    ColumnKind,
    ColumnType,
    EncryptedField,
    KeyHash,
    ModelDeclaration,
    ScopedField,
)
from loom.core.model.audited import AuditedTable
from loom.core.model.enums import ServerDefault
from loom.core.stores.repository.mutation import MutationEvent
from loom.core.stores.repository.record import WriteSchema
from loom.testing import make
from tests.unit.core.model.conftest import (
    UNKNOWN_ATTRIBUTE,
    UNKNOWN_NAME,
    ClassDeclaration,
    Dossier,
    Folder,
    Invoice,
    InvoiceBody,
    ModelFactory,
    Page,
    Statement,
)

_ENCRYPTED = ColumnType(ColumnKind.ENCRYPTED_TEXT)

_REFUSED_OPTIONS = {
    "primary_key": ColumnField(_ENCRYPTED, primary_key=True),
    "unique": ColumnField(_ENCRYPTED, unique=True),
    "index": ColumnField(_ENCRYPTED, index=True),
    "foreign_key": ColumnField(_ENCRYPTED, foreign_key="accounts.iban"),
    "scope": ScopedField(_ENCRYPTED, scope="company"),
    "derived": ColumnField(_ENCRYPTED, derived=KeyHash.sha256()),
    "server_default": ColumnField(_ENCRYPTED, server_default=ServerDefault.UUID4),
}


class TestEncryptedFieldDeclaration:
    @pytest.mark.parametrize(
        ("option", "column"), _REFUSED_OPTIONS.items(), ids=list(_REFUSED_OPTIONS)
    )
    def test_an_option_that_needs_the_plain_value_is_refused(
        self, option: str, column: Any, model_factory: ModelFactory
    ) -> None:
        with pytest.raises(
            InvalidType, match=rf"AcmeDraft\.iban: an encrypted column cannot declare {option}\Z"
        ):
            model_factory(__annotations__={"iban": str}, iban=column)

    @pytest.mark.parametrize(
        "annotation",
        [int, bytes, Optional[int]],  # noqa: UP045
        ids=["int", "bytes", "optional-int"],
    )
    def test_a_type_other_than_text_is_refused(
        self, annotation: Any, model_factory: ModelFactory
    ) -> None:
        with pytest.raises(InvalidType, match=r"AcmeDraft\.iban: an encrypted column requires str"):
            model_factory(__annotations__={"iban": annotation}, iban=EncryptedField())

    def test_an_optional_text_field_is_nullable(self, invoice_model: type[Invoice]) -> None:
        column = ModelDeclaration(invoice_model).column_fields["notes"]

        assert column.field.nullable is True

    def test_the_annotated_form_declares_the_same_column(self, model_factory: ModelFactory) -> None:
        declared = model_factory(__annotations__={"iban": str}, iban=EncryptedField())
        annotated = model_factory(__annotations__={"iban": Annotated[str, _ENCRYPTED]})

        assert ModelDeclaration(annotated).column_fields == ModelDeclaration(declared).column_fields

    def test_the_model_names_its_encrypted_columns(self, invoice_model: type[Invoice]) -> None:
        assert ModelDeclaration(invoice_model).encrypted_columns == frozenset({"iban", "notes"})

    def test_a_class_declaration_cannot_name_the_column(
        self, class_declaration: ClassDeclaration, model_factory: ModelFactory
    ) -> None:
        declaration, value, read = class_declaration

        with pytest.raises(
            InvalidValue, match=rf"AcmeDraft: {declaration} names encrypted column 'iban'"
        ):
            read(
                model_factory(
                    __annotations__={"id": int, "iban": str},
                    id=ColumnField(primary_key=True),
                    iban=EncryptedField(),
                    **{declaration: value},
                )
            )


class TestEncryptedReach:
    @pytest.mark.parametrize(
        "annotation",
        [
            Invoice,
            Dossier,
            list[Invoice],
            tuple[Invoice, ...],
            dict[str, Invoice],
            Optional[Invoice],  # noqa: UP045
            list[InvoiceBody],
            Statement,
            Page[int],
        ],
        ids=[
            "itself",
            "nested",
            "list",
            "tuple",
            "dict-value",
            "optional",
            "type-alias",
            "projection",
            "generic-record",
        ],
    )
    def test_names_the_encrypted_column_the_annotation_reaches(self, annotation: Any) -> None:
        assert ModelDeclaration.encrypted_reach(annotation) == (Invoice, "iban")

    @pytest.mark.parametrize(
        "annotation",
        [Folder, dict[str, Any], UNKNOWN_NAME, UNKNOWN_ATTRIBUTE],
        ids=["recursive", "plain-container", "unknown-name", "unknown-attribute"],
    )
    def test_finds_none_where_no_encrypted_column_can_be_seen(self, annotation: Any) -> None:
        assert ModelDeclaration.encrypted_reach(annotation) is None


class TestEncryptedValueStaysHidden:
    def test_the_audit_log_excludes_the_encrypted_columns(
        self, invoice_model: type[Invoice]
    ) -> None:
        table = AuditedTable.from_model(
            invoice_model,
            schema=None,
            name="invoices",
            columns=("id", "number", "iban", "notes"),
            key_columns=("id",),
        )

        assert table.excluded == frozenset({"iban", "notes"})

    def test_repr_masks_the_value_and_shows_none_and_plain_fields(self, invoice: Invoice) -> None:
        assert repr(invoice) == "Invoice(id=1, number='F-1', iban=***, notes=None)"

    def test_repr_masks_a_projection_that_carries_the_column(self) -> None:
        statement = make(Statement, id=1, accounts=[{"iban": "ES9121000418450200051332"}])

        assert repr(statement) == "Statement(id=1, accounts=***)"

    def test_repr_masks_every_value_while_an_annotation_is_unresolved(
        self, model_factory: ModelFactory
    ) -> None:
        model = model_factory(
            __annotations__={"iban": str, "owner": "AcmeMissing"}, iban=EncryptedField()
        )

        shown = repr(model(iban="ES9121000418450200051332", owner=None))

        assert shown == "AcmeDraft(iban=***, owner=None)"

    def test_cache_tags_hold_no_encrypted_value(self, invoice: Invoice) -> None:
        event = MutationEvent.deleted(WriteSchema.of(Invoice), invoice, 1)

        assert event.tags == frozenset({"invoices:list", "invoices:id:1", "invoices:number:F-1"})
