"""Encrypted columns on a SQLAlchemy store: sealed at rest, refused in queries."""

from __future__ import annotations

import operator
from collections.abc import Callable

import httpx
import pytest
from sqlalchemy import Column, Engine, MetaData, String, bindparam, text

from loom.core.config import ConfigError
from loom.core.errors import (
    InternalError,
    InvalidUse,
    InvalidValue,
    SecretNotGranted,
    UnsupportedQuery,
)
from loom.core.stores.encryption import FieldCipher
from loom.stores.sqlalchemy.encrypted import EncryptedText
from loom.stores.sqlalchemy.schema import compile_all
from tests.helpers.composition import Serving, composition_project

from ._doubles import _InvoiceSnapshot, _Payee, _Receipt
from .conftest import (
    EncryptedInvoices,
    EncryptedStoreAt,
    ForbiddenQuery,
    RefusedValue,
)


class TestEncryptedColumns:
    async def test_create_many_returns_text_and_stores_sealed_bytes(
        self, invoices: EncryptedInvoices, iban: str
    ) -> None:
        rows = await invoices.repository.create_many([{"iban": iban}, {"iban": "DE89"}])

        stored = (await invoices.stored("iban"))[0]
        assert ([row.iban for row in rows], type(stored), iban.encode() in stored) == (
            [iban, "DE89"],
            bytes,
            False,
        )

    async def test_refuses_a_filter_or_a_sort(
        self, invoices: EncryptedInvoices, forbidden_query: ForbiddenQuery
    ) -> None:
        with pytest.raises(UnsupportedQuery, match="is encrypted; it cannot be filtered or sorted"):
            await forbidden_query(invoices.repository)

    async def test_a_value_copied_to_another_column_does_not_open(
        self, invoices: EncryptedInvoices, iban: str
    ) -> None:
        created = await invoices.repository.create({"iban": iban})
        await invoices.run_sql("UPDATE enc_invoices SET notes = iban")

        with pytest.raises(InternalError, match=r"cannot open enc_invoices\.notes"):
            await invoices.repository.get_by_id(created.id)


class TestEncryptedTextComparisons:
    @pytest.mark.parametrize(
        ("compare", "other"),
        [(operator.eq, bindparam("iban")), (operator.ne, Column("notes", String()))],
        ids=["equal_to_a_parameter", "unequal_to_a_column"],
    )
    def test_is_refused(
        self,
        field_cipher: FieldCipher,
        compare: Callable[[object, object], object],
        other: object,
    ) -> None:
        column = Column("iban", EncryptedText(table="invoices", column="iban", cipher=field_cipher))

        with pytest.raises(UnsupportedQuery, match=r"invoices\.iban is encrypted"):
            compare(column, other)


class TestEncryptedTextCacheKey:
    def test_a_statement_seals_for_its_own_column(
        self, sqlite_engine: Engine, field_cipher: FieldCipher
    ) -> None:
        sealed = text("SELECT :value")
        first = EncryptedText(table="invoices", column="iban", cipher=field_cipher)
        second = EncryptedText(table="invoices", column="notes", cipher=field_cipher)

        with sqlite_engine.connect() as connection:
            connection.execute(sealed.bindparams(bindparam("value", "a", first)))
            token = connection.execute(sealed.bindparams(bindparam("value", "b", second))).scalar()

        assert field_cipher.decrypt(token, table="invoices", column="notes") == "b"


class TestEncryptedStoreStart:
    async def test_refuses_to_start_without_the_encryption_section(
        self, encrypted_store_at: EncryptedStoreAt
    ) -> None:
        project = composition_project(encrypted_store_at("sqlite+aiosqlite:///", encryption=False))
        serving = Serving(_Payee)

        with pytest.raises(ConfigError, match=r"_Payee.*stores\.settings\.encryption"):
            project.compose(serving)

    async def test_refuses_to_start_when_the_service_does_not_open_the_key(
        self, encrypted_store_at: EncryptedStoreAt
    ) -> None:
        project = composition_project(encrypted_store_at("sqlite+aiosqlite:///", granted=False))
        serving = Serving(_Payee)

        with pytest.raises(SecretNotGranted, match=r"encryption\.keys\.k1"):
            project.compose(serving)

    async def test_a_store_without_encrypted_models_reads_no_key(
        self, encrypted_store_at: EncryptedStoreAt
    ) -> None:
        context = encrypted_store_at("sqlite+aiosqlite:///", granted=False)
        application = composition_project(context).compose(Serving(_Receipt))

        async with application.running() as running:
            created = await running.repositories[_Receipt].create({"number": "F-1"})

        assert created.number == "F-1"


class TestRefusedValues:
    def test_a_refused_write_raises_a_loom_error_that_carries_the_value_nowhere(
        self, refused_value: RefusedValue, iban: str
    ) -> None:
        chain, reason = refused_value

        assert (
            isinstance(chain.raised, InvalidUse),
            f"enc_invoices.iban {reason}" in str(chain.raised),
            iban in chain.shown,
        ) == (True, True, False)

    def test_reading_without_a_cipher_is_refused(
        self, unreadable_rows: Callable[[], object]
    ) -> None:
        with pytest.raises(InvalidUse, match=r"enc_invoices\.iban has no cipher"):
            unreadable_rows()


class TestAlteredTokenOverHttp:
    async def test_reading_it_answers_the_generic_500(
        self, invoices: EncryptedInvoices, invoice_client: httpx.AsyncClient, iban: str
    ) -> None:
        created = await invoices.repository.create({"iban": iban, "notes": "paid"})
        await invoices.run_sql("UPDATE enc_invoices SET iban = notes")

        response = await invoice_client.get(f"/invoices/{created.id}")

        assert (response.status_code, response.content) == (
            500,
            b'{"code":"internal_error","message":"An unexpected error occurred","trace_id":""}',
        )


class TestJsonHoldingAnEncryptedModel:
    def test_is_refused_at_compile(self) -> None:
        with pytest.raises(InvalidValue, match=r"_InvoiceSnapshot\.body.*_Invoice\.iban"):
            compile_all(_InvoiceSnapshot, metadata=MetaData())
