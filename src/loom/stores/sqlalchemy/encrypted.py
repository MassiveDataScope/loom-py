"""The column type of an encrypted text field."""

from __future__ import annotations

from contextlib import suppress
from typing import Any, Final, cast

from sqlalchemy import Column, Dialect, LargeBinary
from sqlalchemy.exc import DontWrapMixin
from sqlalchemy.sql import operators
from sqlalchemy.types import TypeDecorator

from loom.core.errors import InvalidUse, UnsupportedQuery
from loom.core.stores.encryption import ENCRYPTION_SECTION, FieldCipher

CIPHER_KEY: Final = "loom.field_cipher"
"""Key of ``MetaData.info`` holding the cipher its encrypted columns are compiled with."""

_NULL_TESTS: Final = frozenset({operators.eq, operators.ne, operators.is_, operators.is_not})


class _PlaintextRefused(InvalidUse, DontWrapMixin):
    """A value an encrypted column cannot seal.

    SQLAlchemy does not wrap it, so no statement parameters travel with it.
    """


class EncryptedText(TypeDecorator[str]):
    """A text column stored as the sealed bytes of its value.

    ``None`` is stored as ``NULL``. The column can be tested for ``NULL`` and
    compared with ``==`` against a :class:`~sqlalchemy.Column`, which is how
    SQLAlchemy tells its columns apart. Every other operand or operator,
    ordering included, raises :class:`~loom.core.errors.UnsupportedQuery`.

    Args:
        table: Table name, without schema.
        column: Column name.
        cipher: Seals and opens the values; without one, any value is refused.

    Raises:
        InvalidUse: When a value is bound or read without a cipher, or a bound
            value is not text that UTF-8 can encode. The message names the table
            and the column, never the value.
    """

    impl = LargeBinary
    cache_ok = True

    class comparator_factory(TypeDecorator.Comparator[str]):  # noqa: N801  # pyright: ignore[reportIncompatibleVariableOverride]  # ty: ignore[incompatible-attribute-override]
        """Lets through the ``NULL`` tests and ``==`` between columns.

        SQLAlchemy tells its columns apart with ``==``, as in ``column not in
        columns``. A value, a bound parameter or any other expression is refused:
        it would be sealed under a new nonce and match no row.
        """

        __slots__ = ()

        def operate(self, op: operators.OperatorType, *other: Any, **kwargs: Any) -> Any:
            """Apply *op* when it tests for ``NULL`` or compares two columns, else refuse it."""
            if len(other) == 1 and self._is_allowed(op, other[0]):
                return super().operate(op, *other, **kwargs)
            raise self._refusal()

        def reverse_operate(self, op: operators.OperatorType, other: Any, **kwargs: Any) -> Any:
            """Refuse an operator that has the column on its right side."""
            raise self._refusal()

        @staticmethod
        def _is_allowed(op: operators.OperatorType, operand: object) -> bool:
            if operand is None:
                return op in _NULL_TESTS
            return op is operators.eq and isinstance(operand, Column)

        def _refusal(self) -> UnsupportedQuery:
            column = cast(EncryptedText, self.expr.type)
            return UnsupportedQuery(
                f"{column.table}.{column.column} is encrypted; it cannot be filtered or sorted"
            )

    def __init__(self, table: str, column: str, cipher: FieldCipher | None) -> None:
        super().__init__()
        self.table = table
        self.column = column
        self.cipher = cipher

    @property
    def python_type(self) -> type[str]:
        return str

    def process_bind_param(self, value: object, dialect: Dialect) -> bytes | None:
        if value is None:
            return None
        if not isinstance(value, str):
            raise self._refused_value("takes text only")
        cipher = self._required_cipher()
        with suppress(UnicodeEncodeError):
            return cipher.encrypt(value, table=self.table, column=self.column)
        raise self._refused_value("takes text that UTF-8 can encode")

    def process_result_value(self, value: Any, dialect: Dialect) -> str | None:
        if value is None:
            return None
        return self._required_cipher().decrypt(bytes(value), table=self.table, column=self.column)

    def _required_cipher(self) -> FieldCipher:
        if self.cipher is None:
            raise self._refused_value(f"has no cipher; configure {ENCRYPTION_SECTION}")
        return self.cipher

    def _refused_value(self, reason: str) -> _PlaintextRefused:
        return _PlaintextRefused(f"encrypted column {self.table}.{self.column} {reason}")
