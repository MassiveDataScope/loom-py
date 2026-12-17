"""Bindings shared by the cursor contract tests."""

from typing import Any

import pytest
from typing_extensions import override

from loom.core.errors import UnsupportedQuery
from loom.core.stores.repository import Cursor, CursorCodec, PaginationMode, QuerySpec, SortSpec
from loom.testing import make

_BACKEND = "sqlalchemy"
_MODEL = "billing.Invoice"
_SCOPE = "tenant-a"
_POSITION = make(Cursor, backend=_BACKEND, keys=(1,), tie_breaker=1)
_INVALID = "cursor token is not valid"
_QUERY = make(
    QuerySpec,
    sort=(make(SortSpec, field="created_at", direction="DESC"),),
    pagination=PaginationMode.CURSOR,
)
# Columns of any type, for the tests about the token rather than its values.
_UNTYPED: dict[str, Any] = {"created_at": Any, "updated_at": Any, "account_id": Any, "id": Any}


class BoundCursorCodec(CursorCodec):
    """The real codec with the request defaults shared across these tests."""

    @classmethod
    def signed(cls, **keys: bytes) -> "BoundCursorCodec":
        """A signing codec holding *keys*; the first one signs."""
        return cls(signing="signed", keys=keys, current_key_id=next(iter(keys)))

    @override
    def encode(self, cursor: Cursor = _POSITION, **binding: Any) -> str:
        defaults: dict[str, Any] = {"model": _MODEL, "query": _QUERY, "scope": _SCOPE}
        return super().encode(cursor, **(defaults | binding))

    @override
    def decode(self, token: str, **binding: Any) -> Cursor:
        defaults: dict[str, Any] = {
            "backend": _BACKEND,
            "model": _MODEL,
            "query": _QUERY,
            "scope": _SCOPE,
            "columns": _UNTYPED,
            "primary_key": ("id",),
        }
        return super().decode(token, **(defaults | binding))

    def assert_refused(self, token: str, reason: str = _INVALID, **bind: Any) -> None:
        with pytest.raises(UnsupportedQuery) as excinfo:
            self.decode(token, **bind)
        assert excinfo.value.reason == reason
