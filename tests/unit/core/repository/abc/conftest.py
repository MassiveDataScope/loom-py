"""Codecs used by the cursor contract tests."""

import secrets
from collections.abc import Callable

import pytest

from loom.core.stores.repository import (
    FilterGroup,
    FilterOp,
    FilterSpec,
    PaginationMode,
    QuerySpec,
    SortSpec,
)
from loom.testing import make

from .doubles import _QUERY, BoundCursorCodec


@pytest.fixture
def codec() -> BoundCursorCodec:
    return BoundCursorCodec(
        signing="signed", keys={"current": secrets.token_bytes(32)}, current_key_id="current"
    )


@pytest.fixture
def unsigned() -> BoundCursorCodec:
    return BoundCursorCodec(signing="unsigned")


@pytest.fixture
def filtered_query() -> Callable[..., QuerySpec]:
    def query(*rules: FilterSpec) -> QuerySpec:
        return make(
            QuerySpec,
            filters=make(FilterGroup, filters=rules),
            sort=_QUERY.sort,
            pagination=PaginationMode.CURSOR,
        )

    return query


@pytest.fixture
def status_query(filtered_query: Callable[..., QuerySpec]) -> Callable[[object], QuerySpec]:
    def query(value: object) -> QuerySpec:
        return filtered_query(make(FilterSpec, field="status", op=FilterOp.EQ, value=value))

    return query


@pytest.fixture
def sorted_query() -> Callable[[str], QuerySpec]:
    def query(field: str) -> QuerySpec:
        return make(
            QuerySpec, sort=(make(SortSpec, field=field),), pagination=PaginationMode.CURSOR
        )

    return query
