from __future__ import annotations

import msgspec
import pytest

from loom.core.stores.repository import (
    CursorResult,
    FilterGroup,
    FilterOp,
    FilterParams,
    FilterSpec,
    PageParams,
    PageResult,
    PaginationMode,
    QuerySpec,
    SortSpec,
)
from loom.testing import make


class AcmeQueryOutput(msgspec.Struct):
    id: int


class TestPageParams:
    def test_offset_calculation(self) -> None:
        params = make(PageParams, page=3, limit=25)
        assert params.offset == 50

    @pytest.mark.parametrize(
        ("match", "page", "limit"),
        [
            pytest.param("page must be >= 1", 0, 10, id="invalid_page_raises_error"),
            pytest.param("limit must be in", 1, 0, id="invalid_limit_raises_error"),
        ],
    )
    def test_invalid_page_params_raise_error(self, match: str, page: int, limit: int) -> None:
        with pytest.raises(ValueError, match=match):
            make(PageParams, page=page, limit=limit)


class TestPageResult:
    @pytest.mark.parametrize(
        ("count", "total", "page", "limit", "has_next"),
        [
            pytest.param(0, 0, 1, 10, False, id="empty_page"),
            pytest.param(10, 20, 2, 10, False, id="last_page_exact_fit"),
            pytest.param(10, 25, 1, 10, True, id="page_with_more_following"),
            pytest.param(0, 5, 3, 10, False, id="offset_past_total"),
        ],
    )
    def test_from_page_knows_whether_another_page_follows(
        self, count: int, total: int, page: int, limit: int, has_next: bool
    ) -> None:
        items = [AcmeQueryOutput(id=index) for index in range(count)]
        params = make(PageParams, page=page, limit=limit)

        result = PageResult.from_page(items, total, params)

        assert result == PageResult(
            items=tuple(items),
            total_count=total,
            page=page,
            limit=limit,
            has_next=has_next,
        )


class TestCursorResult:
    @pytest.mark.parametrize(
        ("row_count", "limit", "has_next", "next_cursor", "encoded_ids"),
        [
            pytest.param(1, 2, False, None, (), id="short_page"),
            pytest.param(2, 2, False, None, (), id="exact_limit"),
            pytest.param(3, 2, True, "cursor-1", (1,), id="probe_row"),
        ],
    )
    def test_from_probe_maps_only_the_kept_rows(
        self,
        row_count: int,
        limit: int,
        has_next: bool,
        next_cursor: str | None,
        encoded_ids: tuple[int, ...],
    ) -> None:
        mapped: list[int] = []
        encoded: list[int] = []

        def item_of(row: int) -> AcmeQueryOutput:
            mapped.append(row)
            return AcmeQueryOutput(id=row)

        def position_of(item: AcmeQueryOutput) -> str:
            encoded.append(item.id)
            return f"cursor-{item.id}"

        result = CursorResult.from_probe(
            range(row_count), limit, item_of=item_of, position_of=position_of
        )

        kept = min(row_count, limit)
        assert mapped == list(range(kept))
        assert tuple(encoded) == encoded_ids
        assert result == CursorResult(
            items=tuple(AcmeQueryOutput(id=row) for row in range(kept)),
            next_cursor=next_cursor,
            has_next=has_next,
        )


class TestFilterParams:
    def test_filter_params_default_dict(self) -> None:
        params = FilterParams()
        assert params.filters == {}


class TestQueryContracts:
    def test_value_objects_support_positional_construction(self) -> None:
        filter_spec = FilterSpec("price", FilterOp.GTE, 10.0)
        filter_group = FilterGroup((filter_spec,), "OR")
        sort_spec = SortSpec("name", "DESC")
        query = QuerySpec(
            filter_group,
            (sort_spec,),
            PaginationMode.CURSOR,
            25,
            3,
            "cursor-1",
        )

        assert filter_spec.field == "price"
        assert filter_spec.op is FilterOp.GTE
        assert filter_spec.value == pytest.approx(10.0)
        assert filter_group.filters == (filter_spec,)
        assert filter_group.op == "OR"
        assert sort_spec.field == "name"
        assert sort_spec.direction == "DESC"
        assert query.filters == filter_group
        assert query.sort == (sort_spec,)
        assert query.pagination is PaginationMode.CURSOR
        assert query.limit == 25
        assert query.page == 3
        assert query.cursor == "cursor-1"

    def test_value_objects_are_frozen(self) -> None:
        query = make(QuerySpec)

        with pytest.raises(AttributeError):
            query.limit = 100  # type: ignore[misc]

    def test_value_objects_roundtrip_with_msgspec(self) -> None:
        original = make(
            QuerySpec,
            filters=FilterGroup(
                filters=(FilterSpec("price", FilterOp.LTE, 99.0),),
                op="AND",
            ),
            sort=(SortSpec("created_at", "DESC"),),
            pagination=PaginationMode.OFFSET,
            limit=20,
            page=2,
        )

        restored = msgspec.json.decode(
            msgspec.json.encode(original),
            type=QuerySpec,
        )

        assert restored == original
