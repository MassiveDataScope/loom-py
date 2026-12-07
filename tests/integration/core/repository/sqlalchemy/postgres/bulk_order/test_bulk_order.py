from datetime import date
from decimal import Decimal
from typing import Any

import pytest

from loom.core.stores.repository import OnConflict
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository

pytestmark = pytest.mark.integration


class TestDatedBulkInsert:
    @pytest.mark.parametrize(
        ("bulk_insert", "key"),
        [
            pytest.param(("postgresql", "date"), {}, id="postgres-date"),
            pytest.param(("postgresql", "composite"), {"number": 7}, id="postgres-composite"),
            pytest.param(("sqlite", "date"), {}, id="sqlite-date"),
            pytest.param(("sqlite", "composite"), {"number": 7}, id="sqlite-composite"),
        ],
        indirect=["bulk_insert"],
    )
    @pytest.mark.parametrize("mode", [OnConflict.ERROR, OnConflict.IGNORE], ids=["error", "ignore"])
    async def test_correlates_in_one_statement(
        self,
        bulk_insert: tuple[SQLAlchemyRepository[Any, Any], list[str]],
        key: dict[str, int],
        mode: OnConflict,
    ) -> None:
        repository, statements = bulk_insert
        rows = [
            {**key, "day": date(2026, 12, 3), "label": "first"},
            {**key, "day": date(2026, 12, 1), "label": "existing"},
            {**key, "day": date(2026, 12, 2), "label": "last"},
        ]
        if mode is OnConflict.IGNORE:
            await repository.create(rows[1])
            statements.clear()
        created = await repository.create_many(rows, on_conflict=mode)

        expected = ["first", "last"] if mode is OnConflict.IGNORE else ["first", "existing", "last"]
        assert (len(statements), [row.label for row in created]) == (1, expected)


_ROUNDED_PRICES = (Decimal("3.005"), Decimal("1.005"))


class TestNormalizedBulkInsert:
    @pytest.mark.parametrize(
        ("bulk_insert", "key", "values"),
        [
            pytest.param(
                ("postgresql", "numeric"),
                "price",
                _ROUNDED_PRICES,
                id="postgres-numeric",
            ),
            pytest.param(
                ("sqlite", "numeric"),
                "price",
                _ROUNDED_PRICES,
                id="sqlite-numeric",
            ),
            pytest.param(
                ("postgresql", "inet"),
                "address",
                ("192.0.2.3", "192.0.2.1"),
                id="postgres-inet",
            ),
            pytest.param(
                ("postgresql", "tsvector"),
                "document",
                ("first", "last"),
                id="postgres-tsvector",
            ),
        ],
        indirect=["bulk_insert"],
    )
    @pytest.mark.parametrize("mode", [OnConflict.ERROR, OnConflict.IGNORE], ids=["error", "ignore"])
    async def test_preserves_order_when_readback_changes_keys(
        self,
        bulk_insert: tuple[SQLAlchemyRepository[Any, Any], list[str]],
        key: str,
        values: tuple[object, object],
        mode: OnConflict,
    ) -> None:
        repository, _ = bulk_insert

        created = await repository.create_many(
            [{key: values[0], "label": "first"}, {key: values[1], "label": "last"}],
            on_conflict=mode,
        )

        assert [row.label for row in created] == ["first", "last"]
