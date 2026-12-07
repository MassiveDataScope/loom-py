from datetime import date
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy.exc import InvalidRequestError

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


class TestBulkInsertSentinels:
    @pytest.mark.parametrize(
        "bulk_insert", [pytest.param(("postgresql", "numeric"), id="postgres")], indirect=True
    )
    async def test_propagates_unmatched_sentinel(
        self, bulk_insert: tuple[SQLAlchemyRepository[Any, Any], list[str]]
    ) -> None:
        repository, _ = bulk_insert

        with pytest.raises(InvalidRequestError, match="sentinel"):
            await repository.create_many(
                [
                    {"price": Decimal("3.005"), "label": "first"},
                    {"price": Decimal("1.005"), "label": "last"},
                ]
            )
