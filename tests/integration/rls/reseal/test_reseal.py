"""Re-sealing under row-level security: each identity rewrites the rows it may update."""

from __future__ import annotations

import pytest

from tests.integration.rls.reseal.conftest import ACME, GLOBEX, Books

pytestmark = pytest.mark.integration


class TestResealOfAScopedTable:
    async def test_each_identity_reseals_the_rows_of_its_tenant_alone(
        self, rekeyed_books: Books
    ) -> None:
        await rekeyed_books.reseal_as(ACME)
        after_acme = await rekeyed_books.sealed()
        await rekeyed_books.reseal_as(GLOBEX)

        assert (after_acme, await rekeyed_books.sealed()) == (
            ("acme A 1 k2 k2", "acme A 2 k2", "acme B 1 k2", "globex A 1 k1", "globex B 1 k1"),
            ("acme A 1 k2 k2", "acme A 2 k2", "acme B 1 k2", "globex A 1 k2", "globex B 1 k2"),
        )

    async def test_without_an_identity_nothing_changes(self, rekeyed_books: Books) -> None:
        await rekeyed_books.reseal_as(None)

        assert await rekeyed_books.sealed() == (
            "acme A 1 k1 k1",
            "acme A 2 k1",
            "acme B 1 k1",
            "globex A 1 k1",
            "globex B 1 k1",
        )
