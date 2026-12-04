"""The guard review of one function row, the rest of the catalogue matching its revision."""

from __future__ import annotations

from collections.abc import Callable

import pytest

from loom.stores.sqlalchemy.rls.guard_manifest import (
    CATALOG_CHECKS,
    FUNCTIONS,
    GuardRevision,
    GuardRevisions,
    catalog_digest,
)
from loom.stores.sqlalchemy.rls.integrity import GuardCatalog, GuardObject
from loom.testing import make


@pytest.fixture
def function_problems() -> Callable[..., set[str]]:
    lines = dict.fromkeys(CATALOG_CHECKS, ())
    lines[FUNCTIONS] = ("present",)
    digests = {check: catalog_digest(held) for check, held in lines.items()}
    revisions = GuardRevisions(released=(make(GuardRevision, number=1, catalog=digests),))
    schema = make(
        GuardObject,
        kind="schema",
        name="g",
        subject="g",
        owner="postgres",
        grants=("o:USAGE",),
        config=(),
    )

    def review(
        *,
        name: str = "protect_scoped_table",
        grants: tuple[str, ...] = ("o:EXECUTE",),
        config: tuple[str, ...] = ("search_path=pg_catalog, g, pg_temp",),
    ) -> set[str]:
        function = make(
            GuardObject,
            kind="function",
            subject="protect_scoped_table(tbl regclass)",
            name=name,
            owner="postgres",
            grants=grants,
            config=config,
        )
        catalog = make(
            GuardCatalog,
            guard="g",
            lines=lines,
            objects=(schema, function),
            missing_event_triggers=(),
        )
        return {problem.check for problem in catalog.problems(owner="o", revisions=revisions)}

    return review
