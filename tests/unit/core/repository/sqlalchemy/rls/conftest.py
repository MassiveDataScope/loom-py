"""Catalogue rows the guard-review tests build."""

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
def schema_row() -> GuardObject:
    return make(
        GuardObject,
        kind="schema",
        name="g",
        subject="g",
        owner="postgres",
        grants=("o:USAGE",),
        config=(),
    )


@pytest.fixture
def reviewed() -> Callable[..., tuple[GuardCatalog, GuardRevisions]]:
    def build(*objects: GuardObject) -> tuple[GuardCatalog, GuardRevisions]:
        lines = dict.fromkeys(CATALOG_CHECKS, ())
        lines[FUNCTIONS] = ("present",)
        catalog = {check: catalog_digest(held) for check, held in lines.items()}
        revision = make(GuardRevision, number=1, catalog=catalog)
        revisions = GuardRevisions(released=(revision,), minimum_compatible=1)
        reviewed_catalog = make(
            GuardCatalog,
            guard="g",
            lines=lines,
            objects=objects,
            missing_event_triggers=(),
        )
        return reviewed_catalog, revisions

    return build
