"""Which ``group=`` a revision line takes."""

from __future__ import annotations

import shutil
from collections.abc import Callable
from pathlib import Path

import pytest

from loom.core.config import ConfigError
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.migrations import RevisionKind, RevisionLine
from tests.unit.core.repository.sqlalchemy.migrations.conftest import StoreBuilder


class TestGroupArgument:
    @pytest.mark.parametrize(
        ("kind", "group"),
        [
            (RevisionKind.STRUCTURE, None),
            (RevisionKind.STRUCTURE, "till"),
            (RevisionKind.DATA, "shop"),
        ],
        ids=["missing", "unknown", "data-run"],
    )
    def test_a_grouped_store_refuses(
        self, grouped_store: StoreSchema, kind: RevisionKind, group: str | None
    ) -> None:
        with pytest.raises(ConfigError, match="schema.migrations declares engine, shop: "):
            RevisionLine.from_store(grouped_store, kind, read_only=False, group=group)

    def test_a_store_without_migrations_refuses_a_group(self, build_store: StoreBuilder) -> None:
        store = build_store()

        with pytest.raises(ConfigError, match="group='shop' does not fit .* declares none"):
            RevisionLine.from_store(store, RevisionKind.STRUCTURE, read_only=False, group="shop")

    def test_each_group_records_in_its_own_table(self, grouped_store: StoreSchema) -> None:
        line = RevisionLine.from_store(
            grouped_store, RevisionKind.STRUCTURE, read_only=False, group="shop"
        )

        assert line.version_table == "v_shop"

    @pytest.mark.parametrize(
        ("kind", "group"),
        [(RevisionKind.STRUCTURE, "engine"), (RevisionKind.DATA, None)],
        ids=["structure", "data"],
    )
    @pytest.mark.parametrize(
        "removed",
        [lambda tree: (tree / "env.py").unlink(), shutil.rmtree],
        ids=["no-env", "no-folder"],
    )
    def test_a_script_location_that_is_no_tree_is_refused_before_connecting(
        self,
        grouped_store: StoreSchema,
        tmp_path: Path,
        kind: RevisionKind,
        group: str | None,
        removed: Callable[[Path], None],
    ) -> None:
        removed(tmp_path / "shop")

        with pytest.raises(ConfigError, match="^migration group shop: script_location .*shop"):
            RevisionLine.from_store(grouped_store, kind, read_only=False, group=group)
