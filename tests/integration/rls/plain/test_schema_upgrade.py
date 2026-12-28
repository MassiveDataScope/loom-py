"""One call, and one command, apply every migration group of a store."""

from __future__ import annotations

import json
from typing import Any

import pytest

from tests.integration.rls.plain.conftest import GroupedStore, UpgradeCommand

pytestmark = pytest.mark.integration

_ROW = "INSERT INTO {s}.sources (id, label) VALUES (1, 'row-value')"
_DIVISION = "SQLSTATE 22012: division by zero"


_ENGINE_APPLIED = {"name": "engine", "before": [], "after": ["e2"]}
_SHOP_APPLIED = {"name": "shop", "before": [], "after": ["s2"]}


class TestUpgrade:
    async def test_both_groups_from_empty_reach_head_and_a_clean_schema(
        self, released_groups: GroupedStore
    ) -> None:
        application, database = released_groups.application, released_groups.database

        report = await application.upgrade(database.migrator)

        verified = await application.verify(database.superuser)
        assert (report.to_dict(), verified.findings) == (
            {
                "ok": True,
                "groups": [_ENGINE_APPLIED, _SHOP_APPLIED],
            },
            (),
        )

    async def test_a_repeat_has_nothing_to_apply(self, released_groups: GroupedStore) -> None:
        application, migrator = released_groups.application, released_groups.database.migrator
        await application.upgrade(migrator)

        report = await application.upgrade(migrator)

        assert report.to_dict() == {
            "ok": True,
            "groups": [
                {"name": "engine", "before": ["e2"], "after": ["e2"]},
                {"name": "shop", "before": ["s2"], "after": ["s2"]},
            ],
        }

    @pytest.mark.parametrize(
        ("group", "revision", "listed"),
        [
            ("engine", "e3", [_ENGINE_APPLIED | {"error": _DIVISION}]),
            (
                "shop",
                "s3",
                [_ENGINE_APPLIED, _SHOP_APPLIED | {"error": _DIVISION}],
            ),
        ],
        ids=["the-first-group", "a-later-group"],
    )
    async def test_a_failing_group_stops_the_call_and_a_repeat_finishes(
        self,
        released_groups: GroupedStore,
        group: str,
        revision: str,
        listed: list[dict[str, Any]],
    ) -> None:
        application, database = released_groups.application, released_groups.database
        failing = released_groups.groups[group]
        failing.add_revision(revision, "SELECT 1 / 0")
        failed = await application.upgrade(database.migrator)
        (failing.trees.structural / "versions" / f"{revision}.py").unlink()
        failing.add_revision(revision)

        repeated = await application.upgrade(database.migrator)

        verified = await application.verify(database.superuser)
        assert (failed.to_dict(), repeated.ok, verified.findings) == (
            {"ok": False, "groups": listed},
            True,
            (),
        )

    @pytest.mark.parametrize(
        ("body", "error"),
        [
            (
                f"op.execute({_ROW!r})\nop.execute({_ROW!r})",
                'SQLSTATE 23505: duplicate key value violates unique constraint "sources_pkey"',
            ),
            ("raise ValueError('row-value')", "ValueError"),
        ],
        ids=["a-database-error", "any-other-error"],
    )
    async def test_an_error_holds_no_row_value(
        self, released_groups: GroupedStore, body: str, error: str
    ) -> None:
        released_groups.groups["engine"].add_scripted_revision("e3", body)

        report = await released_groups.application.upgrade(released_groups.database.migrator)

        assert report.groups[0].error == error

    async def test_a_login_that_is_not_the_migrator_is_refused(
        self, released_groups: GroupedStore
    ) -> None:
        application, database = released_groups.application, released_groups.database
        await application.upgrade(database.migrator)

        report = await application.upgrade(database.write_all)

        assert str(report.groups[0].error).startswith("the migrator must act as")

    async def test_percent_signs_in_a_location_and_the_url_survive(
        self, released_groups: GroupedStore
    ) -> None:
        application = released_groups.with_tree_moved("shop", "shop%revisions")
        url = f"{released_groups.database.migrator}?prepared_statement_cache_size=%31"

        report = await application.upgrade(url)

        assert report.ok


class TestUpgradeCommand:
    async def test_json_goes_alone_to_stdout(
        self, released_groups: GroupedStore, upgrade_command: UpgradeCommand
    ) -> None:
        released_groups.groups["shop"].add_scripted_revision("s3", "print('noise')")

        result = await upgrade_command("json")

        assert (result.exit_code, json.loads(result.stdout)) == (
            0,
            {
                "ok": True,
                "groups": [_ENGINE_APPLIED, _SHOP_APPLIED | {"after": ["s3"]}],
            },
        )

    async def test_text_is_one_line_per_group(self, upgrade_command: UpgradeCommand) -> None:
        first = await upgrade_command("text")

        repeated = await upgrade_command("text")

        assert (first.stdout, repeated.stdout, repeated.exit_code) == (
            "engine: base -> e2\nshop: base -> s2\n",
            "engine: e2 (nothing to apply)\nshop: s2 (nothing to apply)\n",
            0,
        )

    async def test_a_failed_group_exits_1(
        self, released_groups: GroupedStore, upgrade_command: UpgradeCommand
    ) -> None:
        released_groups.groups["shop"].add_revision("s3", "SELECT 1 / 0")

        result = await upgrade_command("text")

        assert (result.exit_code, result.stdout) == (
            1,
            f"engine: base -> e2\nshop: base -> s2, failed: {_DIVISION}\n",
        )
