"""One call, and one command, apply every migration group of a store."""

from __future__ import annotations

import json
from typing import Any

import pytest

from tests.integration.rls.plain.conftest import GroupedStore, UpgradeCommand

pytestmark = pytest.mark.integration

_ROW = "op.execute(\"INSERT INTO {s}.sources (id, label) VALUES (1, 'row-value')\")"
_CAST = 'op.execute("SELECT label::integer FROM {s}.sources")'
_LOCKS_ITSELF_OUT = (
    "SET ROLE NONE",
    "ALTER ROLE CURRENT_USER SET role = 'none'",
    "SET ROLE {s}_owner",
)
_DIVISION = "SQLSTATE 22012, DivisionByZeroError at "
_ENGINE_APPLIED = {"name": "engine", "before": [], "after": ["e2"]}
_SHOP_APPLIED = {"name": "shop", "before": [], "after": ["s2"]}


class TestUpgrade:
    async def test_both_groups_from_empty_reach_head_and_a_clean_schema(
        self, released_groups: GroupedStore
    ) -> None:
        report = await released_groups.releases()

        database = released_groups.database
        verified = await released_groups.application.verify(database.superuser)
        assert (json.loads(json.dumps(report.to_dict())), verified.findings) == (
            {"ok": True, "groups": [_ENGINE_APPLIED, _SHOP_APPLIED]},
            (),
        )

    async def test_a_repeat_has_nothing_to_apply(self, released_groups: GroupedStore) -> None:
        await released_groups.releases()

        report = await released_groups.releases()

        assert json.loads(json.dumps(report.to_dict())) == {
            "ok": True,
            "groups": [
                {"name": "engine", "before": ["e2"], "after": ["e2"]},
                {"name": "shop", "before": ["s2"], "after": ["s2"]},
            ],
        }

    @pytest.mark.parametrize(
        ("group", "revision", "listed"),
        [
            ("engine", "e3", [_ENGINE_APPLIED | {"error": _DIVISION + "e3.py:8"}]),
            (
                "shop",
                "s3",
                [_ENGINE_APPLIED, _SHOP_APPLIED | {"error": _DIVISION + "s3.py:8"}],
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
        failing = released_groups.groups[group]
        failing.add_revision(revision, "SELECT 1 / 0")
        failed = await released_groups.releases()
        (failing.trees.structural / "versions" / f"{revision}.py").unlink()
        failing.add_revision(revision)

        repeated = await released_groups.releases()

        database = released_groups.database
        verified = await released_groups.application.verify(database.superuser)
        assert (json.loads(json.dumps(failed.to_dict())), repeated.ok, verified.findings) == (
            {"ok": False, "groups": listed},
            True,
            (),
        )

    @pytest.mark.parametrize(
        ("body", "error"),
        [
            (
                f"{_ROW}\n{_CAST}",
                "SQLSTATE 22P02, InvalidTextRepresentationError at e3.py:9",
            ),
            (
                f"{_ROW}\n{_ROW}",
                "SQLSTATE 23505, UniqueViolationError, schema {s}, table sources, "
                "constraint sources_pkey at e3.py:9",
            ),
            ("raise ValueError('row-value')", "ValueError at e3.py:8"),
        ],
        ids=["a-value-in-the-message", "a-named-constraint", "any-other-error"],
    )
    async def test_an_error_names_no_row_value(
        self, released_groups: GroupedStore, body: str, error: str
    ) -> None:
        released_groups.groups["engine"].add_scripted_revision("e3", body)

        report = await released_groups.releases()

        schema = released_groups.database.schema
        assert report.groups[0].error == error.format(s=schema)

    async def test_a_login_that_cannot_read_a_history_is_reported(
        self, released_groups: GroupedStore
    ) -> None:
        report = await released_groups.application.upgrade(released_groups.database.write)

        assert json.loads(json.dumps(report.to_dict())) == {
            "ok": False,
            "groups": [
                {
                    "name": "engine",
                    "before": None,
                    "after": None,
                    "error": "SQLSTATE 42501, InsufficientPrivilegeError",
                }
            ],
        }

    @pytest.mark.parametrize(
        ("further", "line"),
        [
            ((), "shop: base -> unknown, failed: SQLSTATE 42501, InsufficientPrivilegeError"),
            (("SELECT 1 / 0",), f"shop: base -> unknown, failed: {_DIVISION}s4.py:8"),
        ],
        ids=["the-read-alone-fails", "the-run-failed-first"],
    )
    async def test_a_history_lost_midway_keeps_the_report_and_the_first_failure(
        self, released_groups: GroupedStore, further: tuple[str, ...], line: str
    ) -> None:
        shop = released_groups.groups["shop"]
        shop.add_revision("s3", *_LOCKS_ITSELF_OUT)
        shop.add_revision("s4", *further)

        report = await released_groups.releases()

        assert [str(group) for group in report.groups] == ["engine: base -> e2", line]

    async def test_a_login_that_is_not_the_migrator_is_refused(
        self, released_groups: GroupedStore
    ) -> None:
        await released_groups.releases()

        report = await released_groups.application.upgrade(released_groups.database.write_all)

        assert str(report.groups[0].error).startswith("the migrator must act as")

    async def test_percent_signs_in_a_location_and_a_password_survive(
        self, released_groups: GroupedStore
    ) -> None:
        database = released_groups.database
        migrator = f"{database.schema}_migrator"
        await database.superuser_user.execute(f"ALTER ROLE {migrator} PASSWORD 'a%b@c/d'")
        application = released_groups.with_tree_moved("shop", "shop%revisions")

        report = await application.upgrade(database.as_user(migrator, "a%b@c/d"))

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
            f"engine: base -> e2\nshop: base -> s2, failed: {_DIVISION}s3.py:8\n",
        )
