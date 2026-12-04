from __future__ import annotations

import dataclasses
import re
from collections import Counter
from collections.abc import Callable
from importlib.resources import files

import pytest

from loom.core.schema_names import SchemaNames
from loom.stores.sqlalchemy.rls import BootstrapConfig, DatabaseRoles, DatabaseUser
from loom.stores.sqlalchemy.rls.guard_manifest import (
    CATALOG_CHECKS,
    FUNCTIONS,
    preflight_sql,
)
from loom.stores.sqlalchemy.rls.integrity import GuardCatalog
from loom.testing import make

GUARD = files("loom.stores.sqlalchemy.rls") / "guard"
LITERAL = re.compile(r"'(?:[^']|'')*'")
MIN_LITERAL = 5
MAX_REPEATS = 2


def _config(**overrides: object) -> BootstrapConfig:
    config = BootstrapConfig(
        schema="s1",
        roles=DatabaseRoles(owner="r_owner", migrator="r_migrator"),
        database_users={"u_read": DatabaseUser(login=True, access="read")},
        names=SchemaNames.derived("s1"),
    )
    return dataclasses.replace(config, **overrides)


def _repeated_literals(text: str) -> dict[str, int]:
    counts = Counter(m for m in LITERAL.findall(text) if len(m) - 2 >= MIN_LITERAL)
    return {literal: count for literal, count in counts.items() if count > MAX_REPEATS}


class TestGuardReview:
    @pytest.mark.parametrize(
        "filename", sorted(entry.name for entry in GUARD.iterdir() if entry.name.endswith(".sql"))
    )
    def test_no_quoted_literal_of_five_characters_repeats_three_times_in_a_guard_file(
        self,
        filename: str,
    ) -> None:
        text = (GUARD / filename).read_text(encoding="utf-8")

        assert _repeated_literals(text) == {}

    def test_the_literal_counter_finds_a_repetition(self) -> None:
        text = "SELECT 'bypass', 'bypass', 'bypass', 'four', 'four', 'four'"

        assert _repeated_literals(text) == {"'bypass'": 3}

    def test_the_preflight_pins_its_search_path(self) -> None:
        assert "SET search_path = pg_catalog, pg_temp" in preflight_sql()

    def test_a_catalog_that_differs_is_named_by_check(self) -> None:
        lines = dict.fromkeys(CATALOG_CHECKS, ())
        lines[FUNCTIONS] = ("present",)
        lines["constraints"] = ("config.extra",)
        catalog = make(
            GuardCatalog,
            guard="g",
            lines=lines,
            objects=(),
            missing_event_triggers=(),
        )

        problems = catalog.problems(owner="postgres")

        assert "guard.constraints" in {problem.check for problem in problems}

    def test_a_function_search_path_puts_pg_catalog_first(
        self, function_problems: Callable[..., set[str]]
    ) -> None:
        checks = function_problems(config=("search_path=g, pg_catalog, pg_temp",))

        assert checks == {"guard.function_config"}

    def test_execute_granted_to_a_foreign_role_is_reported(
        self, function_problems: Callable[..., set[str]]
    ) -> None:
        checks = function_problems(grants=("o:EXECUTE", "r:EXECUTE"))

        assert checks == {"guard.function_grants"}

    def test_the_password_function_pins_log_statement(
        self, function_problems: Callable[..., set[str]]
    ) -> None:
        checks = function_problems(name="set_password_verifier", grants=())

        assert checks == {"guard.function_config"}
