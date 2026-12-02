from __future__ import annotations

import dataclasses
import re
from collections import Counter
from importlib.resources import files

import pytest

from loom.core.schema_names import SchemaNames
from loom.stores.sqlalchemy.rls import BootstrapConfig, DatabaseRoles, DatabaseUser
from loom.stores.sqlalchemy.rls.bootstrap import QUIET_LOGS, scram_sha256_verifier
from loom.stores.sqlalchemy.rls.guard_manifest import (
    CATALOG_CHECKS,
    FUNCTIONS,
    GuardRevision,
    GuardRevisions,
    catalog_digest,
    preflight_sql,
)
from loom.stores.sqlalchemy.rls.integrity import GuardCatalog, GuardObject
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


def _function(
    *,
    name: str = "protect_scoped_table",
    grants: tuple[str, ...] = ("o:EXECUTE",),
    config: tuple[str, ...] = ("search_path=pg_catalog, g, pg_temp",),
) -> GuardObject:
    return make(
        GuardObject,
        kind="function",
        subject="protect_scoped_table(tbl regclass)",
        name=name,
        owner="postgres",
        grants=grants,
        config=config,
    )


def _schema_row() -> GuardObject:
    return make(
        GuardObject,
        kind="schema",
        name="g",
        subject="g",
        owner="postgres",
        grants=("o:USAGE",),
        config=(),
    )


def _reviewed(*objects: GuardObject) -> tuple[GuardCatalog, GuardRevisions]:
    lines = dict.fromkeys(CATALOG_CHECKS, ())
    lines[FUNCTIONS] = ("present",)
    catalog = {check: catalog_digest(held) for check, held in lines.items()}
    revision = make(GuardRevision, number=1, catalog=catalog)
    revisions = GuardRevisions(released=(revision,), minimum_compatible=1)
    reviewed = make(
        GuardCatalog,
        guard="g",
        lines=lines,
        objects=objects,
        missing_event_triggers=(),
    )
    return reviewed, revisions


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

    def test_a_function_search_path_puts_pg_catalog_first(self) -> None:
        catalog, revisions = _reviewed(
            _schema_row(), _function(config=("search_path=g, pg_catalog, pg_temp",))
        )

        problems = catalog.problems(owner="o", revisions=revisions)

        assert {problem.check for problem in problems} == {"guard.function_config"}

    def test_execute_granted_to_a_foreign_role_is_reported(self) -> None:
        catalog, revisions = _reviewed(_schema_row(), _function(grants=("o:EXECUTE", "r:EXECUTE")))

        problems = catalog.problems(owner="o", revisions=revisions)

        assert {problem.check for problem in problems} == {"guard.function_grants"}

    def test_the_password_function_pins_log_statement(self) -> None:
        catalog, revisions = _reviewed(
            _schema_row(), _function(name="set_password_verifier", grants=())
        )

        problems = catalog.problems(owner="o", revisions=revisions)

        assert {problem.check for problem in problems} == {"guard.function_config"}

    def test_scram_iterations_default_to_the_postgres_default(self) -> None:
        assert _config().scram_iterations == 4096

    def test_scram_iterations_below_the_postgres_default_are_refused(self) -> None:
        config = _config(scram_iterations=1000)

        with pytest.raises(ValueError, match="scram_iterations"):
            config.validated()

    def test_the_verifier_carries_the_configured_iterations(self) -> None:
        verifier = scram_sha256_verifier("pw", salt=b"0" * 16, iterations=8192)

        assert verifier.startswith("SCRAM-SHA-256$8192:")

    def test_revoking_public_is_opt_in(self) -> None:
        assert _config().revoke_public is False

    def test_the_document_names_every_config_column(self) -> None:
        document = _config().document()

        assert set(document) == {
            "app_schema",
            "owner_role",
            "migrator_role",
            "readers_role",
            "writers_role",
            "version_table",
            "data_version_table",
            "auditor_role",
            "retention_months",
            "users",
            "revoke_public",
        }

    def test_the_bootstrap_quiets_statement_logging_locally(self) -> None:
        for setting in ("log_statement", "log_min_duration_statement", "log_parameter_max_length"):
            assert f"set_config('{setting}'" in QUIET_LOGS
        assert QUIET_LOGS.count(", true)") == 3
