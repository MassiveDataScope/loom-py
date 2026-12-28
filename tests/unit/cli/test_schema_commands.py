"""``loom schema bootstrap``, ``upgrade``, ``verify`` and ``audit`` before connecting.

The connected paths run against Postgres in ``tests/integration/rls``.
"""

from __future__ import annotations

import secrets
import subprocess
import sys
from pathlib import Path

import pytest
from typer.testing import CliRunner

from loom.cli.app import app
from tests.unit.cli.conftest import SCHEMA_URL, SchemaConfigFile

runner = CliRunner()


@pytest.mark.usefixtures("schema_logins")
class TestSchemaCommands:
    def test_a_failing_bootstrap_process_prints_no_password(
        self, guarded_config: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        sentinel = "s3ntinel-" + secrets.token_hex(8)
        monkeypatch.setenv("LOOM_DB_PASSWORD_NOTES_RW", sentinel)
        monkeypatch.setenv("LOOM_SUPERUSER_URL", "postgresql+asyncpg://app@127.0.0.1:1/notes")
        command = ["schema", "bootstrap", "--config", str(guarded_config)]

        process = subprocess.run(  # noqa: S603
            [sys.executable, "-c", "from loom.cli import main; main()", *command],
            capture_output=True,
            text=True,
            timeout=120,
        )

        assert process.returncode == 1
        assert "OSError" in process.stderr or "ConnectionRefusedError" in process.stderr
        assert sentinel not in process.stdout + process.stderr

    @pytest.mark.parametrize("report_format", ["text", "json"])
    def test_upgrade_without_migration_trees_is_refused_before_connecting(
        self, plain_config: Path, monkeypatch: pytest.MonkeyPatch, report_format: str
    ) -> None:
        monkeypatch.setenv("LOOM_MIGRATOR_URL", SCHEMA_URL)
        command = ["schema", "upgrade", "--config", str(plain_config), "--format", report_format]

        result = runner.invoke(app, command)

        assert (result.exit_code, result.stdout, result.stderr) == (
            1,
            "",
            "stores.default.schema.migrations declares no tree to upgrade: list the store's "
            "Alembic trees there, one entry for a single tree\n",
        )

    def test_bootstrap_names_the_missing_password_variable(
        self, guarded_config: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LOOM_SUPERUSER_URL", SCHEMA_URL)
        monkeypatch.delenv("LOOM_DB_PASSWORD_NOTES_RW")

        result = runner.invoke(app, ["schema", "bootstrap", "--config", str(guarded_config)])

        assert result.exit_code == 1
        assert result.output == "set LOOM_DB_PASSWORD_NOTES_RW\n"

    def test_bootstrap_without_scoped_or_audited_tables_is_refused(
        self, plain_config: Path
    ) -> None:
        result = runner.invoke(app, ["schema", "bootstrap", "--config", str(plain_config)])

        assert result.exit_code == 1
        assert result.output == (
            "bootstraps need scoped or audited tables; stores.default declares none\n"
        )

    def test_bootstrap_of_a_store_without_roles_says_what_to_declare(
        self, roleless_config: Path
    ) -> None:
        result = runner.invoke(app, ["schema", "bootstrap", "--config", str(roleless_config)])

        assert (result.exit_code, result.output) == (
            1,
            "bootstraps need stores.default.schema.roles; declare it with schema.name, "
            "schema.database_users, schema.groups and schema.version_tables\n",
        )

    @pytest.mark.parametrize("command", ["bootstrap", "verify"])
    def test_an_undeclared_table_is_refused_before_any_login(
        self, unguarded_config: Path, command: str
    ) -> None:
        result = runner.invoke(app, ["schema", command, "--config", str(unguarded_config)])

        assert (result.exit_code, result.output) == (
            1,
            "stores.default: tables without __privileges__: shelves; declare __privileges__ "
            "on the model or its base class, {} for none\n",
        )

    @pytest.mark.usefixtures("notes_package", "shelves_package")
    def test_a_guarded_store_asks_no_table_for_privileges(
        self, schema_config: SchemaConfigFile
    ) -> None:
        path = schema_config("schema_cli_notes", "schema_cli_shelves")

        result = runner.invoke(app, ["schema", "bootstrap", "--config", str(path)])

        assert (result.exit_code, result.output) == (1, "set LOOM_SUPERUSER_URL\n")

    @pytest.mark.parametrize("report", ["text", "json"])
    def test_check_deploy_names_an_undeclared_table(
        self, unguarded_config: Path, report: str
    ) -> None:
        result = runner.invoke(
            app, ["check", "--deploy", "--format", report, str(unguarded_config)]
        )

        assert result.exit_code == 1
        assert "loom.schema.E001" in result.stdout
        assert "__privileges__: shelves." in result.stdout

    @pytest.mark.parametrize("command", ["bootstrap", "verify"], ids=["bootstrap", "verify"])
    def test_a_command_without_the_superuser_url_names_it(
        self, guarded_config: Path, command: str
    ) -> None:
        result = runner.invoke(app, ["schema", command, "--config", str(guarded_config)])

        assert result.exit_code == 1
        assert "set LOOM_SUPERUSER_URL" in result.output

    @pytest.mark.parametrize(
        ("command", "variable"),
        [
            (["bootstrap"], "LOOM_SUPERUSER_URL"),
            (["verify"], "LOOM_VERIFY_URL"),
            (["audit", "ensure-partitions"], "LOOM_MIGRATOR_URL"),
        ],
        ids=["bootstrap", "verify", "migrator"],
    )
    def test_a_login_url_the_section_does_not_fit_names_its_variable(
        self,
        guarded_config: Path,
        monkeypatch: pytest.MonkeyPatch,
        command: list[str],
        variable: str,
    ) -> None:
        monkeypatch.setenv(variable, "sqlite+aiosqlite://")

        result = runner.invoke(app, ["schema", *command, "--config", str(guarded_config)])

        assert result.exit_code == 1
        assert f"{variable}: connect_timeout applies" in result.output

    def test_verify_without_a_row_scoped_model_exits_zero(
        self, plain_config: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LOOM_SUPERUSER_URL", SCHEMA_URL)

        result = runner.invoke(app, ["schema", "verify", "--config", str(plain_config)])

        assert result.exit_code == 0, result.output

    @pytest.mark.parametrize("command", ["bootstrap", "verify"], ids=["bootstrap", "verify"])
    def test_without_config_the_default_directory_is_read(
        self, guarded_config: Path, monkeypatch: pytest.MonkeyPatch, command: str
    ) -> None:
        monkeypatch.setenv("LOOM_CONFIG_DIR", str(guarded_config.parent))

        result = runner.invoke(app, ["schema", command])

        assert result.exit_code == 1
        assert "set LOOM_SUPERUSER_URL" in result.output

    def test_repeated_config_files_merge_left_to_right(
        self, guarded_config: Path, store_overlay: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LOOM_SUPERUSER_URL", SCHEMA_URL)
        monkeypatch.delenv("LOOM_DB_PASSWORD_NOTES_RW")
        files = ["--config", str(guarded_config), "--config", str(store_overlay)]

        result = runner.invoke(app, ["schema", "bootstrap", *files])

        assert result.exit_code == 1
        assert result.output == "set LOOM_DB_PASSWORD_NOTES_RW\n"
