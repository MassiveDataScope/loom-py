"""``loom schema bootstrap``, ``verify`` and ``audit``: what they read before connecting.

The connected paths run against Postgres in ``tests/integration/rls``.
"""

from __future__ import annotations

import secrets
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from loom.cli.app import app
from loom.stores.sqlalchemy.schema import reset_registry

runner = CliRunner()

_URL = "postgresql+asyncpg://app@db.invalid/notes"
_MODELS = """
from loom.core.model import BaseModel, ColumnField, RowScoped, ScopedField
from loom.core.model.types import Integer, String


class Note(BaseModel, RowScoped):
    __tablename__ = "notes"
    owner_id: str = ScopedField(String(36), primary_key=True, scope="owner")
    id: int = ColumnField(Integer, primary_key=True)
"""


def _write_config(directory: Path, packages: list[str]) -> Path:
    section = {
        "backend": "sqlalchemy",
        "url": _URL,
        "connect_timeout": 3,
        "schema": {
            "mode": "external",
            "name": "notes",
            "roles": {"owner": "notes_owner", "migrator": "notes_migrator"},
            "database_users": {"notes_rw": {"login": True, "access": "write"}},
            "scopes": {"owner": "identity.tenant"},
            "guard": "loom_guard_notes",
            "groups": {"readers": "notes_readers", "writers": "notes_writers"},
            "version_tables": {"structure": "alembic_version", "data": "alembic_version_data"},
        },
    }
    document = {
        "app": {"name": "notes", "code_path": str(directory), "packages": packages},
        "stores": {"default": section},
    }
    path = directory / "base.yaml"
    path.write_text(yaml.safe_dump(document))
    return path


@pytest.fixture
def guarded_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """A configuration declaring a row-scoped model, so the commands need a guard."""
    package = tmp_path / "schema_cli_notes"
    package.mkdir()
    (package / "__init__.py").write_text("")
    (package / "models.py").write_text(_MODELS)
    monkeypatch.setattr(sys, "path", list(sys.path))
    yield _write_config(tmp_path, ["schema_cli_notes"])
    reset_registry()


@pytest.fixture
def plain_config(tmp_path: Path) -> Path:
    """A configuration declaring no row-scoped model."""
    return _write_config(tmp_path, [])


@pytest.fixture
def store_overlay(guarded_config: Path) -> Path:
    """An overlay declaring the store; *guarded_config* becomes a base that declares none."""
    document = yaml.safe_load(guarded_config.read_text())
    overlay = guarded_config.with_name("deploy.yaml")
    overlay.write_text(yaml.safe_dump({"stores": document["stores"]}))
    document["stores"] = {"default": {"backend": "none"}}
    guarded_config.write_text(yaml.safe_dump(document))
    return overlay


@pytest.fixture(autouse=True)
def _login_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("LOOM_SUPERUSER_URL", "LOOM_VERIFY_URL", "LOOM_MIGRATOR_URL", "LOOM_CONFIG_DIR"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LOOM_DB_PASSWORD_NOTES_MIGRATOR", "m1grator")
    monkeypatch.setenv("LOOM_DB_PASSWORD_NOTES_RW", "s3cret")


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

    def test_bootstrap_names_the_missing_password_variable(
        self, guarded_config: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LOOM_SUPERUSER_URL", _URL)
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
        monkeypatch.setenv("LOOM_SUPERUSER_URL", _URL)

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
        monkeypatch.setenv("LOOM_SUPERUSER_URL", _URL)
        monkeypatch.delenv("LOOM_DB_PASSWORD_NOTES_RW")
        files = ["--config", str(guarded_config), "--config", str(store_overlay)]

        result = runner.invoke(app, ["schema", "bootstrap", *files])

        assert result.exit_code == 1
        assert result.output == "set LOOM_DB_PASSWORD_NOTES_RW\n"
