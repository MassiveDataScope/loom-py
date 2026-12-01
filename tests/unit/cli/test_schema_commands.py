"""``loom schema bootstrap``, ``verify`` and ``audit``: what they read before connecting.

The connected paths run against Postgres in ``tests/integration/rls``.
"""

from __future__ import annotations

import sys
from collections.abc import Iterator
from pathlib import Path

import pytest
import typer
import yaml
from typer.core import TyperGroup, TyperOption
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
def store_overlay(plain_config: Path) -> Path:
    """An overlay declaring the store; *plain_config* becomes a base that declares none."""
    document = yaml.safe_load(plain_config.read_text())
    overlay = plain_config.with_name("deploy.yaml")
    overlay.write_text(yaml.safe_dump({"stores": document["stores"]}))
    document["stores"] = {"default": {"backend": "none"}}
    plain_config.write_text(yaml.safe_dump(document))
    return overlay


@pytest.fixture(autouse=True)
def _login_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("LOOM_SUPERUSER_URL", "LOOM_VERIFY_URL", "LOOM_MIGRATOR_URL", "LOOM_CONFIG_DIR"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LOOM_DB_PASSWORD_NOTES_MIGRATOR", "m1grator")
    monkeypatch.setenv("LOOM_DB_PASSWORD_NOTES_RW", "s3cret")


class TestSchemaCommands:
    def test_bootstrap_names_the_missing_password_variable(
        self, guarded_config: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LOOM_SUPERUSER_URL", _URL)
        monkeypatch.delenv("LOOM_DB_PASSWORD_NOTES_RW")

        result = runner.invoke(app, ["schema", "bootstrap", "--config", str(guarded_config)])

        assert result.exit_code == 1
        assert "LOOM_DB_PASSWORD_NOTES_RW" in result.output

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

    @pytest.mark.parametrize(
        ("overlay_last", "exit_code"), [(True, 0), (False, 1)], ids=["overlay-last", "base-last"]
    )
    def test_repeated_config_files_merge_left_to_right(
        self,
        plain_config: Path,
        store_overlay: Path,
        monkeypatch: pytest.MonkeyPatch,
        overlay_last: bool,
        exit_code: int,
    ) -> None:
        monkeypatch.setenv("LOOM_SUPERUSER_URL", _URL)
        files = [plain_config, store_overlay] if overlay_last else [store_overlay, plain_config]

        result = runner.invoke(app, ["schema", "verify", *(f"--config={file}" for file in files)])

        assert result.exit_code == exit_code, result.output

    @pytest.mark.parametrize(
        ("command", "repeatable"),
        [
            (["init"], False),
            (["bootstrap"], True),
            (["verify"], True),
            (["audit", "drop-expired"], True),
            (["audit", "ensure-partitions"], True),
        ],
        ids=["init", "bootstrap", "verify", "drop-expired", "ensure-partitions"],
    )
    def test_config_repeats_on_every_command_but_init(
        self, command: list[str], repeatable: bool
    ) -> None:
        found = typer.main.get_command(app)
        for name in ["schema", *command]:
            assert isinstance(found, TyperGroup)
            found = found.commands[name]

        option = next(param for param in found.params if param.name == "config")

        assert isinstance(option, TyperOption)
        assert option.multiple is repeatable
