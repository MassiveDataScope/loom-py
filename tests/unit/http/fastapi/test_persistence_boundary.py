"""SC-001: ``create_app`` knows no store backend.

The source-level check reads ``auto.py`` as text so a backend import or a
name comparison cannot slip back in; the boot check runs in a clean
subprocess so modules imported by unrelated suites cannot mask a leak.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

import loom.http.fastapi.app as auto_module
from tests.helpers.composition import UUID4_ID_FIELD, ProjectFactory
from tests.helpers.imports import imported_modules
from tests.helpers.source_tree import SRC, parsed

_AUTO_PATH = Path(auto_module.__file__)
_AUTO_SOURCE = _AUTO_PATH.read_text(encoding="utf-8")
_PYTHONPATH = os.pathsep.join([str(SRC.parent), str(SRC.parents[1])])
_BACKEND_COMPARISON = re.compile(r"\bbackend\s*(==|!=)")

_NON_RELATIONAL_APP_SCRIPT = """
import sys
sys.modules["sqlalchemy"] = None

from loom.http.fastapi.app import create_app

app = create_app(sys.argv[1])
assert app is not None
"""


def _assert_boots_without_sqlalchemy(config_path: str, env: dict[str, str]) -> None:
    result = subprocess.run(
        [sys.executable, "-c", _NON_RELATIONAL_APP_SCRIPT, config_path],
        capture_output=True,
        text=True,
        check=False,
        env=env,
    )

    assert result.returncode == 0, f"create_app failed:\n{result.stderr}"


class TestAutoImportsNoRepositoryBackend:
    def test_auto_imports_no_repository_backend(self) -> None:
        modules = imported_modules(parsed(_AUTO_PATH), package=auto_module.__package__ or "")
        leaked = {m for m in modules if m.startswith("loom.stores")}

        assert leaked == set()

    def test_auto_compares_no_backend_name(self) -> None:
        assert _BACKEND_COMPARISON.search(_AUTO_SOURCE) is None


class TestAppBootsWithoutSqlalchemy:
    def test_dynamodb_app_boots_without_sqlalchemy(self, fixture_project: ProjectFactory) -> None:
        config_path = fixture_project(
            store={
                "backend": "dynamodb",
                "region": "eu-west-1",
                "table": "records",
                "url": "http://localhost:8000",
            },
            id_field=UUID4_ID_FIELD,
        )
        env = {
            **os.environ,
            "PYTHONPATH": _PYTHONPATH,
            "AWS_ACCESS_KEY_ID": "test",
            "AWS_SECRET_ACCESS_KEY": "test",
        }

        _assert_boots_without_sqlalchemy(config_path, env)

    def test_mongo_app_boots_without_sqlalchemy(self, fixture_project: ProjectFactory) -> None:
        config_path = fixture_project(
            store={"backend": "mongo", "url": "mongodb://localhost:27017", "database": "records"},
            id_field=UUID4_ID_FIELD,
        )
        env = {**os.environ, "PYTHONPATH": _PYTHONPATH}

        _assert_boots_without_sqlalchemy(config_path, env)
