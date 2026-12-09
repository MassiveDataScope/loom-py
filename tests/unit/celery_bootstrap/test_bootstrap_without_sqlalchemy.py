"""Worker bootstrap without SQLAlchemy installed.

The startup check runs in a clean subprocess so that modules imported by
unrelated suites inside the pytest interpreter cannot mask a dependency leak.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

import loom.celery.bootstrap as boot
from loom.core.config import ConfigError
from loom.core.job.job import Job
from tests.helpers.package_writer import scanned_package

_SRC = Path(__file__).resolve().parents[3] / "src"

_CREATE_APP_SCRIPT = """
import sys
import types
sys.modules["sqlalchemy"] = None

from loom.celery.auto import create_app
from loom.core.job.job import Job


class PureJob(Job[int]):
    def execute(self, value: int = 0) -> int:
        return value * 2


package = types.ModuleType(__name__)
package.PureJob = PureJob
sys.modules["_pure_jobs"] = package
app = create_app(sys.argv[1], jobs=[PureJob])
assert any(name.endswith("PureJob") for name in app.tasks), sorted(app.tasks)
"""


class _PureJob(Job[int]):
    def execute(self, value: int = 0) -> int:
        return value * 2


def _run_in_clean_interpreter(script: str, *args: str) -> subprocess.CompletedProcess[str]:
    """Run ``script`` in a fresh interpreter that can see the repository ``src``."""
    env = {**os.environ, "PYTHONPATH": str(_SRC)}
    return subprocess.run(
        [sys.executable, "-c", script, *args],
        capture_output=True,
        text=True,
        check=False,
        env=env,
    )


def _write_worker_config(tmp_path: Path, package: str, extra: dict[str, Any] | None = None) -> Path:
    """Write a worker YAML config scanning *package*, with an in-memory broker, no database."""
    cfg: dict[str, Any] = {
        "app": {"name": "worker", "packages": [package]},
        "celery": {
            "broker_url": "memory://",
            "result_backend": "cache+memory://",
            "task_always_eager": True,
        },
        **(extra or {}),
    }
    config_path = tmp_path / "worker.yaml"
    config_path.write_text(yaml.dump(cfg))
    return config_path


class TestBootstrapWithoutSqlAlchemy:
    def test_create_app_without_database_section_starts_without_sqlalchemy(
        self, tmp_path: Path
    ) -> None:
        """A worker whose config has no ``database`` section boots with ``sqlalchemy`` hidden."""
        config_path = _write_worker_config(tmp_path, "_pure_jobs")

        result = _run_in_clean_interpreter(_CREATE_APP_SCRIPT, str(config_path))

        assert result.returncode == 0, f"create_app failed:\n{result.stderr}"

    def test_a_database_section_names_the_sqlalchemy_extra_when_missing(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A ``database`` section without the SQLAlchemy extra raises a hinting error."""
        monkeypatch.delitem(sys.modules, "loom.stores.sqlalchemy.plugin", raising=False)
        monkeypatch.setitem(sys.modules, "sqlalchemy", None)
        config_path = _write_worker_config(
            tmp_path,
            scanned_package(_PureJob),
            {
                "stores": {
                    "default": {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///test.db"}
                }
            },
        )

        with pytest.raises(ConfigError, match=r"loom-kernel\[sqlalchemy\]"):
            boot.bootstrap_worker(str(config_path), jobs=[_PureJob])
