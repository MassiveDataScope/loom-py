"""``create_app`` without a ``celery`` section never imports the Celery support."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from tests.helpers.composition import ProjectFactory

_REPO_ROOT = Path(__file__).resolve().parents[4]

_CHILD = """
import sys
import warnings

from loom.http.fastapi.app import create_app

with warnings.catch_warnings(record=True) as caught:
    warnings.simplefilter("always")
    create_app(sys.argv[1])

leaked = sorted(name for name in sys.modules if name == "celery" or name.startswith("loom.celery"))
assert not leaked, leaked
assert any("Celery config section is missing" in str(w.message) for w in caught), caught
"""


class TestCeleryStaysUnimported:
    def test_create_app_without_a_celery_section_leaves_celery_unimported(
        self, fixture_project: ProjectFactory
    ) -> None:
        config_path = fixture_project()
        project = Path(config_path).parent
        env = {
            **os.environ,
            "LOOM_ENV": "development",
            "PYTHONPATH": os.pathsep.join([str(project), str(_REPO_ROOT)]),
        }

        result = subprocess.run(
            [sys.executable, "-c", _CHILD, config_path],
            cwd=project,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )

        assert result.returncode == 0, result.stderr
