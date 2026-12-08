"""The composition loads no transport: Lambda and the worker import it without HTTP."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

_SRC = Path(__file__).resolve().parents[3] / "src"

# Not even the Celery job service: it is loaded only when ``celery`` is configured.
_FORBIDDEN = (
    "fastapi",
    "starlette",
    "mangum",
    "celery",
    "loom.rest",
    "loom.celery",
    "loom.serverless",
)

_SCRIPT = f"""
import json
import sys

import loom.composition

print(json.dumps(sorted(
    name for name in sys.modules
    if any(name == root or name.startswith(root + ".") for root in {_FORBIDDEN!r})
)))
"""


# The Celery job service loads ``celery`` itself, and creating a Celery app
# imports ``celery.signals``: neither is the worker. Its adapter, its
# bootstrap and the prefork pool are.
_WORKER = (
    "loom.celery.runtime",
    "loom.celery.bootstrap",
    "celery.concurrency.prefork",
    "fastapi",
    "starlette",
)

_OPEN_SCRIPT = """
import asyncio
import json
import sys
from pathlib import Path

sys.path.insert(0, sys.argv[1])

from loom.composition import Project, Recipe
from loom.core.discovery.base import AppComponents
from loom.core.stores.profile import WORKER_PROFILE


class Bare:
    def recipe(self, project):
        return Recipe(
            profile=WORKER_PROFILE,
            discovered=AppComponents(models=(), use_cases=()),
        )

    def mount(self, application):
        return application


async def main():
    application = Project.load(sys.argv[2], environment="test").compose(Bare())
    async with application.running():
        pass


asyncio.run(main())
# The Celery job service did load: the absences below are not a fallback to inline.
assert "loom.celery.service" in sys.modules, "the celery job service did not load"
print(json.dumps(sorted(name for name in json.loads(sys.argv[3]) if name in sys.modules)))
"""

_CONFIG = """
app:
  name: boundary
  code_path: .
stores:
  default:
    backend: none
celery:
  broker_url: "memory://"
  result_backend: "cache+memory://"
"""

_MANIFEST_SCRIPT = """
import sys

sys.path.insert(0, sys.argv[1])

class BlockFastAPI:
    def find_spec(self, fullname, path=None, target=None):
        if fullname == "fastapi" or fullname.startswith("fastapi."):
            raise AssertionError(f"Forbidden import: {fullname}")

sys.meta_path.insert(0, BlockFastAPI())

from loom.composition import Project
from loom.serverless.aws.lambda_.manifest import DeployManifest

project = Project.load(sys.argv[2], environment="test")
manifest = DeployManifest.from_project(project)
assert manifest.functions["public"].event["routes"] == [{"method": "GET", "path": "/ping/"}]
"""


class TestCompositionBoundary:
    def test_importing_the_composition_loads_no_transport(self) -> None:
        result = subprocess.run(
            # Not -I: it ignores PYTHONPATH, and the check must run against this tree.
            [sys.executable, "-s", "-c", _SCRIPT],
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, "PYTHONPATH": str(_SRC)},
        )

        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout.splitlines()[-1]) == []

    def test_composing_and_opening_with_celery_loads_no_worker(self, tmp_path: Path) -> None:
        config = tmp_path / "app.yaml"
        config.write_text(_CONFIG, encoding="utf-8")

        result = subprocess.run(
            [sys.executable, "-I", "-c", _OPEN_SCRIPT, str(_SRC), str(config), json.dumps(_WORKER)],
            capture_output=True,
            text=True,
            check=False,
            cwd=tmp_path,
        )

        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout.splitlines()[-1]) == []


class TestRestDiscoveryBoundary:
    def test_builds_an_http_manifest_with_fastapi_blocked(self, boundary_http_config: Path) -> None:
        result = subprocess.run(
            [sys.executable, "-I", "-c", _MANIFEST_SCRIPT, str(_SRC), str(boundary_http_config)],
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
            cwd=boundary_http_config.parent,
        )

        assert result.returncode == 0, result.stderr

    @pytest.mark.parametrize(
        "name",
        ("RestRoutes", "InterfaceSelector", "_INTERFACES_KEY", "_DISABLE_ROUTES_KEY"),
        ids=("routes", "selector", "interfaces-key", "disable-routes-key"),
    )
    def test_the_fastapi_module_does_not_export_discovery_names(self, name: str) -> None:
        from loom.rest.fastapi import runtime

        assert not hasattr(runtime, name)

    @pytest.mark.parametrize(
        ("rest", "message"),
        [
            pytest.param(
                {"interfaces": {"ping": "oops"}},
                "app.rest.interfaces.ping must be a mapping, got str: 'oops'.",
                id="interface-entry",
            ),
            pytest.param(
                {"disable_routes": ["oops"]},
                "app.rest.disable_routes must be a mapping, got str: 'oops'.",
                id="disable-entry",
            ),
        ],
    )
    @pytest.mark.parametrize("entry_point", ("fastapi", "manifest"))
    def test_malformed_route_entries_keep_their_diagnostic(
        self, boundary_http_config: Path, entry_point: str, rest: dict[str, Any], message: str
    ) -> None:
        from loom.composition import Project
        from loom.rest.config import RestInterfaceConfigError
        from loom.rest.fastapi.runtime import RestDeclaration
        from loom.serverless.aws.lambda_.manifest import DeployManifest

        config = yaml.safe_load(boundary_http_config.read_text(encoding="utf-8"))
        config["app"]["rest"] = rest
        boundary_http_config.write_text(yaml.safe_dump(config), encoding="utf-8")
        project = Project.load(str(boundary_http_config), environment="test")
        compose = {"fastapi": RestDeclaration.compose, "manifest": DeployManifest.from_project}

        with pytest.raises(RestInterfaceConfigError, match=f"^{re.escape(message)}$"):
            compose[entry_point](project)
