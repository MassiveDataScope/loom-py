"""The FastAPI runtime and the agent publication keep the optional AI pillar unloaded."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

_SRC = Path(__file__).resolve().parents[4] / "src"


class TestAutoModuleBoundaries:
    def test_importing_the_runtime_loads_no_ai_pillar_and_no_a2a_server(self) -> None:
        script = (
            "import loom.http.fastapi.runtime\n"
            "import sys\n"
            "print(sorted(name for name in sys.modules "
            "if name.split('.')[0] == 'fasta2a' or name == 'loom.ai' "
            "or name.startswith('loom.ai.')))\n"
        )
        result = subprocess.run(  # noqa: S603
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, "PYTHONPATH": str(_SRC)},
        )

        assert (result.returncode, result.stdout.strip()) == (0, "[]"), result.stderr
