"""scripts/run_workflow_job.py: the run: steps of a job, run here as a runner would."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

SCRIPT = Path(__file__).parents[1] / "scripts" / "run_workflow_job.py"

WORKFLOW = """
jobs:
  job:
    steps:
      - uses: actions/checkout@0000000000000000000000000000000000000000
      - name: Export
        run: echo "FROM_STEP=$GIVEN" >> "$GITHUB_ENV"
      - name: Read
        working-directory: sub
        env:
          STEP_ONLY: here
        run: echo "$FROM_STEP $STEP_ONLY $(basename "$PWD")" > "$RUNNER_TEMP/read.txt"
      - name: Left out
        run: exit 7
      - name: Fails
        run: exit 3
      - name: Never reached
        run: touch "$RUNNER_TEMP/reached"
"""


def _run(tmp_path: Path, *args: str) -> subprocess.CompletedProcess[str]:
    (tmp_path / "workflow.yml").write_text(WORKFLOW)
    (tmp_path / "sub").mkdir(exist_ok=True)
    return subprocess.run(
        [sys.executable, str(SCRIPT), "workflow.yml", "job", "--runner-temp", "temp", *args],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )


def test_steps_share_github_env_and_stop_at_the_first_failure(tmp_path: Path) -> None:
    done = _run(tmp_path, "--env", "GIVEN=value", "--skip", "Left out")

    assert done.returncode == 3, done.stderr
    assert (tmp_path / "temp" / "read.txt").read_text() == "value here sub\n"
    assert not (tmp_path / "temp" / "reached").exists()
    assert "== skip actions/checkout@" in done.stdout
    assert "== skip Left out" in done.stdout


def test_an_expression_in_env_takes_the_given_value(tmp_path: Path) -> None:
    """Even one spanning lines, as a job output of sha256sum lines does."""
    (tmp_path / "lines.yml").write_text(
        "jobs:\n  job:\n    steps:\n"
        '      - run: printf "%s\\n" "$GIVEN" > "$RUNNER_TEMP/given.txt"\n'
        "        env:\n"
        "          GIVEN: ${{ needs.build.outputs.sha256sums }}\n"
    )

    done = subprocess.run(
        [sys.executable, str(SCRIPT), "lines.yml", "job", "--runner-temp", "temp"]
        + ["--env", "GIVEN=two\nlines"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )

    assert done.returncode == 0, done.stderr
    assert (tmp_path / "temp" / "given.txt").read_text() == "two\nlines\n"


def test_a_step_not_skipped_runs(tmp_path: Path) -> None:
    done = _run(tmp_path, "--env", "GIVEN=value")

    assert done.returncode == 7
