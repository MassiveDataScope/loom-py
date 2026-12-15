"""Run the ``run:`` steps of one GitHub Actions job on this machine, in order.

It stands in for a runner when checking a workflow change before a push:

    uv run --project devtools python devtools/scripts/run_workflow_job.py \\
        .github/workflows/ci-pr.yml devtools --runner-temp /tmp/job \\
        --skip "Download the CodeGraph SQLite"

Each ``run:`` step runs with ``bash -e -o pipefail`` in its ``working-directory``
under the current one, with the step's ``env``, ``RUNNER_TEMP``, and the
variables earlier steps wrote to ``GITHUB_ENV``. A ``uses:`` step is reported and
skipped, so set up what it would have (tools on the ``PATH``, a downloaded
artifact under ``RUNNER_TEMP``) first. Expressions are not evaluated: ``--skip``
names a step whose ``if:`` would be false, and ``--env NAME=VALUE`` sets a
variable whose value in the job or step ``env`` is an expression. The first
failing step stops the run with its exit code.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml


@dataclass(frozen=True)
class WorkflowJob:
    """The steps of one job of a workflow file."""

    steps: list[dict[str, Any]]
    env: dict[str, Any]

    @classmethod
    def from_file(cls, workflow: Path, job: str) -> WorkflowJob:
        definition = yaml.safe_load(workflow.read_text(encoding="utf-8"))["jobs"][job]
        return cls(definition["steps"], definition.get("env", {}))

    def run(self, runner_temp: Path, env: dict[str, str], skipped: set[str]) -> int:
        """Runs the steps and returns the exit code of the first that fails, or 0."""
        runner_temp = runner_temp.resolve()
        runner_temp.mkdir(parents=True, exist_ok=True)
        github_env = runner_temp / "github_env"
        github_env.write_text("")
        job_env = {
            **os.environ,
            **_literal(self.env),
            **env,
            "RUNNER_TEMP": str(runner_temp),
            "GITHUB_ENV": str(github_env),
            "GITHUB_OUTPUT": str(runner_temp / "github_output"),
            "GITHUB_STEP_SUMMARY": str(runner_temp / "summary.md"),
        }
        for step in self.steps:
            name = str(step.get("name") or step.get("uses"))
            if "run" not in step or name in skipped:
                print(f"== skip {name}", flush=True)
                continue
            print(f"== run {name}", flush=True)
            done = subprocess.run(
                ["bash", "--noprofile", "--norc", "-e", "-o", "pipefail", "-c", step["run"]],
                cwd=Path(step.get("working-directory", ".")),
                env={**job_env, **_literal(step.get("env", {}))},
                check=False,
            )
            job_env.update(_assignments(github_env.read_text()))
            if done.returncode:
                print(f"!! {name} failed with {done.returncode}", flush=True)
                return done.returncode
        print("== job passed", flush=True)
        return 0


def _literal(env: dict[str, Any]) -> dict[str, str]:
    """The entries of a step's env that hold no expression; --env gives the others."""
    return {name: str(value) for name, value in env.items() if "${{" not in str(value)}


def _assignments(text: str) -> dict[str, str]:
    """The ``NAME=value`` lines of a GITHUB_ENV file."""
    return dict(line.split("=", 1) for line in text.splitlines() if "=" in line)


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the run: steps of one workflow job.")
    parser.add_argument("workflow", type=Path)
    parser.add_argument("job")
    parser.add_argument("--runner-temp", type=Path, required=True)
    parser.add_argument("--env", action="append", default=[], metavar="NAME=VALUE")
    parser.add_argument("--skip", action="append", default=[], metavar="STEP")
    arguments = parser.parse_args()
    job = WorkflowJob.from_file(arguments.workflow, arguments.job)
    env = dict(assignment.split("=", 1) for assignment in arguments.env)
    return job.run(arguments.runner_temp, env, set(arguments.skip))


if __name__ == "__main__":
    sys.exit(main())
