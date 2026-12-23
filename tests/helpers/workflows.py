"""The repository's GitHub workflows, read and run by step, and the doubles their steps need."""

from __future__ import annotations

import os
import re
import subprocess
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import yaml

ROOT = Path(__file__).parents[2]
WORKFLOWS = ROOT / ".github" / "workflows"

_NEED = re.compile(r"needs\.([\w-]+)\.([\w.-]+)")


@dataclass(frozen=True)
class Workflow:
    """A workflow file of ``.github/workflows``."""

    name: str

    @property
    def document(self) -> dict[str, Any]:
        text = (WORKFLOWS / self.name).read_text(encoding="utf-8")
        return cast(dict[str, Any], yaml.safe_load(text))

    @property
    def triggers(self) -> dict[str, Any]:
        """The ``on`` key, which YAML 1.1 reads as ``True``."""
        document = cast(dict[Any, Any], self.document)
        return cast(dict[str, Any], document.get("on", document.get(True)))

    def job(self, job: str) -> dict[str, Any]:
        return cast(dict[str, Any], self.document["jobs"][job])

    def needs(self, job: str) -> list[str]:
        needs = self.job(job).get("needs", [])
        return [needs] if isinstance(needs, str) else needs

    def all_needs(self, job: str) -> set[str]:
        """The jobs *job* waits for, directly or through another."""
        direct = self.needs(job)
        return set(direct).union(*(self.all_needs(need) for need in direct))

    def allows(self, job: str, needs: Mapping[str, str]) -> bool:
        """Whether GitHub starts *job* in a run that was not cancelled.

        An ``if`` without ``cancelled()`` also needs every job it waits for to
        have succeeded, as GitHub adds ``success()`` to it.

        Args:
            job: A job whose ``if`` only compares strings.
            needs: ``<job>.result`` and ``<job>.outputs.<name>`` to value; one
                that is missing is empty, and a result ``success``.
        """
        condition = self.job(job)["if"].removeprefix("${{").removesuffix("}}").strip()
        results = {needs.get(f"{need}.result", "success") for need in self.needs(job)}
        if "cancelled()" not in condition and results != {"success"}:
            return False
        condition = condition.replace("!cancelled()", "True")
        condition = condition.replace("&&", " and ").replace("||", " or ")
        condition = _NEED.sub(lambda need: repr(needs.get(f"{need[1]}.{need[2]}", "")), condition)
        return bool(eval(condition, {"__builtins__": {}}))

    def steps(self, job: str) -> list[dict[str, Any]]:
        return cast(list[dict[str, Any]], self.job(job)["steps"])

    def step(self, job: str, step_id: str) -> dict[str, Any]:
        return next(step for step in self.steps(job) if step.get("id") == step_id)

    def step_using(self, job: str, action: str) -> dict[str, Any]:
        return next(s for s in self.steps(job) if str(s.get("uses", "")).startswith(action))

    def run_step(
        self, job: str, step_id: str, env: dict[str, str], tmp_path: Path, *, cwd: Path = ROOT
    ) -> tuple[bool, str]:
        """Runs a step's own script, as the runner would, and returns (passed, output)."""
        step = self.step(job, step_id)
        output = tmp_path / "github_output"
        run = subprocess.run(
            ["bash", "-e", "-c", step["run"]],
            env={**os.environ, **step.get("env", {}), **env, "GITHUB_OUTPUT": str(output)},
            cwd=cwd,
            capture_output=True,
            text=True,
            check=False,
        )
        written = output.read_text(encoding="utf-8") if output.exists() else ""
        return run.returncode == 0, run.stdout + written


@dataclass(frozen=True)
class GitRepository:
    """A throwaway repository a step's script runs in."""

    path: Path

    @classmethod
    def create(cls, path: Path) -> GitRepository:
        path.mkdir()
        repository = cls(path)
        repository.git("init", "-q", "-b", "master")
        return repository

    def git(self, *args: str) -> None:
        subprocess.run(["git", *args], cwd=self.path, check=True, capture_output=True)

    def commit(self, *tags: str, files: dict[str, str] | None = None) -> None:
        for name, text in (files or {}).items():
            (self.path / name).write_text(text)
            self.git("add", name)
        self.git(
            "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "c"
        )
        for tag in tags:
            self.git("tag", "-f", tag)


@dataclass(frozen=True)
class FakePyPI:
    """A ``curl`` that gives one answer, or fails with the status ``fail``."""

    path: Path

    @classmethod
    def create(cls, path: Path, status: str, body: str) -> FakePyPI:
        path.mkdir()
        pypi = cls(path)
        (path / "answer.json").write_text(body)
        curl = path / "curl"
        curl.write_text(
            "#!/bin/sh\n"
            f'echo "$@" > "{pypi.asked}"\n'
            f'[ "{status}" = fail ] && exit 7\n'
            'while [ "$#" -gt 0 ]; do\n'
            f'  [ "$1" = -o ] && cp "{path / "answer.json"}" "$2"\n'
            "  shift\n"
            "done\n"
            f"printf %s {status}\n"
        )
        curl.chmod(0o755)
        return pypi

    @property
    def asked(self) -> Path:
        return self.path / "asked"

    @property
    def asked_urls(self) -> list[str]:
        """The URL of the last request, or nothing when there was none."""
        return self.asked.read_text().split()[-1:] if self.asked.exists() else []

    @property
    def env(self) -> dict[str, str]:
        return {"RUNNER_TEMP": str(self.path), "PATH": f"{self.path}:{os.environ['PATH']}"}
