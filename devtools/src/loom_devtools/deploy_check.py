"""DeployCheckRun: ``loom check --deploy --format json`` over a project, in a new subprocess.

A subprocess per call imports the project's ``checks.modules`` afresh, so an
edit between two calls shows. Only the JSON document comes back: stderr,
where a traceback or a usage message goes, is never forwarded.
"""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Literal, TypeAlias

import anyio
import msgspec
from loom.cli.report import CheckReportDocument

CHECK_TIMEOUT: Final = 120.0
"""Seconds a run of the checks may take before its subprocess is killed."""

CONFIG_ERROR_LIMIT: Final = 2_000
"""The most characters of a configuration error a report carries."""

DEFAULT_CONFIG: Final = "config"
"""The configuration directory of the project checked when no path is given."""

_CHECK_COMMAND: Final = (sys.executable, "-m", "loom.cli", "check", "--deploy", "--format", "json")
_CONFIG_DIR_VARIABLE: Final = "LOOM_CONFIG_DIR"
_USAGE_ERROR_STATUS: Final = 2
_REPORT_STATUSES: Final = frozenset({0, 1})

DeployCheckFailureKind: TypeAlias = Literal["usage_error", "unexpected_failure", "timeout"]


@dataclass(frozen=True, slots=True)
class DeployCheckFailure:
    """Why a run of the checks gave no report.

    Args:
        kind: ``usage_error`` for arguments refused before or by the command,
            ``unexpected_failure`` for a run that wrote no report, and
            ``timeout`` for one killed at its time limit.
        message: What to do about it, without the subprocess's own output.
    """

    kind: DeployCheckFailureKind
    message: str


@dataclass(frozen=True, slots=True)
class DeployCheckRun:
    """Runs the deploy checks of the project in *workdir*, as ``loom check`` would.

    Args:
        workdir: The project directory: the subprocess runs there, and every
            configuration path must exist inside it.
        timeout: Seconds a run may take before its subprocess is killed.
    """

    workdir: Path
    timeout: float = CHECK_TIMEOUT

    async def check(
        self,
        config_paths: Sequence[str],
        env: str | None = None,
        skip: Sequence[str] | None = None,
    ) -> CheckReportDocument | DeployCheckFailure:
        """The report of the deploy checks of *config_paths*, or why there is none.

        Cancelling the call kills the subprocess.

        Args:
            config_paths: Configuration files or directories, relative to the
                workdir or absolute inside it; none checks ``DEFAULT_CONFIG``,
                whatever ``LOOM_CONFIG_DIR`` says.
            env: The environment picking the overlay.
            skip: Configuration paths whose checks to leave out.
        """
        config = self._confine(config_paths or [DEFAULT_CONFIG])
        if isinstance(config, DeployCheckFailure):
            return config
        options = [
            *_build_options("--env", [env] if env else []),
            *_build_options("--skip", skip or ()),
        ]
        try:
            with anyio.fail_after(self.timeout):
                completed = await anyio.run_process(
                    [*_CHECK_COMMAND, *options, *config],
                    cwd=self.workdir,
                    env=_environment_without_config_dir(),
                    check=False,
                    stdin=subprocess.DEVNULL,
                )
        except TimeoutError:
            return DeployCheckFailure(
                "timeout", f"the deploy checks took more than {self.timeout:g} s and were stopped"
            )
        return _outcome_of(completed)

    def _confine(self, paths: Sequence[str]) -> list[str] | DeployCheckFailure:
        """*paths* made absolute, so none reads as an option, if each exists in the workdir."""
        workdir = self.workdir.resolve()
        resolved: list[str] = []
        for path in paths:
            candidate = (workdir / path).resolve()
            if not candidate.is_relative_to(workdir):
                return DeployCheckFailure(
                    "usage_error", f"{path} is outside the working directory {workdir}"
                )
            if not candidate.exists():
                return DeployCheckFailure(
                    "usage_error",
                    f"{path} does not exist in the working directory {workdir}; "
                    "pass the configuration files or directories in config_paths",
                )
            resolved.append(str(candidate))
        return resolved


def _build_options(option: str, values: Sequence[str]) -> list[str]:
    return [part for value in values for part in (option, value)]


def _environment_without_config_dir() -> dict[str, str]:
    """This process's environment, without the variable that moves the default configuration."""
    return {name: value for name, value in os.environ.items() if name != _CONFIG_DIR_VARIABLE}


def _outcome_of(
    completed: subprocess.CompletedProcess[bytes],
) -> CheckReportDocument | DeployCheckFailure:
    if completed.returncode == _USAGE_ERROR_STATUS:
        return DeployCheckFailure(
            "usage_error",
            "loom check refused the arguments: check the environment name and the --skip paths",
        )
    document = _decode_report(completed)
    if document is None:
        return DeployCheckFailure(
            "unexpected_failure",
            f"loom check exited with status {completed.returncode} without a report; "
            "run 'loom check --deploy' in a terminal to see why",
        )
    if document.config_error is None:
        return document
    return msgspec.structs.replace(
        document, config_error=document.config_error[:CONFIG_ERROR_LIMIT]
    )


def _decode_report(completed: subprocess.CompletedProcess[bytes]) -> CheckReportDocument | None:
    """The report on stdout, which only statuses 0 and 1 carry, or ``None``."""
    if completed.returncode not in _REPORT_STATUSES:
        return None
    try:
        return msgspec.json.decode(completed.stdout, type=CheckReportDocument)
    except msgspec.DecodeError:
        return None
