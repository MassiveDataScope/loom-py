"""DeployCheckRun: ``loom check --deploy --format json`` over a project, in a new subprocess.

A subprocess per call imports the project's ``checks.modules`` afresh, so an
edit between two calls shows. Only the JSON document comes back: stderr,
where a traceback or a usage message goes, is never forwarded.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final, Literal, TypeAlias

import anyio
import msgspec
from anyio.abc import ByteReceiveStream, Process
from loom.cli.report import CheckReportDocument

CHECK_TIMEOUT: Final = 120.0
"""Seconds a run of the checks may take before its subprocess is killed."""

OUTPUT_LIMIT: Final = 1024 * 1024
"""The most bytes read from the stdout, and from the stderr, of a run."""

MAX_CONCURRENT_CHECKS: Final = 2
"""The most runs of the checks at once; further calls wait their turn."""

DEFAULT_CONFIG: Final = "config"
"""The configuration directory of the project checked when no path is given."""

_CHECK_COMMAND: Final = (
    sys.executable,
    "-P",
    "-m",
    "loom.cli",
    "check",
    "--deploy",
    "--format=json",
)
"""``-P`` keeps the project directory off ``sys.path``: its modules cannot shadow loom's."""

_CONFIG_DIR_VARIABLE: Final = "LOOM_CONFIG_DIR"
_USAGE_ERROR_STATUS: Final = 2
_REPORT_STATUSES: Final = frozenset({0, 1})

DeployCheckFailureKind: TypeAlias = Literal["usage_error", "unexpected_failure", "timeout"]


@dataclass(frozen=True, slots=True)
class DeployCheckFailure:
    """Why a run of the checks gave no report.

    Args:
        kind: ``usage_error`` for arguments refused before or by the command,
            ``unexpected_failure`` for a run that wrote no report, or more
            output than ``OUTPUT_LIMIT``, and ``timeout`` for one killed at
            its time limit.
        message: What to do about it, without the subprocess's own output.
    """

    kind: DeployCheckFailureKind
    message: str


@dataclass(slots=True)
class DeployCheckRun:
    """Runs the deploy checks of the project in *workdir*, as ``loom check`` would.

    Args:
        workdir: The project directory: the subprocess runs there, and every
            configuration path must exist inside it.
        timeout: Seconds a run may take before its subprocess is killed.
        concurrency: The most runs at once.
    """

    workdir: Path
    timeout: float = CHECK_TIMEOUT
    concurrency: int = MAX_CONCURRENT_CHECKS
    _turns: anyio.Semaphore = field(init=False, repr=False)

    def __post_init__(self) -> None:
        self._turns = anyio.Semaphore(self.concurrency)

    async def check(
        self,
        config_paths: Sequence[str],
        env: str | None = None,
        skip: Sequence[str] | None = None,
    ) -> CheckReportDocument | DeployCheckFailure:
        """The report of the deploy checks of *config_paths*, or why there is none.

        Cancelling the call kills the subprocess and every process it started.

        Args:
            config_paths: Configuration files or directories, relative to the
                workdir or absolute inside it; none checks ``DEFAULT_CONFIG``,
                whatever ``LOOM_CONFIG_DIR`` says.
            env: The environment picking the overlay.
            skip: Configuration paths whose checks to leave out.
        """
        if any("\0" in text for text in (*config_paths, env or "", *(skip or ()))):
            return DeployCheckFailure("usage_error", "an argument holds a null character")
        config = self._confine(config_paths or [DEFAULT_CONFIG])
        if isinstance(config, DeployCheckFailure):
            return config
        options = [
            *_build_options("--env", [env] if env else []),
            *_build_options("--skip", skip or ()),
        ]
        async with self._turns:
            finished = await self._run([*_CHECK_COMMAND, *options, *config])
        if isinstance(finished, DeployCheckFailure):
            return finished
        return finished.outcome()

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

    async def _run(self, command: list[str]) -> _FinishedRun | DeployCheckFailure:
        """Run *command* in its own process group, killed whole unless it finishes."""
        process = await anyio.open_process(
            command,
            cwd=self.workdir,
            env=_environment_without_config_dir(),
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )
        try:
            with anyio.fail_after(self.timeout):
                finished = await _collect(process)
        except TimeoutError:
            return DeployCheckFailure(
                "timeout", f"the deploy checks took more than {self.timeout:g} s and were stopped"
            )
        finally:
            if process.returncode is None:
                _kill_group(process.pid)
            with anyio.CancelScope(shield=True):
                await process.aclose()
        if finished is None:
            return DeployCheckFailure(
                "unexpected_failure",
                f"loom check wrote more than {OUTPUT_LIMIT} bytes and was stopped",
            )
        return finished


@dataclass(frozen=True, slots=True)
class _FinishedRun:
    """The exit status and stdout of a run that ended by itself."""

    status: int
    stdout: bytes

    def outcome(self) -> CheckReportDocument | DeployCheckFailure:
        """The report it wrote, or why it is not one."""
        if self.status == _USAGE_ERROR_STATUS:
            return DeployCheckFailure(
                "usage_error",
                "loom check refused the arguments: check the environment name and the --skip paths",
            )
        document = self._decode_report()
        if document is None:
            return DeployCheckFailure(
                "unexpected_failure",
                f"loom check exited with status {self.status} without a report; "
                "run 'loom check --deploy' in a terminal to see why",
            )
        return document

    def _decode_report(self) -> CheckReportDocument | None:
        """The report on stdout, which only statuses 0 and 1 carry, or ``None``."""
        if self.status not in _REPORT_STATUSES:
            return None
        try:
            return msgspec.json.decode(self.stdout, type=CheckReportDocument)
        except msgspec.DecodeError:
            return None


async def _collect(process: Process) -> _FinishedRun | None:
    """Read *process* to its end; ``None`` once stdout or stderr passes ``OUTPUT_LIMIT``."""
    assert process.stdout is not None and process.stderr is not None
    outputs: list[bytes | None] = [b"", b""]
    async with anyio.create_task_group() as group:

        async def read(index: int, stream: ByteReceiveStream) -> None:
            buffer = bytearray()
            async for chunk in stream:
                buffer += chunk
                if len(buffer) > OUTPUT_LIMIT:
                    outputs[index] = None
                    group.cancel_scope.cancel()
                    return
            outputs[index] = bytes(buffer)

        group.start_soon(read, 0, process.stdout)
        group.start_soon(read, 1, process.stderr)
    stdout, stderr = outputs
    if stdout is None or stderr is None:
        return None
    return _FinishedRun(await process.wait(), stdout)


def _kill_group(leader: int) -> None:
    """Kill the process group *leader* heads, whose members may have outlived it."""
    with suppress(ProcessLookupError):
        os.killpg(leader, signal.SIGKILL)


def _build_options(option: str, values: Sequence[str]) -> list[str]:
    """``option=value`` for each value, one token each, so no value reads as an option."""
    return [f"{option}={value}" for value in values]


def _environment_without_config_dir() -> dict[str, str]:
    """This process's environment, without the variable that moves the default configuration."""
    return {name: value for name, value in os.environ.items() if name != _CONFIG_DIR_VARIABLE}
