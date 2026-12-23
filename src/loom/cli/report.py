"""The document ``loom check --deploy --format json`` writes to stdout.

Its fields are a contract for the tools that read it: a change of shape
raises ``format_version``.
"""

from __future__ import annotations

from typing import Final

import msgspec

from loom.core.checks import CheckLevel, CheckResult, DeployReport, SkippedCheck, SkipReason
from loom.core.environment import Environment
from loom.core.model import LoomFrozenStruct

FORMAT_VERSION: Final = 1


class SkippedPath(LoomFrozenStruct, frozen=True, kw_only=True):
    """A configuration path whose checks did not run, and why."""

    path: str
    reason: SkipReason

    @classmethod
    def from_skipped(cls, skipped: SkippedCheck) -> SkippedPath:
        """The entry of *skipped*."""
        return cls(path=skipped.path, reason=skipped.reason)


class ReportedResult(LoomFrozenStruct, frozen=True, kw_only=True):
    """A finding, with the level its id gives."""

    id: str
    level: CheckLevel
    message: str
    hint: str

    @classmethod
    def from_result(cls, result: CheckResult) -> ReportedResult:
        """The entry of *result*."""
        return cls(id=result.id, level=result.level, message=result.message, hint=result.hint)


class CheckReportDocument(LoomFrozenStruct, frozen=True, kw_only=True):
    """One run of the deploy checks, or the configuration error that stopped it.

    Attributes:
        format_version: Version of this shape.
        environment: The environment of the loaded configuration; ``None``
            when the configuration did not load.
        checked: Configuration paths whose checks ran.
        skipped: Configuration paths whose checks did not run.
        silenced: Ids listed under ``checks.silenced``.
        results: Every finding, in registration order of its check.
        jobs_without_service: The discovered jobs no declared service runs,
            sorted; empty when no service runs jobs.
        errors: How many findings are errors.
        warnings: How many findings are warnings.
        config_error: The configuration error that stopped the run, as
            ``loom check`` prints it in text; the findings made before it
            are kept.
    """

    format_version: int = FORMAT_VERSION
    environment: Environment | None = None
    checked: tuple[str, ...] = ()
    skipped: tuple[SkippedPath, ...] = ()
    silenced: tuple[str, ...] = ()
    results: tuple[ReportedResult, ...] = ()
    jobs_without_service: tuple[str, ...] = ()
    errors: int = 0
    warnings: int = 0
    config_error: str | None = None

    @classmethod
    def from_report(cls, report: DeployReport, environment: Environment) -> CheckReportDocument:
        """The document of a completed *report* for *environment*."""
        return cls(
            environment=environment,
            checked=report.checked,
            skipped=tuple(SkippedPath.from_skipped(skipped) for skipped in report.skipped),
            silenced=report.silenced,
            results=tuple(ReportedResult.from_result(result) for result in report.results),
            errors=len(report.errors),
            warnings=len(report.warnings),
        )

    @property
    def is_failure(self) -> bool:
        """Whether the run found an error or a configuration error stopped it."""
        return self.errors > 0 or self.config_error is not None

    def to_json(self) -> str:
        """The document as indented JSON, its fields in declaration order."""
        return msgspec.json.format(msgspec.json.encode(self), indent=2).decode()
