"""The document ``loom check --deploy --format json`` writes to stdout.

Its fields are a contract for the tools that read it: a change of shape
raises ``format_version``.
"""

from __future__ import annotations

from typing import Final

import msgspec

from loom.core.checks import CheckLevel, CheckResult, DeployReport, SkippedCheck, SkipReason
from loom.core.config.errors import ConfigError

FORMAT_VERSION: Final = 1


class SkippedPath(msgspec.Struct, frozen=True, kw_only=True):
    """A configuration path whose checks did not run, and why."""

    path: str
    reason: SkipReason

    @classmethod
    def from_skipped(cls, skipped: SkippedCheck) -> SkippedPath:
        """The entry of *skipped*."""
        return cls(path=skipped.path, reason=skipped.reason)


class ReportedResult(msgspec.Struct, frozen=True, kw_only=True):
    """A finding, with the level its id gives."""

    id: str
    level: CheckLevel
    message: str
    hint: str

    @classmethod
    def from_result(cls, result: CheckResult) -> ReportedResult:
        """The entry of *result*."""
        return cls(id=result.id, level=result.level, message=result.message, hint=result.hint)


class CheckReportDocument(msgspec.Struct, frozen=True, kw_only=True):
    """One run of the deploy checks, or the configuration error that stopped it.

    Attributes:
        format_version: Version of this shape.
        environment: The environment of the loaded configuration; ``None``
            when the configuration did not load.
        checked: Configuration paths whose checks ran.
        skipped: Configuration paths whose checks did not run.
        silenced: Ids listed under ``checks.silenced``.
        results: Every finding, in registration order of its check.
        errors: How many findings are errors.
        warnings: How many findings are warnings.
        config_error: The configuration error that stopped the run, as
            ``loom check`` prints it in text; the findings made before it
            are kept.
    """

    format_version: int
    environment: str | None
    checked: tuple[str, ...]
    skipped: tuple[SkippedPath, ...]
    silenced: tuple[str, ...]
    results: tuple[ReportedResult, ...]
    errors: int
    warnings: int
    config_error: str | None

    @classmethod
    def from_report(cls, report: DeployReport, environment: str | None) -> CheckReportDocument:
        """The document of a completed *report* for *environment*."""
        return cls(
            format_version=FORMAT_VERSION,
            environment=environment,
            checked=report.checked,
            skipped=tuple(SkippedPath.from_skipped(skipped) for skipped in report.skipped),
            silenced=report.silenced,
            results=tuple(ReportedResult.from_result(result) for result in report.results),
            errors=len(report.errors),
            warnings=len(report.warnings),
            config_error=None,
        )

    @classmethod
    def from_config_error(
        cls,
        error: ConfigError,
        environment: str | None = None,
        report: DeployReport | None = None,
    ) -> CheckReportDocument:
        """The document of a run *error* stopped, keeping the findings of *report*.

        Args:
            error: The configuration error, reported by its message.
            environment: The environment, when the configuration loaded.
            report: The checks that ran before *error*; none when the
                configuration did not load.
        """
        ran = DeployReport(results=(), silenced=()) if report is None else report
        document = cls.from_report(ran, environment)
        return msgspec.structs.replace(document, config_error=str(error))

    @property
    def is_failure(self) -> bool:
        """Whether the run found an error or a configuration error stopped it."""
        return self.errors > 0 or self.config_error is not None

    def to_json(self) -> str:
        """The document as indented JSON, its fields in declaration order."""
        return msgspec.json.format(msgspec.json.encode(self), indent=2).decode()
