"""DevtoolsTools: the eight MCP tools of loom-devtools, one method each.

The output models are the tools' contract: their names, fields and the JSON
schemas they produce are stable, and changing them is a breaking change.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Annotated, Final, Literal, TypeAlias

from loom.cli.report import CheckReportDocument
from packaging.version import InvalidVersion, Version
from pydantic import BaseModel, ConfigDict, Field

from loom_devtools.deploy_check import DeployCheckFailureKind, DeployCheckRun
from loom_devtools.index.reader import MAX_LIMIT, DevtoolsIndex
from loom_devtools.installation import LoomInstallation

UPGRADE_NOTES_CHARACTERS: Final = 60_000
"""The most characters a page of upgrade notes carries without being marked truncated.

Counted as the sum of the JSON lengths of the page's changes, as they are returned.
"""

CONFIG_ERROR_LIMIT: Final = 2_000
"""The most characters of a configuration error a check report carries."""

FINDING_TEXT_LIMIT: Final = 1_000
"""The most characters of the message, and of the hint, of a reported finding."""

REPORTED_RESULTS_LIMIT: Final = 200
"""The most findings a check report lists; its counts still count them all."""

FailureKind: TypeAlias = Literal["not_found", "invalid_version", DeployCheckFailureKind]
"""What a tool can fail with: its own kinds, then those of ``DeployCheckRun``."""
SearchLimit: TypeAlias = Annotated[int, Field(ge=1, le=MAX_LIMIT, description="Most matches.")]


class _Output(BaseModel):
    model_config = ConfigDict(frozen=True, from_attributes=True)


class Failure(_Output):
    """Why a tool has no answer, and what to do about it."""

    kind: FailureKind
    message: str


class InstallationInfo(_Output):
    """The loom-kernel installation and the index the tools answer from."""

    loom_version: str
    devtools_version: str
    index_loom_version: str
    version_mismatch: bool
    python_version: str
    installed_extras: list[str]
    missing_extras: list[str]
    has_fts5: bool


class CheckSkip(_Output):
    """A configuration path whose checks did not run, and why."""

    path: str
    reason: str


class CheckFinding(_Output):
    """A finding of a deploy check."""

    id: str
    level: Literal["error", "warning"]
    message: str
    hint: str


class CheckReport(_Output):
    """The JSON report of ``loom check --deploy``."""

    format_version: int
    environment: str | None
    checked: list[str]
    skipped: list[CheckSkip]
    silenced: list[str]
    results: list[CheckFinding]
    jobs_without_service: list[str]
    errors: int
    warnings: int
    config_error: str | None
    truncated: bool

    @classmethod
    def from_document(cls, document: CheckReportDocument) -> CheckReport:
        """The report of *document*, its texts and findings cut to what an agent reads.

        ``truncated`` says whether a finding, a text or the configuration
        error was cut; ``errors`` and ``warnings`` count every finding.
        """
        listed = document.results[:REPORTED_RESULTS_LIMIT]
        config_error = document.config_error or ""
        return cls(
            format_version=document.format_version,
            environment=document.environment,
            checked=list(document.checked),
            skipped=[CheckSkip.model_validate(skipped) for skipped in document.skipped],
            silenced=list(document.silenced),
            results=[
                CheckFinding.model_validate(result).model_copy(
                    update={
                        "message": result.message[:FINDING_TEXT_LIMIT],
                        "hint": result.hint[:FINDING_TEXT_LIMIT],
                    }
                )
                for result in listed
            ],
            jobs_without_service=list(document.jobs_without_service),
            errors=document.errors,
            warnings=document.warnings,
            config_error=config_error[:CONFIG_ERROR_LIMIT] or None,
            truncated=len(listed) < len(document.results)
            or len(config_error) > CONFIG_ERROR_LIMIT
            or any(
                max(len(result.message), len(result.hint)) > FINDING_TEXT_LIMIT for result in listed
            ),
        )


class CheckOutcome(_Output):
    """The report of the deploy checks, or why there is none."""

    report: CheckReport | None
    error: Failure | None


class SectionLink(_Output):
    """A documentation section to read with ``docs_get``."""

    slug: str
    heading: str


class DocumentationSection(_Output):
    """A documentation section, whole, with links to the sections right under it."""

    slug: str
    page_title: str
    heading: str
    body: str
    subsections: list[SectionLink]


class CheckDescription(_Output):
    """A deploy check of the catalogue."""

    id: str
    level: str
    area: str
    module: str
    summary: str | None
    area_summary: str | None
    docs: DocumentationSection | None


class CheckExplanation(_Output):
    """A deploy check, or not_found."""

    version_mismatch: bool
    check: CheckDescription | None
    error: Failure | None


class DocumentationMatch(_Output):
    """A documentation section a search found, with an excerpt around the match."""

    slug: str
    page_title: str
    heading: str
    excerpt: str


class DocsSearchResult(_Output):
    """Documentation sections matching a query, best first."""

    version_mismatch: bool
    matches: list[DocumentationMatch]


class DocsSectionResult(_Output):
    """A documentation section, or not_found."""

    version_mismatch: bool
    section: DocumentationSection | None
    error: Failure | None


class UpgradeChange(_Output):
    """A breaking or behaviour change of one loom-kernel version, with its migrations."""

    version: str
    kind: str
    area: str | None
    summary: str
    migrations: list[str]

    @property
    def characters(self) -> int:
        """The length of its JSON, what ``UPGRADE_NOTES_CHARACTERS`` counts."""
        return len(self.model_dump_json())

    @classmethod
    def page_of(cls, changes: list[UpgradeChange]) -> list[UpgradeChange]:
        """The first *changes* whose JSON fits ``UPGRADE_NOTES_CHARACTERS``; at least one, whole."""
        page: list[UpgradeChange] = []
        used = 0
        for change in changes:
            used += change.characters
            if page and used > UPGRADE_NOTES_CHARACTERS:
                break
            page.append(change)
        return page


class UpgradeNotes(_Output):
    """One page of the changes between two loom-kernel versions, oldest first.

    ``guides`` are the migration guides of the upgrade, the same on every page.
    """

    version_mismatch: bool
    from_version: str
    to_version: str
    guides: list[SectionLink]
    changes: list[UpgradeChange]
    total: int
    next_offset: int | None
    truncated: bool
    error: Failure | None


class ApiMatch(_Output):
    """A public symbol a search found."""

    name: str
    kind: str
    module: str
    signature: str
    summary: str | None
    requires_extra: str | None


class ApiSearchResult(_Output):
    """Public symbols matching a query, best first."""

    version_mismatch: bool
    matches: list[ApiMatch]


class ApiRelations(_Output):
    """The symbols at the other end of one kind of relation."""

    kind: str
    names: list[str]
    total: int


class ApiSymbol(_Output):
    """A public symbol, whole, with what it extends, instantiates and calls and the reverse."""

    name: str
    names: list[str]
    defined_in: str
    kind: str
    module: str
    signature: str
    docstring: str | None
    requires_extra: str | None
    outgoing: list[ApiRelations]
    incoming: list[ApiRelations]


class ApiSymbolResult(_Output):
    """A public symbol, or not_found."""

    version_mismatch: bool
    symbol: ApiSymbol | None
    error: Failure | None


@dataclass(frozen=True, slots=True)
class DevtoolsTools:
    """The MCP tools, over one index, one installation and one project directory.

    Args:
        index: The index of the loom-kernel version the tools describe.
        installation: The loom-kernel installed next to loom-devtools.
        deploy_check: Runs ``loom check`` over the project.
    """

    index: DevtoolsIndex
    installation: LoomInstallation
    deploy_check: DeployCheckRun

    def info(self) -> InstallationInfo:
        """Versions of loom-kernel, loom-devtools, the index and Python, and the extras."""
        installation = self.installation
        return InstallationInfo(
            loom_version=installation.loom_version,
            devtools_version=installation.devtools_version,
            index_loom_version=self.index.loom_version,
            version_mismatch=self._has_version_mismatch,
            python_version=installation.python_version,
            installed_extras=list(installation.installed_extras),
            missing_extras=list(installation.missing_extras),
            has_fts5=installation.has_fts5,
        )

    async def check(
        self,
        config_paths: Annotated[
            list[str] | None,
            Field(description="Config files or directories inside the project; none: default."),
        ] = None,
        env: Annotated[str | None, Field(description="Environment picking the overlay.")] = None,
        skip: Annotated[
            list[str] | None, Field(description="Config paths whose checks to leave out.")
        ] = None,
    ) -> CheckOutcome:
        """Run ``loom check --deploy`` over the project and return its findings."""
        outcome = await self.deploy_check.check(config_paths or [], env, skip)
        if isinstance(outcome, CheckReportDocument):
            return CheckOutcome(report=CheckReport.from_document(outcome), error=None)
        return CheckOutcome(report=None, error=Failure.model_validate(outcome))

    def explain_check(
        self, check_id: Annotated[str, Field(description="A check id, e.g. loom.rest.E001.")]
    ) -> CheckExplanation:
        """Level, area, description and documentation of a deploy check."""
        entry = self.index.check_entry(check_id)
        if entry is None:
            return CheckExplanation(
                version_mismatch=self._has_version_mismatch,
                check=None,
                error=self._describe_not_found(
                    f"deploy check {check_id}", "ids look like loom.rest.E001"
                ),
            )
        return CheckExplanation(
            version_mismatch=self._has_version_mismatch,
            check=CheckDescription.model_validate(entry),
            error=None,
        )

    def docs_search(
        self,
        query: Annotated[str, Field(description="Words to search for.")],
        limit: SearchLimit = 5,
    ) -> DocsSearchResult:
        """Search the loom-kernel documentation of the indexed version."""
        matches = self.index.search_docs(query, limit)
        return DocsSearchResult(
            version_mismatch=self._has_version_mismatch,
            matches=[DocumentationMatch.model_validate(match) for match in matches],
        )

    def docs_get(
        self,
        slug: Annotated[
            str, Field(description="A slug of docs_search, of guides or of subsections.")
        ],
    ) -> DocsSectionResult:
        """A documentation section, whole, with the slugs of the sections right under it."""
        section = self.index.section(slug)
        if section is None:
            return DocsSectionResult(
                version_mismatch=self._has_version_mismatch,
                section=None,
                error=self._describe_not_found(
                    f"documentation section {slug}", "find its slug with docs_search"
                ),
            )
        return DocsSectionResult(
            version_mismatch=self._has_version_mismatch,
            section=DocumentationSection.model_validate(section),
            error=None,
        )

    def upgrade_notes(
        self,
        from_version: Annotated[str, Field(description="The version upgraded from, e.g. 11.1.0.")],
        to_version: Annotated[
            str | None, Field(description="The version upgraded to; none: the indexed one.")
        ] = None,
        offset: Annotated[int, Field(ge=0, description="Changes to skip, from next_offset.")] = 0,
        limit: Annotated[int, Field(ge=1, le=MAX_LIMIT, description="Most changes.")] = 20,
    ) -> UpgradeNotes:
        """Changes after one version, paged, and the migration guides to read with docs_get."""
        up_to = to_version or self.index.loom_version
        try:
            changes = self.index.changes_between(from_version, up_to)
            guides = self.index.migration_guides_between(from_version, up_to)
        except InvalidVersion as exc:
            return self._without_notes(from_version, up_to, f"{exc}; use a version like 11.1.0")
        if Version(up_to) < Version(from_version):
            return self._without_notes(
                from_version, up_to, f"{up_to} is older than {from_version}, the version it is from"
            )
        indexed = Version(self.index.loom_version)
        if Version(up_to) > max(indexed, Version(indexed.base_version)):
            return self._without_notes(
                from_version,
                up_to,
                f"the index ends at {indexed}; install loom-devtools {up_to} to read its notes",
            )
        window = changes[offset : offset + limit]
        page = UpgradeChange.page_of([UpgradeChange.model_validate(change) for change in window])
        end = offset + len(page)
        return UpgradeNotes(
            version_mismatch=self._has_version_mismatch,
            from_version=from_version,
            to_version=up_to,
            guides=[SectionLink.model_validate(guide) for guide in guides],
            changes=page,
            total=len(changes),
            next_offset=end if end < len(changes) else None,
            truncated=len(page) < len(window)
            or sum(change.characters for change in page) > UPGRADE_NOTES_CHARACTERS,
            error=None,
        )

    def api_search(
        self,
        query: Annotated[str, Field(description="A symbol name or words of its docstring.")],
        limit: SearchLimit = 10,
    ) -> ApiSearchResult:
        """Search the public symbols of loom-kernel by name or text."""
        matches = self.index.search_symbols(query, limit)
        return ApiSearchResult(
            version_mismatch=self._has_version_mismatch,
            matches=[ApiMatch.model_validate(match) for match in matches],
        )

    def api_get(
        self,
        name: Annotated[
            str, Field(description="A public qualified name, e.g. loom.core.use_case.UseCase.")
        ],
    ) -> ApiSymbolResult:
        """Signature, docstring, module, required extra and relations of a public symbol."""
        definition = self.index.symbol(name)
        if definition is None:
            return ApiSymbolResult(
                version_mismatch=self._has_version_mismatch,
                symbol=None,
                error=self._describe_not_found(
                    f"public symbol {name}", "find its name with api_search"
                ),
            )
        return ApiSymbolResult(
            version_mismatch=self._has_version_mismatch,
            symbol=ApiSymbol.model_validate(definition),
            error=None,
        )

    @property
    def _has_version_mismatch(self) -> bool:
        return self.installation.has_version_mismatch(self.index.loom_version)

    def _without_notes(self, from_version: str, to_version: str, reason: str) -> UpgradeNotes:
        return UpgradeNotes(
            version_mismatch=self._has_version_mismatch,
            from_version=from_version,
            to_version=to_version,
            guides=[],
            changes=[],
            total=0,
            next_offset=None,
            truncated=False,
            error=Failure(kind="invalid_version", message=reason),
        )

    def _describe_not_found(self, missing: str, hint: str) -> Failure:
        return Failure(
            kind="not_found",
            message=f"no {missing} in the loom-kernel {self.index.loom_version} index; {hint}",
        )
