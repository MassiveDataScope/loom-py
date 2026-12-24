"""Checks of the ETL pipelines, for ``loom check`` only.

``loom.etl.E001`` compiles every pipeline ``app.packages`` discovers, as its
launch does, and reports each one that does not compile. ``loom.etl.W001``
warns when a configuration with a ``storage`` section discovers no pipeline, so
an unchecked project does not look like a clean one.

They open no connection. The values of ``FromConfig``, the agents of
``WithAgent`` and the tables of the catalog are validated at launch, where the
configuration resolves.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Final

from loom.core.checks import CheckSet, Finding
from loom.core.config.keys import ConfigSection
from loom.etl.compiler import ETLCompilationError, ETLCompiler
from loom.etl.pipeline import ETLPipeline

if TYPE_CHECKING:
    from loom.core.checks import CheckRun

BROKEN_PIPELINE_CHECK: Final = "loom.etl.E001"
"""Id of the check reporting the pipelines that do not compile."""

NO_PIPELINE_CHECK: Final = "loom.etl.W001"
"""Id of the check warning that no pipeline was discovered."""

_PACKAGES_KEY: Final = f"{ConfigSection.APP}.packages"


def _discovered_pipelines(run: CheckRun) -> tuple[object, ...]:
    """The discovered pipelines that declare processes; a shared base declares none."""
    return tuple(
        found
        for found in run.discovered.classes
        if issubclass(found, ETLPipeline) and found.processes
    )


CHECKS: Final = CheckSet(prepare=_discovered_pipelines)


@CHECKS.register_run_check(BROKEN_PIPELINE_CHECK)
def _broken_pipelines(run: CheckRun) -> Finding | None:
    """Return a finding naming every pipeline that does not compile, with its first error."""
    compiler = ETLCompiler()
    errors: list[str] = []
    pipeline: Any
    for pipeline in run.prepared_for(CHECKS):
        try:
            compiler.compile(pipeline)
        except ETLCompilationError as exc:
            errors.append(f"{pipeline.__name__}: {exc}")
    if not errors:
        return None
    return Finding(
        message=" | ".join(errors),
        hint="fix each declaration; the pipeline would be refused at launch.",
    )


@CHECKS.register_run_check(NO_PIPELINE_CHECK)
def _no_pipeline(run: CheckRun) -> Finding | None:
    """Return a finding when the scan of ``app.packages`` found no pipeline."""
    if run.prepared_for(CHECKS):
        return None
    return Finding(
        message=f"{ConfigSection.STORAGE} is declared but {_PACKAGES_KEY} finds no ETL pipeline, "
        "so none was checked.",
        hint=f"list the package that holds the pipelines under {_PACKAGES_KEY}, or silence the "
        "check when the project has none.",
    )


__all__ = ["BROKEN_PIPELINE_CHECK", "CHECKS", "NO_PIPELINE_CHECK"]
