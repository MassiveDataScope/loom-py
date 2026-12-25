"""Checks of the ETL pipelines, which ``Project.check`` runs and start-up never imports.

``loom.etl.E001`` compiles every pipeline ``app.packages`` discovers, as its
launch does, and reports each one that does not compile. ``loom.etl.W001``
warns when a configuration with a ``storage`` section discovers no pipeline, so
an unchecked project does not look like a clean one.

They open no connection. The values of ``FromConfig`` and the agents of
``WithAgent`` are validated at launch, where the configuration resolves.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Final, cast

from loom.core.checks import CheckSet, Finding
from loom.core.config import ConfigError
from loom.core.config.keys import ConfigSection
from loom.etl.compiler import ETLCompilationError, ETLCompiler
from loom.etl.pipeline import ETLPipeline
from loom.etl.ports._engines import ETLEngines
from loom.etl.storage._routing import TableRouting

if TYPE_CHECKING:
    from loom.core.checks import CheckRun

BROKEN_PIPELINE_CHECK: Final = "loom.etl.E001"
"""Id of the check reporting the pipelines that do not compile."""

NO_PIPELINE_CHECK: Final = "loom.etl.W001"
"""Id of the check warning that no pipeline was discovered."""

_PACKAGES_KEY: Final = f"{ConfigSection.APP}.packages"
_ENGINE_KEY: Final = f"{ConfigSection.STORAGE}.engine"


def _discovered_pipelines(run: CheckRun) -> tuple[type[ETLPipeline[Any]], ...]:
    """The discovered pipelines, without the bases.

    A base declares no process and another discovered pipeline extends it.
    """
    found = [cls for cls in run.discovered.classes if issubclass(cls, ETLPipeline)]
    return tuple(
        cls
        for cls in found
        if cls.processes or not any(issubclass(other, cls) for other in found if other is not cls)
    )


CHECKS: Final = CheckSet(prepare=_discovered_pipelines)


@CHECKS.register_run_check(BROKEN_PIPELINE_CHECK)
def _broken_pipelines(run: CheckRun) -> Finding | None:
    """Return a finding naming every pipeline that does not compile, with its first error.

    The engine of ``storage.engine`` is loaded only when a table is routed to a store.
    """
    try:
        routing = TableRouting.from_config(run.config, run.installed)
        connectors = None
        if routing:
            engine = run.config.section_or_default(_ENGINE_KEY, str, "polars")
            connectors = ETLEngines(run.installed).load(engine).store_connectors
    except ConfigError as exc:
        return Finding(message=str(exc), hint="fix the route; the run would be refused at launch.")
    compiler = ETLCompiler(routing=routing, store_connectors=connectors)
    errors: list[str] = []
    for pipeline in cast("tuple[type[ETLPipeline[Any]], ...]", run.prepared_for(CHECKS)):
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
    """Return a finding when ``storage`` is declared and the scan found no pipeline."""
    if run.config.raw(ConfigSection.STORAGE) is None or run.prepared_for(CHECKS):
        return None
    return Finding(
        message=f"{ConfigSection.STORAGE} is declared but {_PACKAGES_KEY} finds no ETL pipeline, "
        "so none was checked.",
        hint=f"list the package that holds the pipelines under {_PACKAGES_KEY}, or silence the "
        "check when the project has none.",
    )


__all__ = ["BROKEN_PIPELINE_CHECK", "CHECKS", "NO_PIPELINE_CHECK"]
