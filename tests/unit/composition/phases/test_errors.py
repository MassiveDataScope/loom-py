"""The start-up error contract (plan 3.4): what reaches the caller wrapped, and what as is.

``BootstrapError`` wraps, cause chained, a failing caller module, override,
repository or cache module, a use case's compilation, a structural refusal
of the dependency graph and the ``validate()`` seal runs; a
``BootstrapError`` subclass passes through. Everything else keeps
its own type. The recordings of ``snapshots/refusals`` hold what each path
raises (one per refusal, and one per declared variant), and are checked
against the contract here; the failures no recording provokes are provoked
below.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any

import pytest

from loom.composition import phases
from loom.composition.errors import ReservedBindingError
from loom.composition.project import Project
from loom.core.bootstrap import BootstrapError
from loom.core.di import ContainerSealed
from loom.core.di.container import ResolutionError
from tests.helpers.composition import Serving
from tests.unit.composition.phases.components import (
    MODULE_FAILURE,
    AcmeJob,
    AcmePing,
    AcmeRecord,
    binds_unbuildable,
)
from tests.unit.composition.phases.snapshot import SNAPSHOTS, path_recordings
from tests.unit.composition.phases.test_refusals import REFUSALS

_WRAPPED = {
    "failing-module": "RuntimeError",
    "use-case-compilation": "CompilationError",
    "job-compilation": "CompilationError",
    "store-beside-main-model": "CompilationError",
    "failing-application-provider": "ResolutionError",
    "unbound-dependency": "DependencyGraphError",
    "dependency-cycle": "DependencyGraphError",
    "captive-dependency": "DependencyGraphError",
    "caller-in-singleton": "DependencyGraphError",
    "input-marker-in-constructor": "DependencyGraphError",
    "unresolvable-parameter": "DependencyGraphError",
}
"""Refusals wrapped on every path, with the type of their cause."""

_RAW = {
    "reserved-binding": "ReservedBindingError",
    "job-transport": "JobTransportError",
    "job-transport-celery-extra": "JobTransportError",
    "job-transport-celery-section": "JobTransportError",
    "sqs-queue": "SQSQueueConfigError",
    "sql-invalid-section": "ConfigError",
    "sql-retired-key": "ConfigError",
    "undeclared-store": "ConfigError",
    "uncomposed-write-store": "UncomposedWriteStore",
    "joined-autocommit-store": "JoinedAutocommitStore",
    "unserved-model": "UnservedModelError",
    "deploy-check": "DeployCheckError",
    "agent-marker": "AgentCompilationError",
    "mcp-marker": "AgentCompilationError",
}
"""Refusals raised as is on every path, with their type."""


def _recorded(refusal: str) -> list[tuple[str, dict[str, Any]]]:
    """What each path of *refusal* records, by path."""
    spec = REFUSALS[refusal]
    return path_recordings(f"refusals/{refusal}", spec.paths, spec.variants)


def _type(qualified: str) -> str:
    return qualified.rsplit(".", 1)[1]


class TestStartupErrors:
    def test_the_recordings_cover_every_refusal(self) -> None:
        recorded = {path.name.split(".")[0] for path in (SNAPSHOTS / "refusals").iterdir()}
        assert recorded == {*_WRAPPED, *_RAW}

    @pytest.mark.parametrize("refusal", list(_WRAPPED))
    def test_a_wrapped_refusal_chains_its_cause(self, refusal: str) -> None:
        for path, recorded in _recorded(refusal):
            cause = recorded["cause"]
            assert recorded["wrapped"], path
            assert _type(cause["type"]) == _WRAPPED[refusal], path
            assert recorded["message"].startswith("Bootstrap failed"), path
            if not cause["type"].startswith("loom."):
                assert cause["message"] not in recorded["message"], path

    @pytest.mark.parametrize("refusal", list(_RAW))
    def test_a_raw_refusal_keeps_its_type(self, refusal: str) -> None:
        for path, recorded in _recorded(refusal):
            assert not recorded["wrapped"], path
            assert _type(recorded["type"]) == _RAW[refusal], path

    def test_a_bootstrap_error_subclass_passes_through_unwrapped(self) -> None:
        assert issubclass(ReservedBindingError, BootstrapError)
        assert all(recorded["cause"] is None for _, recorded in _recorded("reserved-binding"))

    def test_a_failing_registration_module_is_wrapped(
        self, registration_failure: tuple[Project, Serving, str]
    ) -> None:
        project, runtime, message = registration_failure

        with pytest.raises(BootstrapError) as caught:
            project.compose(runtime)

        assert type(caught.value) is BootstrapError
        assert str(caught.value) == f"Bootstrap {message}: RuntimeError"
        assert isinstance(caught.value.__cause__, RuntimeError)
        assert str(caught.value.__cause__) == MODULE_FAILURE

    def test_seal_validates_the_container_it_seals(self, project: Project) -> None:
        adapter = Serving(AcmeRecord, use_cases=(AcmePing,), jobs=(AcmeJob,))
        recipe = replace(phases.plan(project, adapter), overrides=(binds_unbuildable,))
        stores = phases.build_stores(project, recipe)
        installers = phases.build_installers(project.config, recipe.discovered.installers)
        kernel, _sql, _jobs = phases.register(project, recipe, stores, installers)
        analysis = recipe.analysed(kernel.factory.graph)

        with pytest.raises(BootstrapError, match="AcmeUnbuildable") as caught:
            phases.seal(
                kernel, analysis, recipe, catalog=project.catalog, factories=stores.factories
            )

        assert isinstance(caught.value.__cause__, ResolutionError)
        with pytest.raises(ContainerSealed):
            kernel.container.register(AcmeRecord, AcmeRecord)
