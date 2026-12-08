"""Fixtures of the characterisation: the executors a path builds, and an in-memory composition."""

from __future__ import annotations

from collections.abc import Callable, Sequence

import pytest

from loom.composition import Application, Project
from loom.core.config import ConfigContext
from loom.core.di.container import LoomContainer
from loom.core.stores.repository import Listable
from loom.testing.overrides import Override
from tests.helpers.composition import Serving, composition_project, executors, fixture_project
from tests.unit.composition.phases.components import AcmeJob, AcmePing, AcmeRecord
from tests.unit.composition.phases.paths import SQLITE

__all__ = ["executors", "fixture_project", "overridden"]

Module = Callable[[LoomContainer], None]


class ListingRepository(Listable[AcmeRecord]):
    """A listing port double used only to observe wiring."""


@pytest.fixture
def listing_repository() -> Listable[AcmeRecord]:
    return ListingRepository()


@pytest.fixture
def project_without_store() -> Project:
    return composition_project(
        ConfigContext.from_dict(
            {
                "app": {"name": "acme", "job_service": "inline"},
                "stores": {"default": {"backend": "none"}},
            }
        )
    )


@pytest.fixture(params=[False, True], ids=["missing", "independent"])
def unserved_repository(request: pytest.FixtureRequest) -> tuple[Module, ...]:
    def install(container: LoomContainer) -> None:
        container.register_instance(object, object())
        container.register_repo(AcmeRecord, object)

    independent = Override.instance(Listable[AcmeRecord], object())
    return (install, independent.install) if request.param else (install,)


@pytest.fixture
def project() -> Project:
    """An in-memory source: the ``acme`` application over SQLite, jobs inline."""
    return composition_project(
        ConfigContext.from_dict(
            {
                "app": {"name": "acme", "job_service": "inline"},
                "stores": {"default": SQLITE, "settings": {"cursors": {"signing": "ephemeral"}}},
            }
        )
    )


@pytest.fixture
def overridden(project: Project) -> Callable[..., Application]:
    """Compose ``AcmeRecord``, ``AcmePing`` and ``AcmeJob`` over SQLite with these overrides."""

    def compose(*overrides: Module, modules: Sequence[Module] = ()) -> Application:
        adapter = Serving(
            AcmeRecord,
            use_cases=(AcmePing,),
            jobs=(AcmeJob,),
            overrides=(*modules, *overrides),
        )
        return project.compose(adapter)

    return compose
