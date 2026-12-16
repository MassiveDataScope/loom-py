"""A module or override may not add or replace a framework-owned key.

The check compares each reserved key's binding before and after the module
runs, so a key bound earlier and left alone passes.
"""

from __future__ import annotations

import logging
from collections.abc import Callable

import pytest

from loom.composition import Application
from loom.composition.errors import ReservedBindingError
from loom.core.bootstrap.kernel import BootstrapEvent
from loom.core.di.container import LoomContainer
from loom.core.di.scope import Scope
from loom.core.observability.observability import Observability
from loom.core.stores.repository import RepositoryCatalog
from loom.core.stores.sql import SqlQueryService
from tests.helpers.loggers import CapturedLog
from tests.unit.composition.phases.components import binds_sql_service

_RESERVED_MESSAGE = (
    "DI module {module} binds {key}, which the framework registers itself. "
    "Remove the binding from the module; a module may override JobService and "
    "repositories (repository_for, RepositoryBuilder), not this key."
)
_SQL_MESSAGE = _RESERVED_MESSAGE.format(module="binds_sql_service", key="SqlQueryService")
Module = Callable[[LoomContainer], None]


class TestReservedBindings:
    @staticmethod
    def _defaults_sql_service(container: LoomContainer) -> None:
        container.register_default(SqlQueryService, object, scope=Scope.APPLICATION)

    @staticmethod
    def _leaves_everything(container: LoomContainer) -> None:
        del container

    @staticmethod
    def _binds_observability(container: LoomContainer) -> None:
        container.register(Observability, Observability.noop, scope=Scope.APPLICATION)

    @staticmethod
    def _binds_repository_catalog(container: LoomContainer) -> None:
        container.register(RepositoryCatalog, object, scope=Scope.APPLICATION)

    def test_a_module_binding_a_reserved_key_is_not_logged_as_registered(
        self, overridden: Callable[..., Application], caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.INFO), pytest.raises(ReservedBindingError, match="binds"):
            overridden(binds_sql_service)

        assert CapturedLog(caplog).named(BootstrapEvent.MODULE_REGISTERED) == []

    def test_a_module_binding_a_reserved_key_is_refused_with_its_message(
        self,
        fill_with: Callable[[Module, LoomContainer], None],
        container_before_sql_binding: LoomContainer,
    ) -> None:
        with pytest.raises(ReservedBindingError) as caught:
            fill_with(binds_sql_service, container_before_sql_binding)

        assert str(caught.value) == _SQL_MESSAGE

    def test_a_module_binding_the_repository_catalog_is_refused(
        self, fill_with: Callable[[Module, LoomContainer], None], empty_container: LoomContainer
    ) -> None:
        with pytest.raises(ReservedBindingError, match="RepositoryCatalog"):
            fill_with(self._binds_repository_catalog, empty_container)

    @pytest.mark.parametrize(
        "module", [_leaves_everything, _defaults_sql_service], ids=["no-op", "default"]
    )
    def test_a_module_leaving_a_bound_reserved_key_alone_passes(
        self,
        module: Module,
        fill_with: Callable[[Module, LoomContainer], None],
        sql_bound: LoomContainer,
    ) -> None:
        before = sql_bound.bindings()[SqlQueryService]

        fill_with(module, sql_bound)

        assert sql_bound.bindings()[SqlQueryService] is before

    def test_an_override_of_the_sql_service_is_refused_unwrapped(
        self,
        overridden: Callable[..., Application],
    ) -> None:
        with pytest.raises(ReservedBindingError) as caught:
            overridden(binds_sql_service)

        assert (type(caught.value), str(caught.value)) == (ReservedBindingError, _SQL_MESSAGE)

    def test_a_module_replacing_a_seeded_reserved_key_is_refused(
        self,
        overridden: Callable[..., Application],
    ) -> None:
        expected = _RESERVED_MESSAGE.format(
            module="TestReservedBindings._binds_observability", key="Observability"
        )

        with pytest.raises(ReservedBindingError) as caught:
            overridden(modules=(self._binds_observability,))

        assert str(caught.value) == expected
