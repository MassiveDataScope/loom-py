"""Container wiring of the SQL collaborators registered by ``create_app``."""

from __future__ import annotations

import pytest

from loom.composition._sql import SqlWiring, register_sql_collaborators
from loom.core.di.container import LoomContainer
from loom.core.identity import Identity
from loom.core.observability.event import EventKind, Scope
from loom.core.observability.observability import Observability
from loom.core.stores.sql import CallerBoundSql, NullSqlQueryService, SqlQueryService
from loom.core.stores.sql.abc import RolesNotBoundError
from loom.testing import make
from tests.helpers.lifecycle import EventCollector
from tests.helpers.sql import FakeSqlExecutor, make_connection_config, make_sql_config


@pytest.fixture
def sql_wiring() -> SqlWiring:
    """The wiring of one fake ``analytics`` connection, without a registry."""
    config = make_sql_config(analytics=make_connection_config())
    service = SqlQueryService(executors={"analytics": FakeSqlExecutor()}, config=config)
    return SqlWiring(config=config, registry=None, service=service)


class TestSqlCollaboratorRegistration:
    def test_registers_both_the_unbound_and_the_caller_bound_collaborators(
        self, sql_wiring: SqlWiring
    ) -> None:
        """A use case may inject either path, so both must be resolvable."""
        container = LoomContainer()
        register_sql_collaborators(container, sql_wiring, Observability.noop())
        assert isinstance(container.resolve(SqlQueryService), SqlQueryService)
        assert isinstance(container.resolve(CallerBoundSql), CallerBoundSql)

    def test_registers_the_caller_bound_collaborator_without_a_sql_section(self) -> None:
        """Resolution never depends on the config being present."""
        container = LoomContainer()
        register_sql_collaborators(
            container,
            SqlWiring(config=None, registry=None, service=NullSqlQueryService()),
            Observability.noop(),
        )
        assert isinstance(container.resolve(CallerBoundSql), CallerBoundSql)

    async def test_the_registered_collaborator_binds_the_roles_to_the_identity(
        self, sql_wiring: SqlWiring
    ) -> None:
        """The instance in the container is the bound one, not a passthrough."""
        container = LoomContainer()
        register_sql_collaborators(container, sql_wiring, Observability.noop())
        sql = container.resolve(CallerBoundSql)
        identity = make(Identity, roles=("role_intruder",))
        with pytest.raises(RolesNotBoundError):
            await sql.execute("SELECT 1", connection="analytics", identity=identity)

    async def test_the_registered_collaborator_audits_with_the_app_runtime(
        self, sql_wiring: SqlWiring
    ) -> None:
        """The span must reach the app's observers, not a runtime built on the side."""
        observer = EventCollector()
        container = LoomContainer()
        register_sql_collaborators(container, sql_wiring, Observability([observer]))
        sql = container.resolve(CallerBoundSql)
        await sql.execute(
            "SELECT 1",
            connection="analytics",
            identity=make(Identity, roles=("role_viz_sales",)),
        )
        started, _closed = observer.events
        assert (started.scope, started.kind) == (Scope.READ, EventKind.START)
        assert started.meta["roles"] == "role_viz_sales"
