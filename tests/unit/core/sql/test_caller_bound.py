"""Identity-bound SQL execution tests for ``CallerBoundSql``.

The collaborator exists so a use case cannot query with roles its caller does
not hold: the roles come from the verified identity and from nowhere else.
"""

from __future__ import annotations

import inspect

import pytest

from loom.core.config.errors import ConfigError
from loom.core.identity import ANONYMOUS, Identity
from loom.core.log_names import LogField
from loom.core.observability.event import EventKind, Scope
from loom.core.observability.observability import Observability
from loom.core.stores.event import StoresEvent
from loom.core.stores.sql.abc import RolesNotBoundError, UnknownConnectionError
from loom.core.stores.sql.caller_bound import CallerBoundSql
from loom.core.stores.sql.config import SqlConfig, SqlConnectionConfig
from loom.core.stores.sql.service import NullSqlQueryService, SqlQueryService
from loom.testing import make
from tests.helpers.lifecycle import EventCollector
from tests.helpers.loggers import CapturedLog, install_subject_key, user_hash
from tests.helpers.sql import FakeSqlExecutor, make_connection_config, make_sql_config
from tests.unit.core.sql.doubles import CallerBoundFactory


class TestCallerBoundRoles:
    async def test_runs_with_the_roles_the_identity_holds(
        self, fake_executor: FakeSqlExecutor, caller_bound: CallerBoundFactory
    ) -> None:
        """The effective roles are the ones carried by the verified identity."""
        sql = caller_bound(make_connection_config())
        await sql.execute(
            "SELECT 1", connection="analytics", identity=make(Identity, roles=("role_viz_sales",))
        )
        assert fake_executor.calls[0].options.roles == ("role_viz_sales",)

    async def test_keeps_only_the_identity_roles_that_are_allowlisted(
        self, fake_executor: FakeSqlExecutor, caller_bound: CallerBoundFactory
    ) -> None:
        """A role the identity holds but the connection does not allowlist is dropped."""
        sql = caller_bound(make_connection_config())
        await sql.execute(
            "SELECT 1",
            connection="analytics",
            identity=make(Identity, roles=("role_viz_sales", "role_intruder")),
        )
        assert fake_executor.calls[0].options.roles == ("role_viz_sales",)

    async def test_rejects_an_identity_holding_no_allowlisted_role_before_the_backend(
        self,
        fake_executor: FakeSqlExecutor,
        caplog: pytest.LogCaptureFixture,
        caller_bound: CallerBoundFactory,
    ) -> None:
        """The caller's entitlements decide before execution; the denial names the caller."""
        install_subject_key()
        sql = caller_bound(make_connection_config())
        identity = make(Identity, roles=("role_intruder",))
        with pytest.raises(RolesNotBoundError):
            await sql.execute("SELECT 1", connection="analytics", identity=identity)
        assert fake_executor.calls == []
        denials = CapturedLog(caplog).named(StoresEvent.ROLE_AUTHORIZATION_DENIED)
        assert [fields[LogField.USER_HASH] for fields in denials] == [user_hash(identity.subject)]

    async def test_the_denial_is_logged_by_the_sql_config_logger(
        self, caplog: pytest.LogCaptureFixture, caller_bound: CallerBoundFactory
    ) -> None:
        """The record comes from the module that owns the role rules."""
        sql = caller_bound(make(SqlConnectionConfig, allowed_roles=("role_a",)))

        with pytest.raises(RolesNotBoundError):
            await sql.execute(
                "SELECT 1", connection="analytics", identity=make(Identity, roles=("role_b",))
            )

        denials = [r.name for r in caplog.records if r.msg == StoresEvent.ROLE_AUTHORIZATION_DENIED]
        assert denials == ["loom.core.stores.sql.config"]

    async def test_rejects_an_identity_carrying_no_role(
        self, fake_executor: FakeSqlExecutor, caller_bound: CallerBoundFactory
    ) -> None:
        """An authenticated caller without roles cannot borrow any."""
        sql = caller_bound(make_connection_config())
        identity = make(Identity, roles=())
        with pytest.raises(RolesNotBoundError):
            await sql.execute("SELECT 1", connection="analytics", identity=identity)
        assert fake_executor.calls == []

    async def test_rejects_an_anonymous_caller(
        self, fake_executor: FakeSqlExecutor, caller_bound: CallerBoundFactory
    ) -> None:
        """No verified identity means no query, whatever the connection allows."""
        sql = caller_bound(make_connection_config())
        with pytest.raises(RolesNotBoundError):
            await sql.execute("SELECT 1", connection="analytics", identity=ANONYMOUS)
        assert fake_executor.calls == []

    async def test_never_falls_back_to_the_shared_default_role(
        self, fake_executor: FakeSqlExecutor, caller_bound: CallerBoundFactory
    ) -> None:
        """Holding the shared role does not help when the connection does not allowlist it."""
        connection = make_connection_config(
            allowed_roles=("role_viz_sales",), default_role="role_viz_reader"
        )
        sql = caller_bound(connection)
        identity = make(Identity, roles=("role_viz_reader",))
        with pytest.raises(RolesNotBoundError):
            await sql.execute("SELECT 1", connection="analytics", identity=identity)
        assert fake_executor.calls == []

    async def test_refuses_a_connection_whose_allowlist_is_empty(
        self, fake_executor: FakeSqlExecutor, caller_bound: CallerBoundFactory
    ) -> None:
        """A single-role connection has nothing to bind to an identity, so it is refused."""
        connection = make_connection_config(allowed_roles=(), default_role="role_viz_reader")
        sql = caller_bound(connection)
        identity = make(Identity, roles=("role_viz_reader",))
        with pytest.raises(RolesNotBoundError):
            await sql.execute("SELECT 1", connection="analytics", identity=identity)
        assert fake_executor.calls == []

    def test_execute_accepts_no_roles_argument(self) -> None:
        """No parameter may let the calling code choose the roles — that is the whole point."""
        parameters = inspect.signature(CallerBoundSql.execute).parameters
        assert "roles" not in parameters
        assert parameters["identity"].default is inspect.Parameter.empty

    async def test_forwards_parameters_limit_and_offset(
        self, fake_executor: FakeSqlExecutor, caller_bound: CallerBoundFactory
    ) -> None:
        """Everything but the roles behaves exactly as in the unbound service."""
        sql = caller_bound(make_connection_config(max_limit=100))
        await sql.execute(
            "SELECT 1",
            connection="analytics",
            identity=make(Identity, roles=("role_viz_sales",)),
            parameters={"id": 7},
            limit=500,
            offset=20,
        )
        call = fake_executor.calls[0]
        assert call.parameters == {"id": 7}
        assert call.options.limit == 100
        assert call.options.offset == 20

    async def test_unknown_connection_is_reported_as_such(
        self, fake_executor: FakeSqlExecutor, caller_bound: CallerBoundFactory
    ) -> None:
        """An unconfigured connection name fails with the domain error of the pillar."""
        sql = caller_bound(make_connection_config())
        identity = make(Identity, roles=("role_viz_sales",))
        with pytest.raises(UnknownConnectionError):
            await sql.execute("SELECT 1", connection="unknown", identity=identity)
        assert fake_executor.calls == []

    async def test_without_a_sql_section_the_actionable_config_error_surfaces(self) -> None:
        """Wrapping the null service keeps its actionable error instead of hiding it."""
        sql = CallerBoundSql(NullSqlQueryService(), SqlConfig(connections={}))
        identity = make(Identity, roles=("role_viz_sales",))
        with pytest.raises(ConfigError, match="sql"):
            await sql.execute("SELECT 1", connection="analytics", identity=identity)

    async def test_a_configured_connection_without_an_executor_refuses_on_the_roles(self) -> None:
        """The roles are checked first, so the refusal names them, not the connection."""
        config = make_sql_config(analytics=make_connection_config())
        service = SqlQueryService(executors={}, config=config)
        sql = CallerBoundSql(service, config)
        identity = make(Identity, roles=("role_intruder",))
        with pytest.raises(RolesNotBoundError):
            await sql.execute("SELECT 1", connection="analytics", identity=identity)

    async def test_an_accepted_query_emits_a_span_labelled_with_roles_never_the_subject(
        self, caller_bound: CallerBoundFactory
    ) -> None:
        """The bound path records the labels the REST endpoint guarantees, on its own span."""
        observer = EventCollector()
        sql = caller_bound(make_connection_config(), observability=Observability([observer]))
        await sql.execute(
            "SELECT 1",
            connection="analytics",
            identity=make(Identity, roles=("role_viz_sales",), mechanism="jwt"),
        )
        started, _closed = observer.events
        assert (started.scope, started.kind) == (Scope.READ, EventKind.START)
        assert started.name == "sql:analytics"
        assert started.meta["roles"] == "role_viz_sales"
        assert "subject" not in started.meta
        assert started.meta["mechanism"] == "jwt"

    async def test_the_span_names_only_the_roles_the_query_runs_with(
        self, caller_bound: CallerBoundFactory
    ) -> None:
        """A dropped role must not appear in the audit trail as if it had applied."""
        observer = EventCollector()
        sql = caller_bound(make_connection_config(), observability=Observability([observer]))
        await sql.execute(
            "SELECT 1",
            connection="analytics",
            identity=make(Identity, roles=("role_viz_sales", "role_intruder")),
        )
        started, _closed = observer.events
        assert (started.scope, started.kind) == (Scope.READ, EventKind.START)
        assert started.meta["roles"] == "role_viz_sales"

    async def test_a_refused_query_emits_no_span(self, caller_bound: CallerBoundFactory) -> None:
        """No query ran, so there is nothing to attribute to any set of roles."""
        observer = EventCollector()
        sql = caller_bound(make_connection_config(), observability=Observability([observer]))
        identity = make(Identity, roles=("role_intruder",))
        with pytest.raises(RolesNotBoundError):
            await sql.execute("SELECT 1", connection="analytics", identity=identity)
        assert observer.events == []

    async def test_without_observability_the_query_runs_and_records_nothing(
        self, fake_executor: FakeSqlExecutor, caller_bound: CallerBoundFactory
    ) -> None:
        """The span is an addition, never a requirement of the bound path.

        The twin of this case with a runtime is
        ``test_an_accepted_query_emits_a_span_labelled_with_roles_never_the_subject``;
        what this one pins is that dropping the runtime costs the caller nothing
        but the record, so the observer built here must stay empty.
        """
        observer = EventCollector()
        sql = caller_bound(make_connection_config())
        await sql.execute(
            "SELECT 1", connection="analytics", identity=make(Identity, roles=("role_viz_sales",))
        )
        assert fake_executor.calls[0].options.roles == ("role_viz_sales",)
        assert observer.events == []
