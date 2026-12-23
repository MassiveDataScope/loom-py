"""The SQL endpoints one FastAPI application serves, and the authentication guarding them."""

from __future__ import annotations

from dataclasses import dataclass

from fastapi import FastAPI

from loom.core.observability.observability import Observability
from loom.core.stores.sql import SqlConfig
from loom.core.stores.sql.service import SqlQueryService
from loom.http.fastapi._auth.wiring import ResolvedAuth
from loom.http.fastapi._sql.endpoints import SqlEndpoint


@dataclass(frozen=True, slots=True)
class SqlExposure:
    """The SQL endpoints of one HTTP application and the authentication guarding them.

    Only connections with ``sql_endpoint.enabled`` and an explicit
    ``sql_endpoint.auth`` are served (double opt-in). Connections without an
    endpoint expose no HTTP surface at all.

    Args:
        config: Parsed ``sql:`` section with the named connections.
        auth: The application's resolved authentication.

    Example::

        exposure = SqlExposure(sql_config, ResolvedAuth.unauthenticated())
        exposure.mount_on(app, SqlQueryService(executors=executors, config=sql_config), obs)
    """

    config: SqlConfig
    auth: ResolvedAuth

    def __post_init__(self) -> None:
        """Refuse endpoints the authentication cannot guard, however the object is built.

        Raises:
            ConfigError: When an identity-bound endpoint has no authentication
                or, under JWT, no audience, or a multi-role connection has no
                mechanism binding its roles to the caller identity.
        """
        for name in self.config.mounted_endpoints():
            connection = self.config.connections[name]
            authenticator = self.auth.authenticator
            if connection.sql_endpoint.is_identity_bound:
                subject = f"SQL connection {name!r}"
                authenticator = self.auth.require_verified_callers(subject)
            connection.require_identity_binding(name, authenticator)

    def mount_on(
        self, app: FastAPI, service: SqlQueryService, observability: Observability
    ) -> None:
        """Mount one endpoint per opted-in connection on *app*.

        In an application that authenticates, every endpoint refuses an
        anonymous caller.
        """
        for name in self.config.mounted_endpoints():
            connection = self.config.connections[name]
            SqlEndpoint(
                name=name,
                connection=connection,
                service=service,
                observability=observability,
                bound_mechanism=connection.bound_mechanism(self.auth.authenticator),
                auth=self.auth,
            ).mount_on(app)
