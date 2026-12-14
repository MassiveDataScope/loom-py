"""The SQL endpoints one FastAPI application serves, and the authentication guarding them."""

from __future__ import annotations

import warnings
from dataclasses import dataclass

from fastapi import FastAPI

from loom.core.observability.observability import Observability
from loom.core.stores.sql import SqlConfig
from loom.core.stores.sql.service import SqlQueryService
from loom.http.fastapi.auth.wiring import ResolvedAuth
from loom.http.fastapi.sql.endpoints import SqlEndpoint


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
        """Mount one endpoint per opted-in connection on *app*, then warn about each.

        In an application that authenticates, every endpoint refuses an
        anonymous caller. The startup warnings name the caller of this method.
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
        self._warn()

    def _warn(self) -> None:
        """Emit the startup warnings for enabled SQL endpoints."""
        for name, connection in self.config.connections.items():
            endpoint = connection.sql_endpoint
            if not endpoint.enabled:
                continue
            if not connection.readonly:
                warnings.warn(
                    f"SQL connection {name!r} has an enabled endpoint with 'readonly: false' — "
                    "callers can mutate data through it. Ensure this is intentional.",
                    stacklevel=3,
                )
            if not endpoint.is_mounted:
                continue
            path = endpoint.mount_path(name)
            bound = connection.bound_mechanism(self.auth.authenticator)
            warnings.warn(
                f"SQL endpoint mounted at {path} (connection={name!r}, "
                f"readonly={connection.readonly}, auth={endpoint.auth}, "
                f"allowed_roles={len(connection.allowed_roles)}). "
                "'auth' only authenticates the caller; the roles it may use come from the "
                "identity binding: "
                f"{self._role_exposure_notice(bound, len(connection.allowed_roles))}.",
                stacklevel=3,
            )

    def _role_exposure_notice(self, mechanism: str | None, allowed_role_count: int) -> str:
        """State plainly which roles a caller of this endpoint can obtain.

        ``allowed_roles`` is the ceiling of the connection; the effective roles are
        the ones the verified identity holds inside that ceiling. Without a
        role-binding mechanism, a mounted endpoint is necessarily single-role by
        config (threat model in ``docs/rest/sql.md``).
        """
        if mechanism is None:
            notice = (
                "the allowlist is empty, so every caller-supplied role is rejected and "
                "queries run only with 'default_role' — one shared role for every caller"
            )
        else:
            notice = (
                f"the effective roles are the ones the {mechanism!r} mechanism binds to the "
                f"verified identity, intersected with these {allowed_role_count} allowed roles; "
                "a caller holding none of them is refused"
            )
        return notice + self.auth.roles_source_detail(mechanism)
