"""The SQL endpoints one FastAPI application serves, and the authentication guarding them."""

from __future__ import annotations

import warnings
from dataclasses import dataclass

from fastapi import FastAPI

from loom.core.config import ConfigContext, ConfigSection
from loom.core.observability.observability import Observability
from loom.core.stores.sql import SqlConfig
from loom.core.stores.sql.config import reject_retired_sql_keys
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

    @classmethod
    def from_config(cls, ctx: ConfigContext, auth: ResolvedAuth) -> SqlExposure | None:
        """Read the ``sql:`` section and refuse endpoints *auth* cannot guard.

        Returns:
            ``None`` when the application declares no ``sql:`` section.

        Raises:
            ConfigError: When the section holds a retired key, or an
                identity-bound endpoint has no authentication, no JWT audience
                or no mechanism binding the roles of a multi-role connection.
        """
        reject_retired_sql_keys(ctx.raw(ConfigSection.SQL))
        config = ctx.section_optional(ConfigSection.SQL, SqlConfig)
        if config is None:
            return None
        exposure = cls(config, auth)
        exposure._require_guarded()
        return exposure

    def mount_on(
        self, app: FastAPI, service: SqlQueryService, observability: Observability
    ) -> None:
        """Mount one endpoint per opted-in connection on *app*, then warn about each.

        The exclusions are read here, at mount: an identity-bound endpoint must
        not be one of them. Every composition root, a hand-written one included,
        meets these refusals.

        Raises:
            ConfigError: When the path of an identity-bound endpoint is excluded
                from authentication, or a multi-role connection has no mechanism
                binding its roles to the caller identity.
        """
        authenticator = self.auth.authenticator
        for name in self.config.mounted_endpoints():
            connection = self.config.connections[name]
            endpoint = connection.sql_endpoint
            if endpoint.is_identity_bound:
                self.auth.exclusions.refuse(f"SQL connection {name!r}", endpoint.mount_path(name))
            connection.require_identity_binding(name, authenticator)
            SqlEndpoint(
                name=name,
                connection=connection,
                service=service,
                observability=observability,
                bound_mechanism=connection.bound_mechanism(authenticator),
            ).mount_on(app)
        self._warn()

    def _require_guarded(self) -> None:
        """Enforce the composition gates of every mounted identity-bound endpoint."""
        for name in self.config.mounted_endpoints():
            connection = self.config.connections[name]
            if not connection.sql_endpoint.is_identity_bound:
                continue
            subject = f"SQL connection {name!r}"
            authenticator = self.auth.require_authenticator(subject)
            self.auth.require_jwt_audience(subject)
            connection.require_identity_binding(name, authenticator)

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
                    stacklevel=4,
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
                f"{_role_exposure_notice(bound, len(connection.allowed_roles))}"
                f"{self.auth.roles_source_detail(bound)}.",
                stacklevel=4,
            )


def _role_exposure_notice(mechanism: str | None, allowed_role_count: int) -> str:
    """State plainly which roles a caller of this endpoint can obtain.

    ``allowed_roles`` is the ceiling of the connection; the effective roles are
    the ones the verified identity holds inside that ceiling. Without a
    role-binding mechanism, a mounted endpoint is necessarily single-role by
    config (threat model in ``docs/rest/sql.md``).
    """
    if mechanism is None:
        return (
            "the allowlist is empty, so every caller-supplied role is rejected and "
            "queries run only with 'default_role' — one shared role for every caller"
        )
    return (
        f"the effective roles are the ones the {mechanism!r} mechanism binds to the "
        f"verified identity, intersected with these {allowed_role_count} allowed roles; "
        "a caller holding none of them is refused"
    )
