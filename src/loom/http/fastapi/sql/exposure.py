"""SQL wiring for the FastAPI composition root."""

from __future__ import annotations

import warnings

from loom.core.config import ConfigContext, ConfigSection
from loom.core.stores.sql import SqlConfig
from loom.core.stores.sql.config import reject_retired_sql_keys
from loom.http.fastapi.auth.wiring import ResolvedAuth


def _check_sql_section(ctx: ConfigContext, auth: ResolvedAuth) -> None:
    """Refuse an ``sql:`` section whose endpoints the authentication cannot guard."""
    reject_retired_sql_keys(ctx.raw(ConfigSection.SQL))
    sql_cfg = ctx.section_optional(ConfigSection.SQL, SqlConfig)
    if sql_cfg is not None:
        _validate_sql_endpoint_auth(sql_cfg, auth)


def _validate_sql_endpoint_auth(sql_cfg: SqlConfig, auth: ResolvedAuth) -> None:
    """Enforce the startup gates of every mounted identity-bound endpoint."""
    for name in sql_cfg.mounted_endpoints():
        connection = sql_cfg.connections[name]
        endpoint = connection.sql_endpoint
        if not endpoint.is_identity_bound:
            continue
        subject = f"SQL connection {name!r}"
        authenticator = auth.require_authenticator(subject)
        auth.require_jwt_audience(subject)
        connection.require_identity_binding(name, authenticator)
        auth.refuse_excluded(subject, endpoint.mount_path(name))


def _warn_sql_endpoints(sql_cfg: SqlConfig, auth: ResolvedAuth) -> None:
    """Emit the startup warnings for enabled SQL endpoints."""
    for name, connection in sql_cfg.connections.items():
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
        bound = connection.bound_mechanism(auth.authenticator)
        warnings.warn(
            f"SQL endpoint mounted at {path} (connection={name!r}, "
            f"readonly={connection.readonly}, auth={endpoint.auth}, "
            f"allowed_roles={len(connection.allowed_roles)}). "
            "'auth' only authenticates the caller; the roles it may use come from the "
            "identity binding: "
            f"{_role_exposure_notice(bound, len(connection.allowed_roles))}"
            f"{_roles_source_detail(auth, bound)}.",
            stacklevel=3,
        )


def _roles_source_detail(auth: ResolvedAuth, bound_mechanism: str | None) -> str:
    """Name the JWT claim carrying the roles, when the JWT mechanism is in use."""
    jwt_cfg = auth.jwt_config
    if bound_mechanism is None or jwt_cfg is None or jwt_cfg.roles_claim is None:
        return ""
    return f" (JWT roles claim: {jwt_cfg.roles_claim!r})"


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
