"""Deploy checks of ``stores``: what a store's declaration leaves open, without connecting.

``loom.audit.W001``: ``stores.<name>.schema.audit.enabled: false`` keeps the
history but stops recording; every table marked ``Audited`` in that store writes
no row until the switch is back on. The check reads the switch as written, so it
runs in CI without the models; the compiled models already refuse an excluded
or secret column in a primary key at startup and in ``StoreSchema.create_tables``.

``loom.schema.E001``: a ``sqlalchemy`` store with ``schema.roles`` and no
``schema.guard`` serves an unscoped model that neither declares nor inherits ``__privileges__``,
so the groups would hold nothing on its table. ``{}`` declares that on purpose.
The keys are read as written and the models are those of the run's scan; a
process that scans no package is not judged.

``loom.schema.E002``: a ``sqlalchemy`` store with ``schema.migrations`` serves a
model that no group's ``models`` holds, or two do. Read and judged as E001 is.

``loom.schema.E003``: in a ``sqlalchemy`` store where some database user names a
``service``, the services that list the store and the services its users name are
not the same. Read as written.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, Final

from loom.core.checks import CheckSet, Finding
from loom.core.config.keys import ConfigSection
from loom.core.config.secrets import ServiceSecrets
from loom.core.model.introspection import ModelDeclaration
from loom.core.stores.catalog import BACKEND_KEY, SETTINGS_KEY, SQLALCHEMY_BACKEND

if TYPE_CHECKING:
    from loom.core.checks import CheckRun
    from loom.core.config.context import ConfigContext

AUDIT_DISABLED_CHECK: Final = "loom.audit.W001"
UNDECLARED_PRIVILEGES_CHECK: Final = "loom.schema.E001"
"""The id of the check of the unscoped tables that declare no privilege."""
UNGROUPED_TABLES_CHECK: Final = "loom.schema.E002"
"""The id of the check of the tables that no migration group, or two, hold."""
SERVICE_LOGINS_CHECK: Final = "loom.schema.E003"
"""The id of the check of the services and the database users that name them."""
CHECKS: Final = CheckSet()
"""Checks of ``stores``, run when the process uses that path."""

_STORES: Final = str(ConfigSection.STORES)


@CHECKS.register(AUDIT_DISABLED_CHECK)
def _audit_disabled(config: ConfigContext) -> Finding | None:
    off = _stores_whose_schema(config.raw(_STORES, {}), _is_audit_off)
    if not off:
        return None
    paths = ", ".join(f"{_STORES}.{name}.schema.audit.enabled" for name in off)
    return Finding(
        message=f"{paths} is false: tables marked Audited record nothing in that store.",
        hint="remove the key or set it to true; history is kept either way.",
    )


@CHECKS.register_run_check(UNDECLARED_PRIVILEGES_CHECK)
def _undeclared_privileges(run: CheckRun) -> Finding | None:
    stores = run.config.raw(_STORES, {})
    unguarded = [
        name
        for name in _stores_whose_schema(stores, _is_unguarded)
        if stores[name].get(BACKEND_KEY) == SQLALCHEMY_BACKEND
    ]
    if not unguarded or run.scan is None:
        return None
    declarations = [ModelDeclaration(model) for model in run.discovered.models]
    found = [
        f"{_STORES}.{name} declares no schema.guard and these tables have no "
        f"__privileges__: {', '.join(tables)}."
        for name in unguarded
        if (
            tables := sorted(
                declared.table_name
                for declared in declarations
                if declared.store == name and declared.lacks_privileges
            )
        )
    ]
    if not found:
        return None
    return Finding(
        message=" ".join(found),
        hint="declare __privileges__ on the model or its base class, {} for none.",
    )


@CHECKS.register_run_check(UNGROUPED_TABLES_CHECK)
def _ungrouped_tables(run: CheckRun) -> Finding | None:
    stores = run.config.raw(_STORES, {})
    grouped = [
        name
        for name in _stores_whose_schema(stores, _has_migrations)
        if stores[name].get(BACKEND_KEY) == SQLALCHEMY_BACKEND
    ]
    if not grouped or run.scan is None:
        return None
    declarations = [ModelDeclaration(model) for model in run.discovered.models]
    found: list[str] = []
    for name in grouped:
        packages = _packages_by_group(stores[name]["schema"])
        tables = sorted(
            declared.table_name
            for declared in declarations
            if declared.store == name and declared.group_among(packages) is None
        )
        if tables:
            found.append(
                f"{_STORES}.{name}.schema.migrations holds these tables in no group or in two: "
                f"{', '.join(tables)}."
            )
    if not found:
        return None
    return Finding(
        message=" ".join(found),
        hint="write in each group's models the packages of its models, each table in one.",
    )


@CHECKS.register(SERVICE_LOGINS_CHECK)
def _service_logins(config: ConfigContext) -> Finding | None:
    stores = config.raw(_STORES, {})
    services = ServiceSecrets(config.document())
    found: list[str] = []
    for name in _stores_whose_schema(stores, _names_services):
        if stores[name].get(BACKEND_KEY) != SQLALCHEMY_BACKEND:
            continue
        named = _named_services(stores[name]["schema"])
        opening = {service for service in services.declared if name in services.stores(service)}
        users = f"{_STORES}.{name}.schema.database_users"
        if missing := sorted(opening - named):
            found.append(f"{users} declares no user for these services: {', '.join(missing)}.")
        if unknown := sorted(named - opening):
            found.append(
                f"{users} names services that do not open the store: {', '.join(unknown)}."
            )
    if not found:
        return None
    return Finding(
        message=" ".join(found),
        hint="give each service that lists the store one user with its name in service.",
    )


def _named_services(schema: Mapping[str, Any]) -> set[str]:
    """The ``service`` values the written ``database_users`` hold."""
    users = schema.get("database_users")
    if not isinstance(users, dict):
        return set()
    return {
        service
        for user in users.values()
        if isinstance(user, dict) and isinstance(service := user.get("service"), str)
    }


def _names_services(schema: Mapping[str, Any]) -> bool:
    return bool(_named_services(schema))


def _packages_by_group(schema: Mapping[str, Any]) -> dict[str, list[str]]:
    """The ``models`` of each written group, by position; a misshapen one holds none."""
    return {
        str(position): models
        for position, entry in enumerate(schema["migrations"])
        if isinstance(entry, dict) and isinstance(models := entry.get("models"), list)
    }


def _stores_whose_schema(stores: object, holds: Callable[[Mapping[str, Any]], bool]) -> list[str]:
    """The stores whose written ``schema`` *holds*, sorted, ``stores.settings`` excluded."""
    if not isinstance(stores, dict):
        return []
    return sorted(
        name
        for name, store in stores.items()
        if name != SETTINGS_KEY
        and isinstance(store, dict)
        and isinstance(schema := store.get("schema"), dict)
        and holds(schema)
    )


def _is_unguarded(schema: Mapping[str, Any]) -> bool:
    return schema.get("roles") is not None and schema.get("guard") is None


def _has_migrations(schema: Mapping[str, Any]) -> bool:
    return isinstance(schema.get("migrations"), list)


def _is_audit_off(schema: Mapping[str, Any]) -> bool:
    audit = schema.get("audit")
    return isinstance(audit, dict) and audit.get("enabled") is False


__all__ = [
    "AUDIT_DISABLED_CHECK",
    "CHECKS",
    "SERVICE_LOGINS_CHECK",
    "UNDECLARED_PRIVILEGES_CHECK",
    "UNGROUPED_TABLES_CHECK",
]
