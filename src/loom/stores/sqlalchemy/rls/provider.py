"""The session-settings provider loom composes for a scoped application.

It never returns ``None`` and emits every declared key in every transaction:
a value or the empty string for each scope, ``on`` or the empty string for
each elevation flag. A residue left on a pooled connection is therefore always
overwritten, and ``install_pool_reset`` clears it anyway when the connection
returns to the pool.

It also writes who acts and under which trace, which the audit trigger reads:
``loom.actor.subject``, ``loom.actor.mechanism``, ``loom.actor.on_behalf_of``
and ``loom.trace_id``, each the empty string when unknown. They are claims of
the connecting role, as the scope keys are; the audit log records the
connection's own evidence next to them.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, Final

from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine

from loom.core.authz.elevation import elevated_scopes
from loom.core.config import ConfigError
from loom.core.errors import InvalidUse, InvalidValue
from loom.core.identity.context import current_identity
from loom.core.identity.identity import ON_BEHALF_OF_ATTRIBUTE
from loom.core.model.scoped import ScopedTables
from loom.core.tracing.context import get_trace_id
from loom.stores.sqlalchemy.rls.sources import _BINDING, ScopeSource, bind_sources
from loom.stores.sqlalchemy.session_settings import SessionSettings

if TYPE_CHECKING:
    from loom.stores.sqlalchemy.alembic import StoreSchema

SETTING_NAMESPACE: Final = "loom."
SCOPE_PREFIX = "loom.scope."
ACTOR_SUBJECT: Final = "loom.actor.subject"
ACTOR_MECHANISM: Final = "loom.actor.mechanism"
ACTOR_ON_BEHALF_OF: Final = "loom.actor.on_behalf_of"
TRACE_ID: Final = "loom.trace_id"
RESET_ALL: Final = "RESET ALL"


def scope_setting(scope: str) -> str:
    """The session key that carries the value of ``scope``."""
    return f"{SCOPE_PREFIX}{scope}"


def elevation_setting(scope: str) -> str:
    """The session key that flags ``scope`` as elevated."""
    return f"{SCOPE_PREFIX}{scope}.any"


def rls_session_settings(
    schema: StoreSchema, product: SessionSettings | None = None
) -> Callable[[], Mapping[str, str]]:
    """Build the provider for ``schema``; the product's settings are merged in.

    Raises:
        ConfigError: When a scope binding is missing, malformed or unregistered.
        InvalidValue: At call time, when the product emits a key under ``loom.``.
    """
    return scoped_session_settings(schema.scope_sources, schema.scoped, product, path=schema.path)


def scoped_session_settings(
    scope_sources: Mapping[str, str],
    scoped: ScopedTables,
    product: SessionSettings | None = None,
    *,
    path: str,
) -> Callable[[], Mapping[str, str]]:
    """Build the provider from the scope bindings and the compiled scoped tables.

    Args:
        scope_sources: The store's ``schema.scopes``, binding per scope.
        scoped: The store's compiled scoped tables.
        product: The product's own settings, merged in.
        path: Dotted path of the store's section, which the messages name.

    Raises:
        ConfigError: When a declared scope has no binding, or any binding is
            malformed or unregistered.
    """
    missing = sorted(scope for scope in scoped.declared_scopes if scope not in scope_sources)
    if missing:
        raise ConfigError(f"{path}.schema.scopes is missing bindings for {missing}")
    sources = bind_sources(scope_sources, path=path)
    return _ScopedProvider(scoped.declared_scopes, sources, product)


class _ScopedProvider:
    def __init__(
        self,
        scopes: Mapping[str, bool],
        sources: Mapping[str, ScopeSource],
        product: SessionSettings | None,
    ) -> None:
        self._scopes = dict(scopes)
        self._sources = dict(sources)
        self._product = product

    def __call__(self) -> Mapping[str, str]:
        active = elevated_scopes()
        settings = dict(_product_settings(self._product))
        for scope, elevable in self._scopes.items():
            value = self._sources[scope]()
            settings[scope_setting(scope)] = "" if value is None else str(value)
            if elevable:
                settings[elevation_setting(scope)] = "on" if scope in active else ""
        settings.update(actor_settings())
        return settings


def actor_settings() -> dict[str, str]:
    """The keys naming who acts in this transaction and under which trace."""
    identity = current_identity()
    return {
        ACTOR_SUBJECT: identity.subject,
        ACTOR_MECHANISM: identity.mechanism,
        ACTOR_ON_BEHALF_OF: identity.attribute(ON_BEHALF_OF_ATTRIBUTE) or "",
        TRACE_ID: get_trace_id() or "",
    }


class DeferredScopedSettings:
    """A provider installed when the engine is built; its scoped tables are attached at startup.

    The backend builds its engine before the models are compiled, so the
    scoped tables are only known at startup; until then any use fails.
    """

    def __init__(self, scope_sources: Mapping[str, str], *, path: str) -> None:
        self._scope_sources = dict(scope_sources)
        self._path = path
        self._provide: Callable[[], Mapping[str, str]] | None = None

    def declared_bindings(self, scoped: ScopedTables) -> dict[str, str]:
        """The bindings of the scopes ``scoped`` declares.

        Request sources are not resolved, so loading a schema does not require
        them to be registered. Every binding is checked for shape, then each
        declared scope must have one; the first that does not is named on its own.

        Raises:
            ConfigError: When a binding has another shape, or a declared scope
                has none.
        """
        for scope, binding in sorted(self._scope_sources.items()):
            if _BINDING.fullmatch(binding) is None:
                raise ConfigError(
                    f"{self._path}.schema.scopes.{scope} {binding!r} must be "
                    "identity.<attribute> or request.<name>"
                )
        declared = sorted(scoped.declared_scopes)
        for scope in declared:
            if scope not in self._scope_sources:
                raise ConfigError(f"{self._path}.schema.scopes.{scope} is missing")
        return {scope: self._scope_sources[scope] for scope in declared}

    def attach(self, scoped: ScopedTables) -> None:
        """Build the provider for the compiled scoped tables; validates every binding."""
        self._provide = scoped_session_settings(self._scope_sources, scoped, path=self._path)

    def __call__(self) -> Mapping[str, str]:
        if self._provide is None:
            raise InvalidUse("scoped session settings were used before startup attached them")
        return self._provide()


def install_pool_reset(engine: AsyncEngine) -> None:
    """Run ``RESET ALL`` whenever a connection returns to the pool.

    The open transaction is rolled back first and the reset is committed, because
    Postgres reverts session-level settings changed inside a transaction that is
    later rolled back, which is exactly what the pool does on return.
    """

    @event.listens_for(engine.sync_engine, "reset")
    def _reset(dbapi_connection: Any, _record: Any, state: Any) -> None:
        if state.terminate_only or not state.asyncio_safe:
            return
        dbapi_connection.rollback()
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute(RESET_ALL)
        finally:
            cursor.close()
        dbapi_connection.commit()


def _product_settings(product: SessionSettings | None) -> Mapping[str, str]:
    values = product() if product is not None else None
    if not values:
        return {}
    intruding = sorted(key for key in values if key.lower().startswith(SETTING_NAMESPACE))
    if intruding:
        raise InvalidValue(f"product settings may not use the {SETTING_NAMESPACE} namespace")
    return values
