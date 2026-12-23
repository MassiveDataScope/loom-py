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

from loom.core.authz.elevation import ElevationFrame
from loom.core.config import ConfigError
from loom.core.errors import InvalidUse, InvalidValue
from loom.core.identity.context import IdentityContext
from loom.core.identity.identity import ON_BEHALF_OF_ATTRIBUTE
from loom.core.model.scoped import ScopedTables
from loom.core.stores.database import require_schema_key
from loom.core.tracing.context import get_trace_id
from loom.stores.sqlalchemy.rls.sources import ScopeSource, bind_sources, require_binding_shape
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


class _ScopedProvider:
    def __init__(
        self,
        scopes: Mapping[str, bool],
        sources: Mapping[str, ScopeSource],
        application_settings: SessionSettings | None,
    ) -> None:
        self._scopes = dict(scopes)
        self._sources = dict(sources)
        self._settings = application_settings

    def __call__(self) -> Mapping[str, str]:
        active = ElevationFrame.active_scopes()
        settings = dict(self._application_settings())
        for scope, elevable in self._scopes.items():
            value = self._sources[scope]()
            settings[scope_setting(scope)] = "" if value is None else str(value)
            if elevable:
                settings[elevation_setting(scope)] = "on" if scope in active else ""
        identity = IdentityContext.current().effective
        settings[ACTOR_SUBJECT] = identity.subject
        settings[ACTOR_MECHANISM] = identity.mechanism
        settings[ACTOR_ON_BEHALF_OF] = identity.attribute(ON_BEHALF_OF_ATTRIBUTE) or ""
        settings[TRACE_ID] = get_trace_id() or ""
        return settings

    def _application_settings(self) -> Mapping[str, str]:
        """The application's keys, refused when one sits in the ``loom.`` namespace."""
        values = self._settings() if self._settings is not None else None
        if not values:
            return {}
        intruding = sorted(key for key in values if key.lower().startswith(SETTING_NAMESPACE))
        if intruding:
            raise InvalidValue(
                f"application settings may not use the {SETTING_NAMESPACE} namespace"
            )
        return values


class DeferredScopedSettings:
    """A provider installed when the engine is built; its scoped tables are attached at startup.

    The backend builds its engine before the models are compiled, so the
    scoped tables are only known at startup; until then any use fails.
    """

    def __init__(self, scope_sources: Mapping[str, str] | None, *, path: str) -> None:
        self._scope_sources = None if scope_sources is None else dict(scope_sources)
        self._path = path
        self._provide: Callable[[], Mapping[str, str]] | None = None

    @classmethod
    def from_schema(cls, schema: StoreSchema) -> DeferredScopedSettings:
        """The scope sources ``schema`` declares, named under its config path."""
        return cls(schema.scope_sources, path=schema.path)

    def declared_bindings(self, scoped: ScopedTables) -> dict[str, str]:
        """The bindings of the scopes ``scoped`` declares.

        Request sources are not resolved, so loading a schema does not require
        them to be registered. ``schema.scopes`` must be declared, every
        binding is checked for shape, then every declared scope must have a source.

        Raises:
            ConfigError: When ``schema.scopes`` is not declared, a binding has
                another shape, or a declared scope has no source. Every missing
                scope is named.
        """
        sources = self._declared_sources(scoped)
        for scope, binding in sorted(sources.items()):
            require_binding_shape(scope, binding, path=self._path)
        self._require_sources(scoped, sources)
        return {scope: sources[scope] for scope in sorted(scoped.declared_scopes)}

    def provider(
        self,
        scoped: ScopedTables,
        application_settings: SessionSettings | None = None,
    ) -> Callable[[], Mapping[str, str]]:
        """The session provider for ``scoped``, with ``application_settings``'s keys merged in.

        Raises:
            ConfigError: When ``schema.scopes`` is not declared, a declared scope
                has no source, or a binding is malformed or names an
                unregistered source.
            InvalidValue: At call time, when the application emits a key under ``loom.``.
        """
        sources = self._declared_sources(scoped)
        self._require_sources(scoped, sources)
        return _ScopedProvider(
            scoped.declared_scopes,
            bind_sources(sources, path=self._path),
            application_settings,
        )

    def _declared_sources(self, scoped: ScopedTables) -> dict[str, str]:
        """The declared ``schema.scopes``; scoped tables require the key.

        Raises:
            ConfigError: When ``scoped`` is not empty and the key is not declared,
                with the store section's required-key message.
        """
        if not scoped:
            return self._scope_sources or {}
        return require_schema_key(self._scope_sources, self._path, "scopes")

    def _require_sources(self, scoped: ScopedTables, sources: Mapping[str, str]) -> None:
        """Refuse when a scope ``scoped`` declares has no source in ``sources``.

        Raises:
            ConfigError: Naming every missing scope, in order, under this path.
        """
        missing = sorted(scope for scope in scoped.declared_scopes if scope not in sources)
        if missing:
            raise ConfigError(
                f"{self._path}.schema.scopes is missing a source for: {', '.join(missing)}"
            )

    def attach(self, scoped: ScopedTables) -> None:
        """Build the provider for the compiled scoped tables; validates every binding."""
        self._provide = self.provider(scoped)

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
