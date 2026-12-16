"""Elevation wired to the product's declaration and to the active SQLAlchemy session."""

from __future__ import annotations

from collections.abc import Awaitable
from typing import Final, cast

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from loom.core.authz import Decision, RoleCatalog, Scope
from loom.core.authz.elevation import ElevationFrame
from loom.core.model.scoped import ScopedTables
from loom.stores.sqlalchemy.rls.provider import elevation_setting
from loom.stores.sqlalchemy.schema import scoped_tables
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.session_settings import SET_SETTINGS, settings_parameters

_SET_SETTINGS: Final = text(SET_SETTINGS)


class SQLAlchemyStoreElevation:
    """Sets and clears elevation flags on the transaction of its store's participant.

    The :class:`~loom.core.stores.elevation.StoreElevation` of a
    SQLAlchemy store. It reads only the session its own store's participant
    holds, through :attr:`SessionManager.active_session`, so a flag never
    reaches another store's session; the statement it returns may be awaited
    in any task.

    Raises:
        ScopeOwnershipError: From any method, outside the task that owns the
            invocation while the store is enlisted.
        ForeignSessionError: From any method, when another session manager's
            unit of work holds the store.
    """

    def __init__(self, session_manager: SessionManager) -> None:
        self._session_manager = session_manager

    def scoped_tables(self) -> ScopedTables:
        return scoped_tables(self._session_manager.metadata)

    def in_transaction(self) -> bool:
        session = self._session_manager.active_session
        return session is not None and session.in_transaction()

    def set_flag(self, scope: str) -> Awaitable[object]:
        return self._open_session().execute(
            _SET_SETTINGS, settings_parameters({elevation_setting(scope): "on"})
        )

    def clear_flags(self, scopes: frozenset[str]) -> Awaitable[object]:
        values = {elevation_setting(scope): "" for scope in sorted(scopes)}
        return self._open_session().execute(_SET_SETTINGS, settings_parameters(values))

    def invalidate(self) -> Awaitable[object]:
        return self._open_session().invalidate()

    def _open_session(self) -> AsyncSession:
        return cast("AsyncSession", self._session_manager.active_session)


async def elevate(
    scope: str, decision: Decision, *, at: Scope, catalog: RoleCatalog | None = None
) -> None:
    """Elevate ``scope`` for the current execution after checking ``decision``.

    Raises:
        InvalidUse: Outside an execution frame.
        ConfigError: Without a product, or when the product did not map ``scope``.
        ReadOnlyElevation: In a read-only execution.
        PermissionError: When the decision does not justify the elevation.
    """
    await ElevationFrame.current().elevate(scope, decision, at=at, catalog=catalog)
