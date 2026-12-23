"""The wiring of a store the entry point does not use: everything bound, nothing opened."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, ClassVar, NoReturn

from loom.core.di.container import LoomContainer
from loom.core.errors import StoreNotOpened
from loom.core.model import BaseModel
from loom.core.stores.catalog import StoreKey, store_binding
from loom.core.stores.plugin import StorePlugin, StoreWiring
from loom.core.stores.repository import RepositoryRegistrationModule


class _Unopened:
    """What a closed store binds for its repositories and sessions: any use of it raises."""

    def __init__(self, store: StoreKey) -> None:
        self._store = store

    def __getattr__(self, name: str) -> NoReturn:
        """Refuse *name*; a dunder is only absent, so introspection still works."""
        if name.startswith("__"):
            raise AttributeError(name)
        raise StoreNotOpened(self._store)


class _UnopenedUnitOfWork:
    """The empty unit of work of a closed store.

    A writing use case or job enlists its primary store, ``default`` unless it
    says otherwise, even when it never touches it. Nothing can be written
    through a closed store, so there is nothing to commit or roll back.
    """

    is_transactional: ClassVar[bool] = True

    async def begin(self) -> None:
        """Open nothing."""

    async def commit(self) -> None:
        """Commit nothing."""

    async def rollback(self) -> None:
        """Roll back nothing."""

    async def __aenter__(self) -> _UnopenedUnitOfWork:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: object,
    ) -> None:
        """Close nothing."""


class _UnopenedUnitOfWorkFactory:
    def create(self) -> _UnopenedUnitOfWork:
        return _UnopenedUnitOfWork()


@dataclass(frozen=True, slots=True)
class ClosedStore:
    """A declared store that this entry point does not open.

    Its section is never resolved, so the process needs neither its secrets
    nor a route to it. Its repositories and sessions stay bound, so the use
    cases and jobs of the application are verified as in any other process;
    using one raises :class:`~loom.core.errors.StoreNotOpened`.

    Args:
        key: The store's name.
        plugin: The store's plugin, which names its repository and session types.
    """

    key: StoreKey
    plugin: StorePlugin

    def wiring(self, models: Sequence[type[BaseModel]]) -> StoreWiring:
        """The wiring of the store, which serves *models* in other processes."""
        bindings = (
            RepositoryRegistrationModule.for_store(
                models=models,
                builder=lambda _context: _Unopened(self.key),
                repository_type=self.plugin.repository_type,
                store=self.key,
            ).specs
            if self.plugin.repository_type is not None
            else ()
        )

        def register(container: LoomContainer) -> None:
            unopened: Any = _Unopened(self.key)
            if self.plugin.session_type is not None:
                container.register_instance(
                    store_binding(self.plugin.session_type, self.key), unopened
                )
            for binding in bindings:
                binding.bind(container, lambda: unopened)

        return StoreWiring(
            uow_factory=_UnopenedUnitOfWorkFactory(), repo_registration_module=register
        )


__all__ = ["ClosedStore"]
