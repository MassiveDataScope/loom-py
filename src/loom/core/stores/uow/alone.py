"""A unit of work run as the only participant of an invocation of its own."""

from __future__ import annotations

from contextlib import AbstractAsyncContextManager
from types import TracebackType
from typing import Self, cast

from loom.core.stores.catalog import StoreKey
from loom.core.stores.uow.abc import UnitOfWork
from loom.core.stores.uow.scope import InvocationScope


class EntersAlone:
    """Mixin: ``async with uow:`` runs the unit of work as the only participant of an invocation.

    What :meth:`~loom.core.stores.uow.scope.InvocationScope.single_store` does,
    for a phased unit of work entered by hand. The class sets ``_store``, the key of its store, in
    ``__init__``.
    """

    _store: StoreKey
    _alone: AbstractAsyncContextManager[InvocationScope] | None = None

    async def __aenter__(self) -> Self:
        """Begin the unit of work as the only participant of an invocation of its own.

        Returns:
            This instance.

        Raises:
            UnitOfWorkInsideScope: Inside an open invocation scope, where
                this transaction would commit on its own, outside the invocation.
        """
        alone = InvocationScope.single_store(self._store, cast("UnitOfWork", self))
        await alone.__aenter__()
        self._alone = alone
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: object,
    ) -> None:
        """End the invocation ``__aenter__`` opened: commit on clean exit, roll back otherwise.

        The coordinator rolls back a failed commit, and the unit of work
        always closes; see :mod:`loom.core.stores.uow.coordinator` for how
        cancellation is handled.
        """
        alone, self._alone = self._alone, None
        if alone is not None:
            traceback = exc_tb if isinstance(exc_tb, TracebackType) else None
            await alone.__aexit__(exc_type, exc_val, traceback)
