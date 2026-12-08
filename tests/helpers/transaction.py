"""A unit of work run as the only participant of an invocation, for tests that read its scope."""

from __future__ import annotations

from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass

from loom.core.engine.post_commit import PostCommitChannel
from loom.core.stores.catalog import StoreKey
from loom.core.stores.uow.abc import UnitOfWork
from loom.core.stores.uow.coordinator import OrderedCommits
from loom.core.stores.uow.scope import Frame, InvocationScope


@dataclass(frozen=True, slots=True)
class OneUnitOfWork:
    """A unit-of-work factory that hands out one unit of work already built, for ``store``."""

    store: StoreKey
    unit_of_work: UnitOfWork

    def create(self) -> UnitOfWork:
        return self.unit_of_work

    def transaction(self) -> AbstractAsyncContextManager[InvocationScope]:
        """Run the block as an invocation of ``store`` alone; its post-commit actions never run."""
        return InvocationScope.transaction(
            OrderedCommits({self.store: self}), Frame(self.store), settled=PostCommitChannel()
        )
