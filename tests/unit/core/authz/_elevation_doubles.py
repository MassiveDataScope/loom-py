from __future__ import annotations

import asyncio
from collections.abc import Awaitable
from dataclasses import dataclass, field
from typing import Any

from loom.core.authz import Decision, ElevableScope, Grant, Permission, Role, RoleCatalog, Scope
from loom.core.bootstrap.kernel import Kernel
from loom.core.use_case.markers import Elevable
from loom.core.use_case.use_case import UseCase
from loom.testing import make

WRITE = Permission("rows.write")
CATALOG = RoleCatalog((WRITE,), (Role("editor", (WRITE,)),))
_BOUNDARY = Scope.from_segments("b1")
_DECISION = make(
    Decision, is_allowed=True, grant=make(Grant, subject="ana", role="editor", scope=_BOUNDARY)
)


async def _done() -> None:
    return None


async def _refused(error: BaseException | None = None) -> None:
    raise error or RuntimeError("database says no")


async def _after(gate: asyncio.Event) -> None:
    await gate.wait()


@dataclass
class FakeSink:
    """Records what the frame asks of the database; ``is_open`` mimics an open transaction.

    It reaches no invocation scope; the frame's calls through a real sink and
    the scope's owner-task check are covered in
    ``tests/unit/core/repository/sqlalchemy/rls/test_elevation_sink_scope.py``.
    """

    is_open: bool = False
    flagged: list[str] = field(default_factory=list)
    cleared_batches: list[frozenset[str]] = field(default_factory=list)
    fail_on_set: bool = False
    set_gate: asyncio.Event | None = None
    """``set_flag``'s statement finishes only once the gate opens."""
    clear_raises: BaseException | None = None
    """What ``clear_flags``'s statement raises."""
    refuse_clear: bool = False
    """``clear_flags`` raises when called, as a sink refused by the scope checkpoint does."""
    fail_on_invalidate: bool = False
    invalidation_count: int = 0

    def in_transaction(self, scopes: frozenset[str]) -> bool:
        del scopes
        return self.is_open

    def set_flag(self, scope: str) -> Awaitable[object]:
        if self.fail_on_set:
            return _refused()
        self.flagged.append(scope)
        return _done() if self.set_gate is None else _after(self.set_gate)

    def clear_flags(self, scopes: frozenset[str]) -> Awaitable[object]:
        if self.refuse_clear:
            raise RuntimeError("refused before any statement")
        if self.clear_raises is not None:
            return _refused(self.clear_raises)
        self.cleared_batches.append(scopes)
        return _done()

    def invalidate(self, scopes: frozenset[str], cause: BaseException) -> Awaitable[object]:
        del scopes, cause
        self.invalidation_count += 1
        return _refused() if self.fail_on_invalidate else _done()

    async def elevations_through(self, kernel: Kernel) -> list[str]:
        """Return the scopes flagged while the executor runs an elevating execution."""
        self.is_open = True
        await kernel.executor.run(ElevatesEditor, factory=kernel.factory)
        return self.flagged


class ElevatesEditor(UseCase[Any, None]):
    """Elevates the ``editor`` scope once, through whatever sink its executor holds."""

    def __init__(self, editor: ElevableScope = Elevable("editor")) -> None:
        self.editor = editor

    async def execute(self) -> None:
        await self.editor.elevate(_DECISION, at=_BOUNDARY)
