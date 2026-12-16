"""Elevation frames: which scopes an execution may write beyond its own rows.

A frame lives exactly as long as one use-case execution. :meth:`ElevationFrame.elevate`
records a scope in the open frame after checking the decision that justifies
it, and asks the sink to flag the open transaction when there is one; the
session-settings provider reads ``ElevationFrame.active_scopes`` for every later
transaction. A nested frame starts with no scopes: an elevation is never
inherited, and the executor refuses to start a nested execution while its
parent holds one. Tasks spawned inside the execution share the frame object
and lose the elevation when it closes. Nothing here knows a database.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import NoReturn, Protocol

from loom.core.authz._decide import Decision
from loom.core.authz._roles import Permission, RoleCatalog
from loom.core.authz._scope import Scope
from loom.core.authz.product import AuthzProduct
from loom.core.config.errors import ConfigError
from loom.core.errors.base import InvalidUse
from loom.core.log_names import LogEvent, LogKey, ValueKind

_logger = logging.getLogger(__name__)


class ElevationEvent(LogEvent):
    """What elevation logs when it cannot be sure a scope flag was cleared."""

    FLAGS_CLEAR_FAILED = "loom.elevation.flags_clear_failed"
    INVALIDATION_FAILED = "loom.elevation.invalidation_failed"


class ElevationKey(LogKey):
    """The fields of an elevation record."""

    SCOPES = "loom.elevation.scopes", ValueKind.ARRAY


_FLAG_STEP_TIMEOUT_S = 30.0
"""How long setting or clearing flags, then invalidating the session, may take."""


class ReadOnlyElevation(RuntimeError):
    """:meth:`ElevableScope.elevate` was called in a read-only execution.

    Elevable scopes are write-only; a read-only execution cannot write, and
    its per-call sessions would autocommit with the flag on.

    Args:
        scope: The scope asked for.
    """

    def __init__(self, scope: str) -> None:
        super().__init__(
            f"scope {scope!r} cannot be elevated in a read-only execution; "
            "call ElevableScope.elevate in the use case that writes"
        )


class ElevationSink(Protocol):
    """How the frame reaches the open transactions of the stores that declare a scope.

    Each method finds those transactions when it is called, in the calling
    task, and returns only the driver call left to await. The frame may await
    that call in a task of its own, so a cancellation cannot cut it short;
    finding the transactions there would fail the owner-task check of the
    invocation scope.
    """

    def in_transaction(self, scopes: frozenset[str]) -> bool: ...

    def set_flag(self, scope: str) -> Awaitable[object]: ...

    def clear_flags(self, scopes: frozenset[str]) -> Awaitable[object]: ...

    def invalidate(self, scopes: frozenset[str], cause: BaseException) -> Awaitable[object]:
        """Invalidate the sessions holding ``scopes``; their invocation then never commits."""
        ...


_NO_FRAME = "ElevableScope.elevate requires an open execution frame"


@dataclass(frozen=True, slots=True)
class ElevableScope:
    """A declared write scope that a use case may elevate during execution.

    Args:
        scope: The name of the write scope as declared by the product.
        product: The composition's authorization product, if configured.
    """

    scope: str
    product: AuthzProduct | None

    @property
    def _required_product(self) -> AuthzProduct:
        if self.product is None:
            raise ConfigError(
                "no authorization product is registered under the loom.authz entry point"
            )
        return self.product

    def required_permission(self) -> Permission:
        """Return the permission mapped to this scope.

        Raises:
            ConfigError: When the product is absent or does not map this scope.
        """
        permission = self._required_product.elevations.get(self.scope)
        if permission is None:
            raise ConfigError(f"scope {self.scope!r} is not declared in AuthzProduct.elevations")
        return permission

    @property
    def catalog(self) -> RoleCatalog:
        """The product's default role catalog. Raises ConfigError without a product."""
        return self._required_product.catalog

    async def elevate(
        self, decision: Decision, *, at: Scope, catalog: RoleCatalog | None = None
    ) -> None:
        """Elevate this scope for the current execution using a decision at the boundary."""
        await ElevationFrame.current().elevate(self, decision, at=at, catalog=catalog)


@dataclass(slots=True)
class ElevationFrame:
    """Own the elevation scopes and transaction flags of one execution."""

    _owns_transaction: bool
    _sink: ElevationSink | None
    _parent: ElevationFrame | None
    _read_only: bool = False
    _scopes: set[str] = field(default_factory=set)
    _is_open: bool = True

    @property
    def scopes(self) -> frozenset[str]:
        """Return a snapshot of the elevated scopes, empty once the frame closes."""
        return frozenset(self._scopes) if self._is_open else frozenset()

    @classmethod
    def _current_or_none(cls) -> ElevationFrame | None:
        frame = _elevation.get()
        return frame if frame is not None and frame._is_open else None

    @classmethod
    def current(cls) -> ElevationFrame:
        """Return the open frame in this context or raise InvalidUse."""
        frame = cls._current_or_none()
        if frame is None:
            raise InvalidUse(_NO_FRAME)
        return frame

    @classmethod
    def active_scopes(cls) -> frozenset[str]:
        """Return the current execution's scopes, or an empty set outside one."""
        frame = cls._current_or_none()
        return frame.scopes if frame is not None else frozenset()

    @classmethod
    @asynccontextmanager
    async def open(
        cls, *, owns_transaction: bool, sink: ElevationSink | None = None, read_only: bool = False
    ) -> AsyncGenerator[None]:
        """Open an empty frame for one execution and clear its added flags on exit.

        A nested frame starts with no scopes and leaves its parent's scopes
        intact. A read-only frame and its children refuse every elevation.
        """
        parent = cls._current_or_none()
        inherited = parent._sink if parent is not None else None
        frame = cls(
            _owns_transaction=owns_transaction,
            _sink=sink or inherited,
            _parent=parent,
            _read_only=read_only or (parent is not None and parent._read_only),
        )
        token = _elevation.set(frame)
        try:
            yield
        finally:
            try:
                await frame._clear_added()
            finally:
                frame._is_open = False
                _elevation.reset(token)

    async def elevate(
        self,
        elevable: ElevableScope,
        decision: Decision,
        *,
        at: Scope,
        catalog: RoleCatalog | None = None,
    ) -> None:
        """Record a declared scope as elevated for the rest of the execution.

        The composition's product maps the scope to the required permission.

        Raises:
            InvalidUse: When this frame is not the current open frame.
            ReadOnlyElevation: In a read-only execution.
            ConfigError: Without a product, or when the product did not map the scope.
            PermissionError: When the decision is denied, its grant's role lacks
                the mapped permission, or its grant does not cover *at*.
        """
        if self._current_or_none() is not self:
            raise InvalidUse(_NO_FRAME)
        scope = elevable.scope
        if self._read_only:
            raise ReadOnlyElevation(scope)
        permission = elevable.required_permission()
        catalog = catalog or elevable.catalog
        try:
            decision.require(permission, at=at, catalog=catalog)
        except PermissionError as exc:
            raise PermissionError(f"scope {scope!r} cannot be elevated: {exc}") from None
        if scope in self._scopes:
            return
        self._scopes.add(scope)
        if self._sink is None:
            return
        sink, scopes = self._sink, frozenset({scope})
        try:
            has_open_transaction = sink.in_transaction(scopes)
        except BaseException:
            self._scopes.discard(scope)
            raise
        if not has_open_transaction:
            return
        outcome = await _StepOutcome.settle(lambda: sink.set_flag(scope))
        failure, cancelled = outcome.failure, outcome.cancelled
        if failure is None and cancelled is None:
            return
        self._scopes.discard(scope)
        if failure is None:
            failure = RuntimeError(f"elevating scope {scope!r} was interrupted")
            failure.__cause__ = cancelled
        await self._fail_closed(sink, scopes, failure, cancelled)

    async def _clear_added(self) -> None:
        """Clear the flags the frame added to the open transactions, or fail closed.

        A cancellation arriving meanwhile waits for the clearing and is re-raised
        after: the outer execution keeps the transaction, so it must never get it
        back with a flag still on.
        """
        if self._owns_transaction or self._sink is None:
            return
        held_by_parent = self._parent._scopes if self._parent is not None else set()
        added = frozenset(self._scopes - held_by_parent)
        if not added or not self._sink.in_transaction(added):
            return
        sink = self._sink
        outcome = await _StepOutcome.settle(lambda: sink.clear_flags(added))
        failure, cancelled = outcome.failure, outcome.cancelled
        if failure is not None:
            await self._fail_closed(sink, added, failure, cancelled)
        if cancelled is not None:
            raise cancelled

    @staticmethod
    async def _fail_closed(
        sink: ElevationSink,
        scopes: frozenset[str],
        failure: BaseException,
        cancelled: asyncio.CancelledError | None,
    ) -> NoReturn:
        """Invalidate the sessions that may hold ``scopes`` on, so their invocation cannot commit.

        Raises:
            asyncio.CancelledError: The first cancellation received, if any.
            BaseException: Otherwise ``failure``, or what the invalidation failed
                with, chained from it.
        """
        _logger.error(
            ElevationEvent.FLAGS_CLEAR_FAILED,
            extra={ElevationKey.SCOPES: sorted(scopes)},
            exc_info=failure,
        )
        outcome = await _StepOutcome.settle(lambda: sink.invalidate(scopes, failure))
        invalidation, cancelled_again = outcome.failure, outcome.cancelled
        cancelled = cancelled or cancelled_again
        if invalidation is not None:
            _logger.error(ElevationEvent.INVALIDATION_FAILED, exc_info=invalidation)
        if cancelled is not None:
            raise cancelled
        if invalidation is not None:
            raise invalidation from failure
        raise failure


_elevation: ContextVar[ElevationFrame | None] = ContextVar("_elevation", default=None)


@dataclass(frozen=True, slots=True)
class _StepOutcome:
    failure: BaseException | None
    cancelled: asyncio.CancelledError | None

    @classmethod
    async def settle(cls, call: Callable[[], Awaitable[object]]) -> _StepOutcome:
        """Settle a call before propagating cancellation.

        ``call`` itself runs here, in the caller's task, where the sink finds the
        session; only the driver call it returns is awaited in a task of its own.
        The driver call is bounded by :data:`_FLAG_STEP_TIMEOUT_S`.

        Returns:
            What ``call`` failed with, anything at all, and the first
            cancellation the caller received while waiting.
        """
        try:
            step = call()
        except BaseException as exc:  # NOSONAR S5754
            return cls(failure=exc, cancelled=None)
        pending = asyncio.ensure_future(cls._failure_of(step))
        cancelled: asyncio.CancelledError | None = None
        while not pending.done():
            try:
                await asyncio.wait([pending])
            except asyncio.CancelledError as exc:  # NOSONAR S7497
                cancelled = cancelled or exc
        return cls(failure=pending.result(), cancelled=cancelled)

    @staticmethod
    async def _failure_of(step: Awaitable[object]) -> BaseException | None:
        try:
            await asyncio.wait_for(step, _FLAG_STEP_TIMEOUT_S)
        except BaseException as exc:  # NOSONAR S5754
            return exc
        return None
