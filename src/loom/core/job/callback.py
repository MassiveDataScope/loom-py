from __future__ import annotations

import inspect
from collections.abc import Callable, Collection, Coroutine, Mapping, Sequence
from enum import StrEnum
from typing import TYPE_CHECKING, Any

from loom.core.errors import InvalidValue
from loom.core.execution import ExecutionScope
from loom.core.identity import IdentityContext
from loom.core.symbols import qualified_name

if TYPE_CHECKING:
    from loom.core.use_case.factory import UseCaseFactory


class JobCallback:
    """Base of job lifecycle hooks; both hooks do nothing until overridden.

    Subclass it in a package listed in ``app.packages`` and override the
    hook, or hooks, to run: the scan finds the class, and the dispatcher
    names it in ``dispatch_after_commit(Job, on_success=..., on_failure=...)``.  Each hook
    may be plain ``def`` or ``async def``.  An abstract intermediate class
    inherits ``JobCallback`` and ``ABC``; it is not collected when it declares
    an abstract method.

    Subclasses are instantiated by the factory, so constructor dependencies
    are injected via DI like any other service.

    Example::

        class AuditCallback(JobCallback):
            def __init__(self, audit_repo: AuditRepository) -> None:
                self._repo = audit_repo

            async def on_success(
                self, job_id: str, result: Any, **context: Any
            ) -> None:
                await self._repo.record_success(job_id, result)
    """

    def on_success(self, job_id: str, result: Any, **context: Any) -> Any:
        """Called when the job completes successfully.

        Args:
            job_id: UUID of the completed job.
            result: Value returned by ``Job.execute()``.
            **context: Original dispatch payload forwarded as keyword args.
        """

    def on_failure(self, job_id: str, exc_type: str, exc_code: str | None, **context: Any) -> Any:
        """Called when the job raises an unrecoverable exception.

        Args:
            job_id: UUID of the failed job.
            exc_type: The exception's fully qualified class name, ``module.QualName``;
                a builtin's bare name, ``ValueError``.
            exc_code: The error's loom code, ``None`` for an error that is not
                a :class:`~loom.core.errors.CodedError`. Never its message.
            **context: Original dispatch payload forwarded as keyword args.
        """


_NOTIFY_PARAMETERS = frozenset({"factory", "callback_type", "outcome"})
_HOOK_ARGUMENTS = frozenset({"job_id", "result", "exc_type", "exc_code"})


class CallbackOutcome(StrEnum):
    """How a job ended, naming the :class:`JobCallback` hook it calls."""

    SUCCESS = "success"
    FAILURE = "failure"

    def hook(self, callback: object) -> Callable[..., Any]:
        """Return the hook of *callback*, an instance or its class, that this outcome calls.

        Args:
            callback: A :class:`JobCallback` or its class.

        Returns:
            Its ``on_success`` or ``on_failure``.
        """
        hook: Callable[..., Any] = getattr(callback, f"on_{self}")
        return hook

    def notify(
        self, factory: UseCaseFactory, callback_type: type[Any], /, **arguments: Any
    ) -> Coroutine[Any, Any, None]:
        """Run this outcome's callback in an execution as the acting caller.

        Await the returned coroutine to run the hook. A constructor ``Caller()``
        and a handle fail closed when no caller acts.

        Args:
            factory: Builds the callback with its dependencies.
            callback_type: The :class:`JobCallback` class to build.
            **arguments: The hook's keyword arguments: ``job_id``, then
                ``result`` or ``exc_type`` and ``exc_code``, then the dispatch
                payload.

        Raises:
            DelegationExpired: Past the caller's deadline.
            TypeError: At the call, if a forwarded keyword is named ``factory``,
                ``callback_type`` or ``outcome``.
        """
        for name in arguments:
            if name in _NOTIFY_PARAMETERS:
                raise TypeError(f"notify() got multiple values for argument {name!r}")
        return self._call_hook(factory, callback_type, arguments)

    async def _call_hook(
        self, factory: UseCaseFactory, callback_type: type[Any], arguments: Mapping[str, Any]
    ) -> None:
        with ExecutionScope(IdentityContext.current().caller, what=callback_type.__qualname__):
            reply = self.hook(factory.build(callback_type))(**arguments)
            if reply is not None and inspect.isawaitable(reply):
                await reply


class DispatchableCallbacks:
    """The callbacks a dispatch may attach, and the payload it may carry with one.

    Args:
        discovered: The callback classes the scan found.
    """

    def __init__(self, discovered: Collection[type[JobCallback]]) -> None:
        self._discovered = frozenset(discovered)

    @classmethod
    def any(cls) -> DispatchableCallbacks:
        """The callbacks of a service built by hand: any class may be attached."""
        return ANY_CALLBACKS

    def refuse(
        self, payload: Mapping[str, object], *callback_types: type[JobCallback] | None
    ) -> None:
        """Refuse a dispatch attaching an undiscovered callback or a payload naming a hook argument.

        The payload reaches the hooks as keyword arguments beside ``job_id``,
        ``result``, ``exc_type`` and ``exc_code``.

        Args:
            payload: The payload of the dispatch.
            *callback_types: The callbacks the dispatch attaches; ``None`` for none.

        Raises:
            InvalidValue: Naming a callback the scan did not find, or each reserved
                key the payload holds when a callback is attached.
        """
        attached = [callback_type for callback_type in callback_types if callback_type is not None]
        if not attached:
            return
        self._refuse_undiscovered(attached)
        reserved = sorted(_HOOK_ARGUMENTS.intersection(payload))
        if reserved:
            raise InvalidValue(
                f"A job payload with a callback cannot hold {', '.join(reserved)}: "
                "the callback hooks receive these arguments"
            )

    def _refuse_undiscovered(self, attached: Sequence[type[JobCallback]]) -> None:
        for callback_type in attached:
            if callback_type not in self._discovered:
                raise InvalidValue(
                    f"Job callback {qualified_name(callback_type)} was "
                    "not discovered: inherit from JobCallback in a package listed in app.packages"
                )


class _AnyCallbacks(DispatchableCallbacks):
    def __init__(self) -> None:
        super().__init__(())

    def _refuse_undiscovered(self, attached: Sequence[type[JobCallback]]) -> None:
        return None


ANY_CALLBACKS = _AnyCallbacks()
"""The callbacks of a service built by hand: any class may be attached."""
