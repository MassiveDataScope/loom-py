from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Generic, TypeVar

from loom.core.job.policy import Backoff
from loom.core.use_case.compute import ComputeFn
from loom.core.use_case.rule import RuleFn

if TYPE_CHECKING:
    from loom.core.engine.plan import ExecutionPlan

ResultT = TypeVar("ResultT")


class Job(ABC, Generic[ResultT]):
    """Base class for all distributable units of work.

    ``Job`` is independent of ``UseCase`` — it does not inherit from it.
    The compiler and factory operate on ``__execution_plan__`` and
    ``execute()`` by duck typing, so they support ``Job`` without changes,
    except that the compiler refuses a ``Query()`` parameter on a ``Job``: a
    job is dispatched with primitive parameters.

    Subclass and implement ``execute`` with any typed signature.  The method
    may be ``async def`` or a plain ``def``; the Celery runner detects the
    kind via ``inspect.iscoroutinefunction`` at registration time.

    Class attributes ``computes`` and ``rules`` declare the pre-execution
    pipeline, identical in semantics to ``UseCase``.  Routing ClassVars
    (``__input_queue__``, ``__retry__``, etc.) control how Celery dispatches
    and executes the task.  They can be overridden per subclass or at
    runtime via ``JobConfig`` without affecting sibling ``Job`` classes.

    Attributes:
        __execution_plan__: Compiled plan, populated once by the compiler.
        computes: Compute transformations applied before rule checks.
        rules: Rule validations applied after computes.
        __input_queue__: The queue this job is read from. Defaults to ``"default"``.
        __output_queues__: The queues this job sends other jobs to. It sends
            nothing by itself: the deploy manifest publishes it, so a
            deployment grants each function only those. Leave out the job's
            own queue.
        __retry__: The job's backoff between attempts; ``None`` takes the loom
            default. The attempt limit is never declared here: it comes from
            ``jobs.<Job>.retry.max_attempts`` or ``jobs.defaults.retry.max_attempts``.
        __countdown__: Delay in seconds before the task is first executed.
        __timeout__: Soft time limit in seconds; ``None`` means no limit.
        __priority__: Celery task priority (0 = lowest, 9 = highest for most
            brokers).
        __group_by__: The job's ordering key: the payload field whose value
            groups its messages, delivered in order within a group. SQS maps
            it to the FIFO ``MessageGroupId``; required on a FIFO queue,
            ``None`` elsewhere.

    Example::

        class SendWelcomeEmailJob(Job[None]):
            __input_queue__ = "email"
            __retry__ = Backoff(first_s=10, factor=3, max_s=600)

            def __init__(self, mailer: MailerPort) -> None:
                self._mailer = mailer

            async def execute(self, user_id: int, email: str) -> None:
                await self._mailer.send_welcome(user_id, email)
    """

    __execution_plan__: ClassVar[ExecutionPlan | None] = None
    computes: ClassVar[Sequence[ComputeFn[Any]]] = ()
    rules: ClassVar[Sequence[RuleFn]] = ()

    __input_queue__: ClassVar[str] = "default"
    __output_queues__: ClassVar[tuple[str, ...]] = ()
    __retry__: ClassVar[Backoff | None] = None
    __countdown__: ClassVar[int] = 0
    __timeout__: ClassVar[int | None] = None
    __priority__: ClassVar[int] = 0
    __group_by__: ClassVar[str | None] = None

    def __init_subclass__(cls, **kwargs: Any) -> None:
        """Refuse a retired declaration, or a queue declaration loom would misread.

        Raises:
            TypeError: When the class declares the retired ``__queue__``, which
                would leave the job on the default queue, or the retired
                ``__retries__``, which would leave it with the default attempts,
                or an ``__output_queues__`` that is not a tuple of queue names.
        """
        super().__init_subclass__(**kwargs)
        if "__queue__" in cls.__dict__:
            raise TypeError(f"{cls.__qualname__}.__queue__ is now __input_queue__: rename it")
        if hasattr(cls, "__retries__"):
            raise TypeError(
                f"{cls.__qualname__}.__retries__ is retired: remove it and set "
                f"jobs.{cls.__name__}.retry.max_attempts, which counts the first attempt"
            )
        if not isinstance(cls.__output_queues__, tuple):
            raise TypeError(
                f"{cls.__qualname__}.__output_queues__ must be a tuple of queue names, "
                f"not {type(cls.__output_queues__).__name__}"
            )
        for queue in cls.__output_queues__:
            if not isinstance(queue, str) or not queue:
                raise TypeError(
                    f"{cls.__qualname__}.__output_queues__ holds {queue!r}, which is no queue name"
                )

    @abstractmethod
    def execute(self, *args: Any, **kwargs: Any) -> Any:
        """Execute the job logic.

        Override with an explicit typed signature.  The compiler inspects
        this method once at startup to build the ``ExecutionPlan``.

        The method may be ``async def`` or a plain ``def``.  Celery runners
        use ``inspect.iscoroutinefunction`` to choose the right execution
        path.

        Returns:
            The result of the job.  Type is fixed by the ``ResultT``
            generic parameter of the subclass.
        """
        ...
