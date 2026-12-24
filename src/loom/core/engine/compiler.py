from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any, Final, get_args, get_origin

from loom.core.engine.compilable import Compilable
from loom.core.engine.errors import CompilationError
from loom.core.engine.events import EventKind, ExecutionEvent
from loom.core.engine.execution_observer import ExecutionObserver, NullExecutionObserver
from loom.core.engine.plan import (
    CallerBinding,
    CommandStep,
    DeliveryBinding,
    ExecutionPlan,
    ExistsStep,
    InputBinding,
    LoadStep,
    ParamBinding,
    QueryBinding,
)
from loom.core.engine.signature import ExecuteParameter, ExecuteSignature
from loom.core.errors import UnsupportedBoundaryType
from loom.core.execution import ExecutionBinding
from loom.core.job.job import Job
from loom.core.log_names import LogEvent, LogField, LogKey, ValueKind
from loom.core.model import loom_type
from loom.core.model.inference import resolve_type_hints
from loom.core.model.introspection import ModelDeclaration
from loom.core.stores.catalog import StoreKey
from loom.core.stores.repository.capabilities import (
    BulkCreatable,
    Countable,
    Creatable,
    Deletable,
    FieldReadable,
    Listable,
    Readable,
    RepoFor,
    Updatable,
)
from loom.core.use_case.joined import joined_repository
from loom.core.use_case.kinds import AGENT, MCP
from loom.core.use_case.markers import (
    LookupKind,
    SourceKind,
    _AgentMarker,
    _CallerMarker,
    _DeliveryMarker,
    _ElevableMarker,
    _ExistsMarker,
    _InputMarker,
    _LoadByIdMarker,
    _LoadMarker,
    _McpMarker,
    _QueryMarker,
)

_log = logging.getLogger(__name__)


class CompilerEvent(LogEvent):
    """What the compiler logs."""

    USE_CASE_COMPILED = "loom.compiler.use_case_compiled"


class CompilerKey(LogKey):
    """The fields of a compiler record."""

    DETECTED = "loom.compiler.detected", ValueKind.ARRAY
    COMPUTES = "loom.compiler.computes", ValueKind.NUMBER
    RULES = "loom.compiler.rules", ValueKind.NUMBER
    STEPS = "loom.compiler.steps", ValueKind.NUMBER


@dataclass
class _SignatureBindings:
    """Mutable accumulator filled while walking an ``execute`` signature.

    Keeps the per-parameter dispatch to a single argument instead of one
    positional accumulator per binding kind.
    """

    param_bindings: list[ParamBinding] = field(default_factory=list)
    load_steps: list[LoadStep] = field(default_factory=list)
    exists_steps: list[ExistsStep] = field(default_factory=list)
    execution_bindings: list[ExecutionBinding] = field(default_factory=list)
    input_binding: InputBinding | None = None
    caller_binding: CallerBinding | None = None
    delivery_binding: DeliveryBinding | None = None
    query_binding: QueryBinding | None = None
    detected: list[str] = field(default_factory=list)
    names: set[str] = field(default_factory=set)


class UseCaseCompiler:
    """Compiles UseCase subclasses into immutable ExecutionPlans at startup.

    Inspects the ``execute`` signature exactly once per class, validates
    structural constraints, and caches the resulting plan.

    No reflection occurs after compilation — the plan drives all runtime
    execution via ``UseCaseExecutor``.

    Args:
        execution_observer: Optional execution observer. When provided, receives
            ``COMPILE_START`` and ``COMPILE_DONE`` events.

    Example::

        compiler = UseCaseCompiler(execution_observer=my_adapter)
        plan = compiler.compile(UpdateUserUseCase)
    """

    def __init__(
        self,
        execution_observer: ExecutionObserver | None = None,
    ) -> None:
        self._cache: dict[type[Any], ExecutionPlan] = {}
        self._execution_observer: ExecutionObserver = (
            NullExecutionObserver() if execution_observer is None else execution_observer
        )

    def compile(self, use_case_type: type[Compilable]) -> ExecutionPlan:
        """Return the ExecutionPlan for ``use_case_type``, compiling if needed.

        Compilation is idempotent: calling this method multiple times with
        the same class returns the cached plan without re-inspection.
        Accepts any class satisfying the :class:`~loom.core.engine.compilable.Compilable`
        protocol — both ``UseCase`` and ``Job`` subclasses are valid.

        Args:
            use_case_type: Concrete compilable class to compile.

        Returns:
            Immutable ExecutionPlan.

        Raises:
            CompilationError: If the signature violates structural constraints.
        """
        if use_case_type in self._cache:
            return self._cache[use_case_type]
        plan = self._build_plan(use_case_type)
        self._cache[use_case_type] = plan
        return plan

    def get_plan(self, use_case_type: type[Compilable]) -> ExecutionPlan | None:
        """Return the cached plan for ``use_case_type``, or ``None``.

        Args:
            use_case_type: UseCase subclass to look up.

        Returns:
            Cached ExecutionPlan if compiled, otherwise ``None``.
        """
        return self._cache.get(use_case_type)

    def _build_plan(self, use_case_type: type[Compilable]) -> ExecutionPlan:
        uc_name = use_case_type.__qualname__
        self._execution_observer.on_event(
            ExecutionEvent(kind=EventKind.COMPILE_START, use_case_name=uc_name)
        )

        bindings = self._inspect_execute(use_case_type)
        read_only = bool(getattr(use_case_type, "read_only", False))
        declaration = _UseCaseDeclaration(use_case_type)
        compute_steps = tuple(CommandStep.from_callable(fn) for fn in use_case_type.computes)
        rule_steps = tuple(CommandStep.from_callable(fn) for fn in use_case_type.rules)
        self._refuse_unreadable_steps(use_case_type, "computes", compute_steps, bindings)
        self._refuse_unreadable_steps(use_case_type, "rules", rule_steps, bindings)

        total = (
            len(bindings.load_steps)
            + len(bindings.exists_steps)
            + len(compute_steps)
            + len(rule_steps)
        )
        _log.debug(
            CompilerEvent.USE_CASE_COMPILED,
            extra={
                LogField.USE_CASE: uc_name,
                CompilerKey.DETECTED: bindings.detected,
                CompilerKey.COMPUTES: len(compute_steps),
                CompilerKey.RULES: len(rule_steps),
                CompilerKey.STEPS: total,
            },
        )
        self._execution_observer.on_event(
            ExecutionEvent(kind=EventKind.COMPILE_DONE, use_case_name=uc_name)
        )

        primary = declaration.primary_store
        plan = ExecutionPlan(
            use_case_type=use_case_type,
            param_bindings=tuple(bindings.param_bindings),
            input_binding=bindings.input_binding,
            load_steps=tuple(bindings.load_steps),
            exists_steps=tuple(bindings.exists_steps),
            compute_steps=compute_steps,
            rule_steps=rule_steps,
            read_only=read_only,
            caller_binding=bindings.caller_binding,
            delivery_binding=bindings.delivery_binding,
            execution_bindings=tuple(bindings.execution_bindings),
            query_binding=bindings.query_binding,
            primary=primary,
            joined=declaration.resolve_joined_stores() - {primary},
        )
        use_case_type.__execution_plan__ = plan
        return plan

    def _inspect_execute(self, use_case_type: type[Compilable]) -> _SignatureBindings:
        execute_fn = use_case_type.execute

        if getattr(execute_fn, "__isabstractmethod__", False):
            raise CompilationError(
                f"{use_case_type.__qualname__} must override execute() before it can be compiled"
            )

        bindings = _SignatureBindings()
        for parameter in ExecuteSignature(use_case_type).parameters:
            bindings.names.add(parameter.name)
            self._collect_binding_from_parameter(use_case_type, parameter, bindings)

        bindings.load_steps, bindings.exists_steps = self._readable_lookups(use_case_type, bindings)
        return bindings

    def _collect_binding_from_parameter(
        self,
        use_case_type: type[Compilable],
        parameter: ExecuteParameter,
        bindings: _SignatureBindings,
    ) -> None:
        name, annotation, marker = parameter.name, parameter.binding_annotation, parameter.default

        if isinstance(marker, _InputMarker):
            self._collect_input(use_case_type, name, annotation, bindings)
            return

        if isinstance(marker, _CallerMarker):
            self._collect_caller(use_case_type, name, bindings)
            return

        if isinstance(marker, _DeliveryMarker):
            self._collect_delivery(use_case_type, name, bindings)
            return

        if isinstance(marker, _QueryMarker):
            self._collect_query(use_case_type, name, annotation, bindings)
            return

        if isinstance(marker, _AgentMarker):
            self._collect_execution(ExecutionBinding(name, AGENT, marker, annotation), bindings)
            return

        if isinstance(marker, _McpMarker):
            self._collect_execution(ExecutionBinding(name, MCP, marker, annotation), bindings)
            return

        if isinstance(marker, _ElevableMarker):
            raise CompilationError(
                "declare Elevable(...) in the constructor: "
                "an elevation is a dependency, not an input"
            )

        if isinstance(marker, _LoadByIdMarker):
            bindings.load_steps.append(self._build_load_by_id_step(name, marker))
            bindings.detected.append(f"LoadById: {marker.entity_type.__name__} by {marker.by}")
            return

        if isinstance(marker, _LoadMarker):
            bindings.load_steps.append(self._build_load_step(name, marker))
            bindings.detected.append(
                f"Load: {marker.entity_type.__name__} {marker.against} "
                f"<- {marker.from_kind.value}:{marker.from_name}"
            )
            return

        if isinstance(marker, _ExistsMarker):
            bindings.exists_steps.append(self._build_exists_step(name, marker))
            bindings.detected.append(
                f"Exists: {marker.entity_type.__name__} {marker.against} "
                f"<- {marker.from_kind.value}:{marker.from_name}"
            )
            return

        bindings.param_bindings.append(ParamBinding(name=name, annotation=annotation))

    def _collect_input(
        self,
        use_case_type: type[Compilable],
        name: str,
        annotation: Any,
        bindings: _SignatureBindings,
    ) -> None:
        if bindings.input_binding is not None:
            raise CompilationError(
                f"{use_case_type.__qualname__}.execute: only one Input() parameter is allowed"
            )
        from_payload = getattr(annotation, "from_payload", None)
        if not callable(from_payload):
            raise CompilationError(
                f"{use_case_type.__qualname__}.execute: "
                f"Input() parameter '{name}' type must implement from_payload(payload)"
            )
        bindings.input_binding = InputBinding(name=name, command_type=annotation)
        bindings.detected.append(f"Input: {getattr(annotation, '__name__', repr(annotation))}")

    def _collect_caller(
        self,
        use_case_type: type[Compilable],
        name: str,
        bindings: _SignatureBindings,
    ) -> None:
        if bindings.caller_binding is not None:
            raise CompilationError(
                f"{use_case_type.__qualname__}.execute: only one Caller() parameter is allowed"
            )
        bindings.caller_binding = CallerBinding(name=name)
        bindings.detected.append(f"Caller: {name}")

    def _collect_delivery(
        self,
        use_case_type: type[Compilable],
        name: str,
        bindings: _SignatureBindings,
    ) -> None:
        if bindings.delivery_binding is not None:
            raise CompilationError(
                f"{use_case_type.__qualname__}.execute: only one Delivery() parameter is allowed"
            )
        bindings.delivery_binding = DeliveryBinding(name=name)
        bindings.detected.append(f"Delivery: {name}")

    def _collect_query(
        self,
        use_case_type: type[Compilable],
        name: str,
        annotation: Any,
        bindings: _SignatureBindings,
    ) -> None:
        where = f"{use_case_type.__qualname__}.execute"
        if issubclass(use_case_type, Job):
            raise CompilationError(
                f"{where}: a Job cannot declare Query(); a job is dispatched with plain "
                "parameters, so pass the values it needs as parameters instead"
            )
        if bindings.query_binding is not None:
            raise CompilationError(f"{where}: only one Query() parameter is allowed")
        try:
            loom_type(annotation)
        except UnsupportedBoundaryType as exc:
            raise CompilationError(
                f"{where}: Query() parameter '{name}' must be a strict msgspec.Struct or "
                f"pydantic model: {exc.message}"
            ) from exc
        bindings.query_binding = QueryBinding(name=name, query_type=annotation)
        bindings.param_bindings.append(ParamBinding(name=name, annotation=annotation))
        bindings.detected.append(f"Query: {annotation.__name__} -> {name}")

    @staticmethod
    def _collect_execution(binding: ExecutionBinding, bindings: _SignatureBindings) -> None:
        """Record one ``Agent()`` or ``Mcp()`` parameter, detected as its declaration."""
        bindings.execution_bindings.append(binding)
        bindings.detected.append(f"{binding.declaration!r} -> {binding.name}")

    @staticmethod
    def _build_load_by_id_step(name: str, marker: _LoadByIdMarker[Any]) -> LoadStep:
        return LoadStep(
            name=name,
            entity_type=marker.entity_type,
            source_kind=SourceKind.PARAM,
            source_name=marker.by,
            lookup_kind=LookupKind.BY_ID,
            against="id",
            profile=marker.profile,
            on_missing=marker.on_missing,
            spelling=marker.spelling,
        )

    @staticmethod
    def _build_load_step(name: str, marker: _LoadMarker[Any]) -> LoadStep:
        return LoadStep(
            name=name,
            entity_type=marker.entity_type,
            source_kind=marker.from_kind,
            source_name=marker.from_name,
            lookup_kind=LookupKind.BY_FIELD,
            against=marker.against,
            profile=marker.profile,
            on_missing=marker.on_missing,
            spelling=marker.spelling,
        )

    @staticmethod
    def _build_exists_step(name: str, marker: _ExistsMarker[Any]) -> ExistsStep:
        return ExistsStep(
            name=name,
            entity_type=marker.entity_type,
            source_kind=marker.from_kind,
            source_name=marker.from_name,
            against=marker.against,
            on_missing=marker.on_missing,
            spelling=marker.spelling,
        )

    @staticmethod
    def _readable_lookups(
        use_case_type: type[Compilable], bindings: _SignatureBindings
    ) -> tuple[list[LoadStep], list[ExistsStep]]:
        """Return the load and exists steps, each reading its value from a parameter or ``Input()``.

        Raises:
            CompilationError: When a lookup names a missing parameter, command field or
                column, or the command with no ``Input()`` parameter.
        """
        param_names = {pb.name for pb in bindings.param_bindings}
        binding = bindings.input_binding
        command = None if binding is None else binding.name
        command_type = None if binding is None else binding.command_type
        for step in (*bindings.load_steps, *bindings.exists_steps):
            problem = step.problem(param_names, command_type)
            if problem is not None:
                raise CompilationError(
                    f"{use_case_type.__qualname__}.execute: "
                    f"{step.spelling} {step.entity_type.__name__}: {problem}"
                )
        return (
            [step.reading(command) for step in bindings.load_steps],
            [step.reading(command) for step in bindings.exists_steps],
        )

    @staticmethod
    def _refuse_unreadable_steps(
        use_case_type: type[Compilable],
        declared: str,
        steps: tuple[CommandStep, ...],
        bindings: _SignatureBindings,
    ) -> None:
        """Refuse computes or rules that would never run, or that read what does not exist.

        Raises:
            CompilationError: When ``execute`` has no ``Input()``, or a step reads a
                missing command field or parameter.
        """
        if not steps:
            return
        if bindings.input_binding is None:
            raise CompilationError(
                f"{use_case_type.__qualname__} declares {declared} but execute has no Input(), "
                "so they would never run"
            )
        for step in steps:
            problem = step.problem(bindings.input_binding.command_type, bindings.names)
            if problem is not None:
                raise CompilationError(f"{use_case_type.__qualname__}.{declared}: {problem}")


_REPOSITORY_CONTRACTS: Final = frozenset(
    {
        Readable,
        FieldReadable,
        Creatable,
        BulkCreatable,
        Updatable,
        Deletable,
        Listable,
        Countable,
        RepoFor,
    }
)


@dataclass(frozen=True, slots=True)
class _UseCaseDeclaration:
    """The store declarations of a use case or job."""

    use_case_type: type[Compilable]

    @property
    def primary_store(self) -> StoreKey:
        """The ``__store__`` of the use case's main model, else its own, else the default store.

        Raises:
            CompilationError: When it declares ``__store__`` beside a main model.
        """
        model = getattr(self.use_case_type, "__loom_main_model__", None)
        if model is None:
            return ModelDeclaration(self.use_case_type).store
        if hasattr(self.use_case_type, "__store__"):
            raise CompilationError(
                f"{self.use_case_type.__qualname__} declares __store__ but writes to the store of "
                f"its main model {model.__name__}; remove __store__"
            )
        return ModelDeclaration(model).store

    def resolve_joined_stores(self) -> frozenset[StoreKey]:
        """The stores of the ``Joined[...]`` repositories the constructor injects.

        Raises:
            CompilationError: When a ``Joined[...]`` repository annotation names
                no model, so its store is unknown.
        """
        hints = resolve_type_hints(self.use_case_type.__init__, include_extras=True)
        stores: set[StoreKey] = set()
        for name, hint in hints.items():
            repository = joined_repository(hint)
            if repository is None:
                continue
            args = get_args(repository)
            model = args[0] if len(args) == 1 else None
            contract = get_origin(repository) in _REPOSITORY_CONTRACTS
            if not (
                contract
                and isinstance(model, type)
                and ModelDeclaration(model).loom_model is not None
            ):
                raise CompilationError(
                    f"{self.use_case_type.__qualname__}.__init__: {name}: Joined[{repository!r}] "
                    "must wrap a repository annotation naming its model, such as "
                    "Joined[RepoFor[Model]]"
                )
            stores.add(ModelDeclaration(model).store)
        return frozenset(stores)
