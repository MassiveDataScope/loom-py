from __future__ import annotations

import inspect
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from graphlib import CycleError, TopologicalSorter
from typing import Any, Protocol, Self

from loom.core.errors import InternalError, InvalidType, InvalidValue
from loom.core.model.projection import PROJECTION_DEFAULT_MISSING, Projection

PROJECTION_DEP_PREFIX = "projection:"


class BatchProjectionLoader(Protocol):
    async def load_many(
        self,
        backend_context: Any,
        parent_ids: Sequence[object],
    ) -> Mapping[object, Any]: ...


class MemoryProjectionLoader(Protocol):
    def load_from_object(
        self,
        obj: Any,
        context: Mapping[str, Any] | None = None,
    ) -> Any: ...


@dataclass(frozen=True, slots=True)
class ProjectionStep:
    """A projection and the loader selected for its execution."""

    name: str
    projection: Projection
    prefer_memory: bool
    loader: Any

    @classmethod
    def from_projection(cls, name: str, projection: Projection) -> Self:
        """Resolve a loader, preferring its memory path when available.

        Raises:
            InvalidType: If the loader supports neither execution path.
        """
        step = cls._resolve(name, projection)
        step._validate_loader()
        return step

    @classmethod
    def _resolve(cls, name: str, projection: Projection) -> Self:
        loader = projection.loader
        return cls(name, projection, _has_declared_callable(loader, "load_from_object"), loader)

    def _validate_loader(self) -> None:
        if not self.prefer_memory and not _has_declared_callable(self.loader, "load_many"):
            raise InvalidType(
                f"Projection '{self.name}': loader must implement "
                "'load_from_object' or 'load_many'. "
                f"Got {type(self.loader).__name__}. Use CountLoader/ExistsLoader/JoinFieldsLoader "
                f"and call compile_all() before creating a repository."
            )

    def dependencies_among(
        self, names: frozenset[str], *, key: str | None = None
    ) -> frozenset[str]:
        """Return known dependencies, excluding the graph key or the step's name."""
        own_name = self.name if key is None else key
        dependencies: set[str] = set()
        for raw_dep in self.projection.depends_on:
            name = raw_dep.removeprefix(PROJECTION_DEP_PREFIX)
            if name in names and name != own_name:
                dependencies.add(name)
        return frozenset(dependencies)


@dataclass(frozen=True, slots=True)
class ProjectionPlan:
    """Compiled projection execution plan grouped by dependency levels."""

    levels: tuple[tuple[ProjectionStep, ...], ...]

    @classmethod
    def from_projections(cls, projections: Mapping[str, Projection]) -> Self:
        """Resolve loaders and compile dependency levels.

        Raises:
            InvalidType: If a loader supports neither execution path.
            CycleError: If dependencies form a cycle and all loaders are valid.
        """
        steps = {name: ProjectionStep._resolve(name, proj) for name, proj in projections.items()}
        try:
            plan = cls.from_steps(steps)
        except CycleError as error:
            cycle = error
        else:
            for level in plan.levels:
                for step in level:
                    step._validate_loader()
            return plan

        for step in steps.values():
            step._validate_loader()
        raise cycle

    @classmethod
    def from_steps(cls, steps: Mapping[str, ProjectionStep]) -> Self:
        """Group pre-resolved steps into dependency levels using their mapping keys.

        Raises:
            CycleError: If dependencies form a cycle.
        """
        if not steps:
            return cls(levels=())

        names = frozenset(steps)
        sorter: TopologicalSorter[str] = TopologicalSorter()
        for name, step in steps.items():
            sorter.add(name, *step.dependencies_among(names, key=name))

        sorter.prepare()
        levels: list[tuple[ProjectionStep, ...]] = []
        while sorter.is_active():
            ready = sorter.get_ready()
            if not ready:
                raise InvalidValue("Projection dependency cycle detected")
            levels.append(tuple(steps[name] for name in ready))
            sorter.done(*ready)
        return cls(levels=tuple(levels))

    async def execute(
        self,
        objs: Sequence[Any],
        *,
        id_attr: str,
        backend_context: Any | None,
    ) -> dict[int, dict[str, Any]]:
        """Compute projection values by object index, running backend steps first per level.

        Args:
            objs: Objects to project over.
            id_attr: Attribute name of the primary key on each object.
            backend_context: Context passed to batch loaders, or None for memory-only plans.

        Raises:
            InternalError: If a step needs a backend context and none was supplied.
        """
        if not objs or not self.levels:
            return {}

        run = _ProjectionRun(
            objs=objs,
            parent_ids=[getattr(obj, id_attr) for obj in objs],
            backend_context=backend_context,
            values_by_index={index: {} for index in range(len(objs))},
        )
        for level in self.levels:
            await run.run_level(level)
        return run.values_by_index


@dataclass(slots=True)
class _ProjectionRun:
    """The values one execution has computed so far, by object index."""

    objs: Sequence[Any]
    parent_ids: Sequence[object]
    backend_context: Any | None
    values_by_index: dict[int, dict[str, Any]]

    async def run_level(self, level: tuple[ProjectionStep, ...]) -> None:
        backend = [step for step in level if not step.prefer_memory]
        memory = [step for step in level if step.prefer_memory]
        if backend and self.backend_context is None:
            raise InternalError(f"Projection '{backend[0].name}' requires backend context")
        await self._load_from_backend(backend)
        self._compute_in_memory(memory)

    async def _load_from_backend(self, steps: Sequence[ProjectionStep]) -> None:
        for step in steps:
            rows = await step.loader.load_many(self.backend_context, self.parent_ids)
            self._merge_rows(step, rows)

    def _compute_in_memory(self, steps: Sequence[ProjectionStep]) -> None:
        if not steps:
            return
        for index, obj in enumerate(self.objs):
            row_context = self.values_by_index[index]
            for step in steps:
                computed = step.loader.load_from_object(obj, row_context)
                row_context[step.name] = computed

    def _merge_rows(self, step: ProjectionStep, rows: Mapping[object, Any]) -> None:
        default = step.projection.default
        for index, parent_id in enumerate(self.parent_ids):
            loaded = rows.get(parent_id, PROJECTION_DEFAULT_MISSING)
            if loaded is PROJECTION_DEFAULT_MISSING:
                if default is PROJECTION_DEFAULT_MISSING:
                    continue
                loaded = default
            self.values_by_index[index][step.name] = loaded


def _has_declared_callable(obj: Any, attr_name: str) -> bool:
    try:
        candidate = inspect.getattr_static(obj, attr_name)
    except AttributeError:
        return False
    return callable(candidate)
