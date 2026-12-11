"""Factory types for use case integration test setup."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Protocol

from loom.core.di.container import LoomContainer
from loom.core.identity import Identity
from loom.core.model import BaseModel, LoomStruct
from loom.core.stores.sql import SqlQueryResult
from loom.core.use_case.use_case import UseCase


class SQLRepositoryModuleFactory(Protocol):
    def __call__(
        self,
        *,
        models: tuple[type[BaseModel], ...] = (),
        logical_models: tuple[type[LoomStruct], ...] = (),
    ) -> Callable[[LoomContainer], None]: ...


class CompiledRun(Protocol):
    """Compile *use_case* and run it for *identity* with the *params* the caller wrote."""

    async def __call__(
        self,
        use_case: UseCase[object, SqlQueryResult],
        *,
        identity: Identity,
        params: dict[str, Any],
    ) -> SqlQueryResult: ...
