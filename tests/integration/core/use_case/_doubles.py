"""Factory types for use case integration test setup."""

from __future__ import annotations

from collections.abc import Callable
from typing import Protocol

from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel, LoomStruct


class SQLRepositoryModuleFactory(Protocol):
    def __call__(
        self,
        *,
        models: tuple[type[BaseModel], ...] = (),
        logical_models: tuple[type[LoomStruct], ...] = (),
    ) -> Callable[[LoomContainer], None]: ...
