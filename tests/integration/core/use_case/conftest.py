"""SQL repository modules for use case integration tests."""

from __future__ import annotations

from collections.abc import Callable

import pytest

from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel, LoomStruct
from loom.core.stores.repository import CursorCodec
from loom.stores.sqlalchemy import build_sqlalchemy_repository_registration_module
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.testing import RepositoryIntegrationHarness

from ._doubles import SQLRepositoryModuleFactory


@pytest.fixture
def sql_repository_module(
    integration_context: RepositoryIntegrationHarness, ephemeral_cursor_codec: CursorCodec
) -> SQLRepositoryModuleFactory:
    def build(
        *,
        models: tuple[type[BaseModel], ...] = (),
        logical_models: tuple[type[LoomStruct], ...] = (),
    ) -> Callable[[LoomContainer], None]:
        return build_sqlalchemy_repository_registration_module(
            integration_context.session_manager,
            models,
            logical_models=logical_models,
            cursor_codec=ephemeral_cursor_codec,
            repository_type=SQLAlchemyRepository,
        )

    return build
