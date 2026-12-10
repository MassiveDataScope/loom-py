"""SQL repository modules for use case integration tests."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from loom.core.di.container import LoomContainer
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.identity import Identity
from loom.core.model import BaseModel, LoomStruct
from loom.core.stores.repository import CursorCodec
from loom.core.stores.sql import CallerBoundSql, SqlQueryResult, SqlQueryService
from loom.core.use_case.use_case import UseCase
from loom.stores.sqlalchemy import build_sqlalchemy_repository_registration_module
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.testing import RepositoryIntegrationHarness
from tests.helpers.sql import FakeSqlExecutor, make_connection_config, make_sql_config

from ._doubles import CompiledRun, SQLRepositoryModuleFactory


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


@pytest.fixture
def fake_executor() -> FakeSqlExecutor:
    """Fresh call-capturing fake executor per test."""
    return FakeSqlExecutor()


@pytest.fixture
def caller_bound(fake_executor: FakeSqlExecutor) -> CallerBoundSql:
    """A ``CallerBoundSql`` over ``fake_executor`` as the 'analytics' connection."""
    config = make_sql_config(analytics=make_connection_config())
    service = SqlQueryService(executors={"analytics": fake_executor}, config=config)
    return CallerBoundSql(service, config)


@pytest.fixture
def run_compiled() -> CompiledRun:
    """Factory running a use case through the real compiler and executor."""

    async def run(
        use_case: UseCase[object, SqlQueryResult], *, identity: Identity, params: dict[str, Any]
    ) -> SqlQueryResult:
        compiler = UseCaseCompiler()
        compiler.compile(type(use_case))
        return await UseCaseExecutor(compiler).execute(use_case, identity=identity, params=params)

    return run
