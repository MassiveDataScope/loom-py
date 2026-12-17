"""Unit tests for ApplicationInvoker and UseCaseRegistry."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from loom.core.bootstrap import Kernel
from loom.core.command import Command
from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel, ColumnField
from loom.core.use_case import Input, UseCase
from loom.core.use_case.invoker import ApplicationInvoker
from loom.core.use_case.keys import use_case_key
from loom.core.use_case.registry import UseCaseRegistry
from loom.rest.autocrud import GeneratedCrud


class InvokerItem(BaseModel):
    __tablename__ = "test_invoker_item"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField()


class _EchoInput(Command):
    value: str


@use_case_key("demo.echo")
class _EchoUseCase(UseCase[Any, str]):
    async def execute(self, cmd: _EchoInput = Input()) -> str:
        return cmd.value


@use_case_key("demo.dup")
class _DupA(UseCase[Any, str]):
    async def execute(self) -> str:
        return "a"


@use_case_key("demo.dup")
class _DupB(UseCase[Any, str]):
    async def execute(self) -> str:
        return "b"


class TestUseCaseInvoker:
    def test_registry_build_raises_on_duplicate_keys(self) -> None:
        with pytest.raises(ValueError, match="Duplicate use-case key"):
            UseCaseRegistry.build([_DupA, _DupB])

    @pytest.mark.asyncio
    async def test_invoke_and_invoke_name_work_with_registry(self) -> None:
        runtime = Kernel.create(
            config=object(),
            use_cases=[_EchoUseCase],
        )

        result_by_type = await runtime.invoker.invoke(_EchoUseCase, payload={"value": "ok"})
        result_by_name = await runtime.invoker.invoke_name("demo.echo", payload={"value": "ok2"})

        assert result_by_type == "ok"
        assert result_by_name == "ok2"
        assert runtime.registry.has("demo.echo")

    @pytest.mark.asyncio
    async def test_entity_facade_invokes_autocrud_create_and_update(
        self, invoker_repository: Callable[[LoomContainer], None]
    ) -> None:
        auto = GeneratedCrud(InvokerItem).use_cases()
        runtime = Kernel.create(
            config=object(),
            use_cases=[auto["create"], auto["update"], auto["get"]],
            modules=[invoker_repository],
        )

        app = runtime.container.resolve(ApplicationInvoker)
        entity = app.entity(InvokerItem)

        created = await entity.create(payload={"name": "first"})
        assert created.name == "first"

        updated = await entity.update(params={"id": created.id}, payload={"name": "second"})
        assert updated.name == "second"

        loaded = await entity.get(params={"id": created.id})
        assert loaded.name == "second"

    @pytest.mark.asyncio
    async def test_invoke_name_raises_for_missing_key(self) -> None:
        runtime = Kernel.create(config=object(), use_cases=[_EchoUseCase])
        with pytest.raises(KeyError, match=r"not registered.*Kernel\.create\(use_cases=\)"):
            await runtime.invoker.invoke_name("missing:key", payload={})
