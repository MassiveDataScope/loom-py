"""Unit tests for golden testing utilities."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any, cast

import pytest

from loom.core.command import Command
from loom.core.model import LoomStruct
from loom.core.use_case.use_case import UseCase
from loom.testing.golden import GoldenHarness, _ErrorProxy, _serialize_result

# ---------------------------------------------------------------------------
# Domain fixtures
# ---------------------------------------------------------------------------


class Product(LoomStruct):
    id: int
    name: str


class CreateProductCmd(Command, frozen=True):
    name: str


class IProductRepo:
    pass


class FakeProductRepo:
    async def create(self, cmd: Any) -> Product:
        return Product(id=1, name=cmd.name)

    async def get_by_id(self, obj_id: Any, profile: str = "default") -> Product | None:
        return Product(id=int(obj_id), name="existing")

    async def list_paginated(self, *args: Any, **kwargs: Any) -> Any:
        return []

    async def get_by(
        self,
        field: str,
        value: Any,
        profile: str = "default",
    ) -> Product | None:
        return Product(id=1, name="existing")

    async def exists_by(self, field: str, value: Any) -> bool:
        await asyncio.sleep(0)
        return True

    async def update(self, obj_id: Any, data: Any) -> Product | None:
        return Product(id=int(obj_id), name="updated")

    async def delete(self, obj_id: Any) -> bool:
        return True


class CreateProductUseCase(UseCase[Product, Product]):
    async def execute(self, cmd: CreateProductCmd = ...) -> Product:  # type: ignore[assignment]
        return cast(Product, await self.main_repo.create(cmd))


class SimpleUseCase(UseCase[Any, str]):
    async def execute(self) -> str:
        return "ok"


# ---------------------------------------------------------------------------
# _ErrorProxy
# ---------------------------------------------------------------------------


class TestErrorProxy:
    def test_proxies_normal_attribute(self) -> None:
        repo = FakeProductRepo()
        proxy = _ErrorProxy(repo, {})
        assert getattr(proxy.create, "__func__", None) is getattr(repo.create, "__func__", None)

    @pytest.mark.asyncio
    async def test_raises_configured_error_on_method(self) -> None:
        repo = FakeProductRepo()
        err = RuntimeError("forced")
        proxy = _ErrorProxy(repo, {"create": err})

        with pytest.raises(RuntimeError, match="forced"):
            await proxy.create("anything")

    @pytest.mark.asyncio
    async def test_unaffected_method_still_works(self) -> None:
        repo = FakeProductRepo()
        proxy = _ErrorProxy(repo, {"create": RuntimeError("forced")})
        result = await proxy.get_by_id(1)
        assert result is not None


# ---------------------------------------------------------------------------
# GoldenHarness — inject_repo + run
# ---------------------------------------------------------------------------


class TestGoldenHarnessRun:
    @pytest.mark.asyncio
    async def test_run_simple_headless_use_case(self) -> None:
        harness = GoldenHarness()
        result = await harness.run(SimpleUseCase)
        assert result == "ok"

    @pytest.mark.asyncio
    async def test_run_injects_main_repo(self) -> None:
        harness = GoldenHarness()
        harness.inject_repo(IProductRepo, FakeProductRepo(), model=Product)

        class _GetUseCase(UseCase[Product, Product | None]):
            async def execute(self, product_id: int) -> Product | None:
                return await self.main_repo.get_by_id(product_id)

        result = await harness.run(_GetUseCase, params={"product_id": 42})
        assert result is not None
        assert result.id == 42

    @pytest.mark.asyncio
    async def test_each_run_uses_fresh_container(self) -> None:
        harness = GoldenHarness()
        r1 = await harness.run(SimpleUseCase)
        r2 = await harness.run(SimpleUseCase)
        assert r1 == r2


# ---------------------------------------------------------------------------
# GoldenHarness — force_error / simulate_system_error
# ---------------------------------------------------------------------------


class TestGoldenHarnessErrors:
    @pytest.mark.asyncio
    async def test_force_error_raises_on_method(self) -> None:
        from loom.core.errors import Conflict

        harness = GoldenHarness()
        fake = FakeProductRepo()
        harness.inject_repo(IProductRepo, fake, model=Product)
        harness.force_error(IProductRepo, "get_by_id", Conflict("dup"))

        class _UC(UseCase[Product, Product | None]):
            async def execute(self, product_id: int) -> Product | None:
                return await self.main_repo.get_by_id(product_id)

        with pytest.raises(Conflict):
            await harness.run(_UC, params={"product_id": 1})

    @pytest.mark.asyncio
    async def test_simulate_system_error(self) -> None:
        harness = GoldenHarness()
        harness.inject_repo(IProductRepo, FakeProductRepo(), model=Product)
        harness.simulate_system_error(IProductRepo, "get_by_id")

        class _UC(UseCase[Product, Product | None]):
            async def execute(self, product_id: int) -> Product | None:
                return await self.main_repo.get_by_id(product_id)

        with pytest.raises(SystemError):
            await harness.run(_UC, params={"product_id": 1})


# ---------------------------------------------------------------------------
# GoldenHarness — run_with_baseline
# ---------------------------------------------------------------------------


class TestGoldenHarnessBaseline:
    @pytest.mark.asyncio
    async def test_within_limit_passes(self, tmp_path: Path) -> None:
        harness = GoldenHarness()
        result = await harness.run_with_baseline(
            SimpleUseCase,
            name="simple_ok",
            max_ms=5000.0,
            baseline_dir=tmp_path,
        )
        assert result == "ok"

    @pytest.mark.asyncio
    async def test_writes_baseline_file(self, tmp_path: Path) -> None:
        harness = GoldenHarness()
        await harness.run_with_baseline(
            SimpleUseCase,
            name="simple_baseline",
            max_ms=5000.0,
            baseline_dir=tmp_path,
        )
        baseline_file = tmp_path / "simple_baseline.json"
        assert baseline_file.exists()
        data = baseline_file.read_text()
        assert "elapsed_ms" in data
        assert "max_ms" in data

    @pytest.mark.asyncio
    async def test_exceeds_limit_raises(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        import time as _time_module

        call_count = 0

        def _fake_perf_counter() -> float:
            nonlocal call_count
            call_count += 1
            return 0.0 if call_count == 1 else 10.0

        monkeypatch.setattr(_time_module, "perf_counter", _fake_perf_counter)

        harness = GoldenHarness()
        with pytest.raises(AssertionError, match="baseline exceeded"):
            await harness.run_with_baseline(
                SimpleUseCase,
                name="slow",
                max_ms=1.0,
                baseline_dir=tmp_path,
            )


# ---------------------------------------------------------------------------
# _serialize_result
# ---------------------------------------------------------------------------


class TestSerializeResult:
    def test_struct_converted_to_builtins(self) -> None:
        p = Product(id=1, name="x")
        assert _serialize_result(p) == {"id": 1, "name": "x"}

    def test_plain_value_returned_as_is(self) -> None:
        assert _serialize_result("hello") == "hello"
        assert _serialize_result(42) == 42

    def test_dict_returned_as_is(self) -> None:
        d = {"a": 1}
        assert _serialize_result(d) is d
