"""``verify()`` keeps its checks and compiles every registered class; ``build`` compiles none."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.di.compiler import SupplierCompiler
from loom.core.di.container import LoomContainer
from loom.core.di.graph import DependencyGraphError
from loom.core.di.scope import Scope
from loom.core.model import LoomStruct
from loom.core.stores.repository import Listable
from loom.core.stores.repository.registration import classify_key
from loom.core.use_case.errors import UnservedModelError
from loom.core.use_case.factory import UseCaseFactory, main_repository
from loom.core.use_case.use_case import UseCase
from tests.unit.core.doubles import AcmeClock


class AcmeItem(LoomStruct):
    id: int


class AcmeItemRepo:
    pass


class AcmeTick:
    def __init__(self, clock: AcmeClock) -> None:
        self.clock = clock


class AcmeListItems(UseCase[AcmeItem, str, Listable[AcmeItem]]):
    async def execute(self, **kwargs: Any) -> str:
        return "ok"


class TestConstructionVerify:
    def test_no_build_compiles_after_verify(
        self, monkeypatch: pytest.MonkeyPatch, mapped_repository: LoomContainer
    ) -> None:
        mapped_repository.register(AcmeClock, AcmeClock, scope=Scope.APPLICATION)
        mapped_repository.register_alias(Listable[AcmeItem], AcmeItemRepo)
        factory = UseCaseFactory(mapped_repository)
        factory.register(AcmeTick)
        factory.register(AcmeListItems)
        compiles: list[type[Any]] = []
        plan = SupplierCompiler.plan

        def counting(compiler: SupplierCompiler, cls: type[Any]) -> Any:
            compiles.append(cls)
            return plan(compiler, cls)

        monkeypatch.setattr(SupplierCompiler, "plan", counting)

        factory.verify()
        for _ in range(3):
            factory.build(AcmeTick)
            factory.build(AcmeListItems)

        assert compiles == [AcmeTick, AcmeListItems]

    def test_verify_names_the_path_to_a_missing_key(self) -> None:
        factory = UseCaseFactory(LoomContainer(classify_key=classify_key, implicit=main_repository))
        factory.register(AcmeTick)

        with pytest.raises(DependencyGraphError) as caught:
            factory.verify()

        assert str(caught.value) == "AcmeTick -> clock: AcmeClock: no binding is registered for it"

    def test_verify_names_a_main_repository_lacking_its_capability(
        self, mapped_repository: LoomContainer
    ) -> None:
        factory = UseCaseFactory(mapped_repository)
        factory.register(AcmeListItems)

        with pytest.raises(
            DependencyGraphError,
            match=r"^AcmeListItems: main_repo: Listable\[AcmeItem\] "
            r"is not served by the repository of AcmeItem$",
        ):
            factory.verify()

    def test_verify_refuses_an_unmapped_main_repository_before_compiling(self) -> None:
        factory = UseCaseFactory(LoomContainer(classify_key=classify_key, implicit=main_repository))
        factory.register(AcmeListItems)

        with pytest.raises(UnservedModelError):
            factory.verify()

    def test_a_main_repository_lacking_its_capability_still_builds_unverified(
        self, mapped_repository: LoomContainer
    ) -> None:
        built = UseCaseFactory(mapped_repository).build(AcmeListItems)

        assert isinstance(built.main_repo, AcmeItemRepo)
