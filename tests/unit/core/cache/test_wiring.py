"""Test container registration of cache gateways, decorators, and binders."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import Any

import msgspec
import pytest
from aiocache import caches

from loom.core.cache import CacheConfig, CachedCalls, CachedRepository, cache_call
from loom.core.cache.calls import AsyncCallable, _ConfiguredCalls, _UnconfiguredCalls
from loom.core.cache.event import CacheEvent, CacheKey
from loom.core.cache.keys import call_key
from loom.core.cache.wiring import CacheGateways, CacheRegistration
from loom.core.config import ConfigContext, ConfigError
from loom.core.di.container import LoomContainer, ResolutionError
from loom.core.errors import InvalidType
from loom.core.stores.repository import RepositoryDecorator
from loom.core.stores.repository.capabilities import Listable, Readable
from loom.testing import make
from tests.helpers.composition import SERIALIZED_BACKEND
from tests.helpers.loggers import CapturedLog

from ._doubles import (
    AcmeCacheWidget,
    AcmeVaultCustomer,
    AcmeVaultInvoice,
    AcmeVaultReceipt,
    AcmeVaultRegion,
    AcmeVaultStatement,
    CachedRowsRepository,
    CachedWidgetRepository,
    CodeWidget,
    PagedCustomerRepository,
    PlainCodeWidgetRepository,
    ReadOnlyWidgetRepository,
    RowsRepository,
    SpyBuilder,
    WidgetUpdate,
    enlisted_write,
)

Module = Callable[[LoomContainer], None]


class _Tagged:
    """What a user-registered decorator returns."""

    def __init__(self, repository: Any) -> None:
        self.repository = repository


class _TaggingDecorator:
    """User-registered decorator whose class name the warning must report."""

    def __call__(self, repository: Any) -> Any:
        return _Tagged(repository)


def _container(*modules: Module) -> LoomContainer:
    container = LoomContainer()
    for module in modules:
        module(container)
    return container


def _in_either_order(first: Module, second: Module, cache_first: bool) -> LoomContainer:
    return _container(second, first) if cache_first else _container(first, second)


class TestDecoration:
    @pytest.mark.parametrize("cache_first", [False, True], ids=("repository-first", "cache-first"))
    def test_a_marked_repository_is_served_wrapped(
        self, repository_module: Module, cache_first: bool, single_alias: CacheConfig
    ) -> None:
        container = _in_either_order(
            repository_module, CacheRegistration(single_alias), cache_first
        )

        primary = container.resolve_repo(AcmeCacheWidget)

        assert isinstance(primary, CachedRepository)
        assert container.resolve(Readable[AcmeCacheWidget]) is primary
        assert container.resolve(Listable[AcmeCacheWidget]) is primary

    @pytest.mark.parametrize("cache_first", [False, True], ids=("repository-first", "cache-first"))
    def test_an_unmarked_repository_is_served_bare(
        self, repository_module: Module, cache_first: bool, single_alias: CacheConfig
    ) -> None:
        container = _in_either_order(
            repository_module, CacheRegistration(single_alias), cache_first
        )

        primary = container.resolve_repo(CodeWidget)

        assert isinstance(primary, PlainCodeWidgetRepository)
        assert container.resolve(Readable[CodeWidget]) is primary
        assert container.resolve(Listable[CodeWidget]) is primary

    def test_a_decorator_registered_before_the_cache_module_is_kept(
        self, repository_module: Module, single_alias: CacheConfig
    ) -> None:
        container = LoomContainer()
        decorator = _TaggingDecorator()
        container.register_instance(RepositoryDecorator, decorator)
        CacheRegistration(single_alias)(container)
        repository_module(container)

        assert isinstance(container.resolve_repo(AcmeCacheWidget), _Tagged)

    def test_names_the_decorator_that_already_held_the_slot(
        self, caplog: pytest.LogCaptureFixture, single_alias: CacheConfig
    ) -> None:
        container = LoomContainer()
        container.register_instance(RepositoryDecorator, _TaggingDecorator())

        with caplog.at_level(logging.WARNING, logger="loom.core.cache.wiring"):
            CacheRegistration(single_alias)(container)

        assert CapturedLog(caplog).named(CacheEvent.BINDING_KEPT) == [
            {CacheKey.SLOT: "RepositoryDecorator", CacheKey.KEPT_BINDING: "_TaggingDecorator"}
        ]

    def test_two_aliases_open_two_gateways(self, two_aliases: CacheConfig) -> None:
        container = _container(CacheRegistration(two_aliases))

        gateways = container.resolve(CacheGateways)

        assert gateways.counters is not gateways.data
        assert list(gateways.distinct()) == [gateways.data, gateways.counters]
        assert list(gateways.named()) == [
            ("data", gateways.data),
            ("counters", gateways.counters),
        ]

    def test_one_alias_opens_a_single_gateway(self, single_alias: CacheConfig) -> None:
        container = _container(CacheRegistration(single_alias))

        gateways = container.resolve(CacheGateways)

        assert gateways.counters is gateways.data
        assert list(gateways.distinct()) == [gateways.data]
        assert list(gateways.named()) == [("data", gateways.data)]


@pytest.mark.parametrize(
    "repository_module",
    [((AcmeCacheWidget, ReadOnlyWidgetRepository),)],
    ids=("read-only",),
    indirect=True,
)
class TestIncompleteRepository:
    def test_a_wrapper_refuses_to_advertise_capabilities_the_repository_lacks(
        self, incomplete_repository_container: LoomContainer
    ) -> None:
        with pytest.raises(InvalidType, match="ReadOnlyWidgetRepository") as info:
            incomplete_repository_container.resolve_repo(AcmeCacheWidget)

        assert "create" in str(info.value)
        assert "list_paginated" in str(info.value)

    def test_boot_validation_keeps_the_refusal_naming_the_offending_repository(
        self, incomplete_repository_container: LoomContainer
    ) -> None:
        with pytest.raises(ResolutionError) as info:
            incomplete_repository_container.validate()

        refusal = str(info.value.__cause__)
        assert "ReadOnlyWidgetRepository" in refusal
        assert "create" in refusal
        assert "list_paginated" in refusal


class TestInvalidationThroughTheContainer:
    async def test_the_second_read_is_served_from_the_cache(
        self, repository_module: Module, builder: SpyBuilder, two_aliases: CacheConfig
    ) -> None:
        container = _container(repository_module, CacheRegistration(two_aliases))
        wrapped = container.resolve_repo(AcmeCacheWidget)
        inner = builder.built[0]
        assert isinstance(inner, CachedWidgetRepository)

        await wrapped.get_by_id(1)
        await wrapped.get_by_id(1)

        assert inner.get_by_id_calls == 1

    async def test_a_committed_write_sends_the_next_read_through(
        self, repository_module: Module, builder: SpyBuilder, two_aliases: CacheConfig
    ) -> None:
        container = _container(repository_module, CacheRegistration(two_aliases))
        wrapped = container.resolve_repo(AcmeCacheWidget)
        inner = builder.built[0]
        await wrapped.get_by_id(1)

        async with enlisted_write() as channel:
            await wrapped.update(1, make(WidgetUpdate, name="one"))
        await channel.drain(committed=True)
        await wrapped.get_by_id(1)

        assert inner.get_by_id_calls == 2
        assert await caches.get("counters").exists("tag:widget:id:1")
        assert await caches.get("counters").exists("tag:widget:list")
        assert not await caches.get("data").exists("tag:widget:id:1")
        assert not await caches.get("data").exists("tag:widget:list")


@pytest.mark.usefixtures("capture_wiring_warnings")
class TestRepositoryNotConfigured:
    @pytest.mark.parametrize(
        "raw",
        [pytest.param({}, id="absent"), pytest.param({"cache": {"enabled": False}}, id="disabled")],
    )
    def test_boot_warns_once_for_a_marked_class_without_the_section(
        self,
        repository_module: Module,
        caplog: pytest.LogCaptureFixture,
        raw: dict[str, Any],
    ) -> None:
        registration = CacheRegistration.from_context(ConfigContext.from_dict(raw))
        container = _container(repository_module, registration)

        container.validate()

        assert CapturedLog(caplog).levels(CacheEvent.REPOSITORY_NOT_CONFIGURED) == [logging.WARNING]
        (text,) = CapturedLog(caplog).rendered(CacheEvent.REPOSITORY_NOT_CONFIGURED)
        assert "CachedWidgetRepository" in text
        assert isinstance(container.resolve_repo(AcmeCacheWidget), CachedWidgetRepository)

    def test_resolving_after_validate_warns_no_further(
        self,
        repository_module: Module,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        container = _container(repository_module, CacheRegistration(None))
        container.validate()
        caplog.clear()

        container.resolve_repo(AcmeCacheWidget)
        container.resolve(Readable[AcmeCacheWidget])

        assert CapturedLog(caplog).levels(CacheEvent.REPOSITORY_NOT_CONFIGURED) == []

    def test_an_unmarked_class_is_never_announced(
        self,
        repository_module: Module,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        container = _container(repository_module, CacheRegistration(None))
        container.validate()

        announced = CapturedLog(caplog).rendered(CacheEvent.REPOSITORY_NOT_CONFIGURED)
        assert all("PlainCodeWidgetRepository" not in text for text in announced)

    def test_an_enabled_section_wraps_and_stays_quiet(
        self,
        repository_module: Module,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        ctx = ConfigContext.from_dict(
            {"cache": {"aiocache_config": {"default": dict(SERIALIZED_BACKEND)}}}
        )
        container = _container(repository_module, CacheRegistration.from_context(ctx))

        container.validate()

        assert isinstance(container.resolve_repo(AcmeCacheWidget), CachedRepository)
        assert CapturedLog(caplog).levels(CacheEvent.REPOSITORY_NOT_CONFIGURED) == []


class Answer(msgspec.Struct):
    """Return type inside the msgspec grammar, so the call really is cached."""

    text: str


@cache_call(ttl_key="web_search")
async def fetch_answer(query: str) -> Answer:
    """Return an answer built from the cache key's only argument."""
    return make(Answer, text=query)


class _UserCalls(CachedCalls):
    """Binder a user module registered before loom's, which loom must keep."""

    def wrap(self, func: AsyncCallable) -> AsyncCallable:
        return func


class TestCachedCallsBinding:
    def test_a_binder_without_wrap_cannot_be_constructed(self) -> None:
        class IncompleteCalls(CachedCalls):
            pass

        with pytest.raises(TypeError, match=r"\babstract methods? '?wrap'?$"):
            IncompleteCalls()  # type: ignore[abstract]

    @pytest.mark.parametrize(
        "raw",
        [pytest.param({}, id="absent"), pytest.param({"cache": {"enabled": False}}, id="disabled")],
    )
    def test_no_usable_section_binds_the_pass_through(self, raw: dict[str, Any]) -> None:
        container = _container(CacheRegistration.from_context(ConfigContext.from_dict(raw)))

        assert isinstance(container.resolve(CachedCalls), _UnconfiguredCalls)
        assert CachedCalls.of(container) is CachedCalls.of(container)

    def test_a_binder_registered_before_the_cache_module_is_kept(
        self, caplog: pytest.LogCaptureFixture, single_alias: CacheConfig
    ) -> None:
        container = LoomContainer()
        user_calls = _UserCalls()
        container.register_instance(CachedCalls, user_calls)

        with caplog.at_level(logging.WARNING, logger="loom.core.cache.wiring"):
            CacheRegistration(single_alias)(container)

        assert CachedCalls.of(container) is user_calls
        assert CapturedLog(caplog).named(CacheEvent.BINDING_KEPT) == [
            {CacheKey.SLOT: "CachedCalls", CacheKey.KEPT_BINDING: "_UserCalls"}
        ]

    def test_a_custom_decorator_keeps_the_configured_binder(
        self, single_alias: CacheConfig
    ) -> None:
        container = LoomContainer()
        container.register_instance(RepositoryDecorator, _TaggingDecorator())

        CacheRegistration(single_alias)(container)

        assert isinstance(CachedCalls.of(container), _ConfiguredCalls)

    async def test_the_configured_binder_writes_to_the_data_alias(
        self, two_aliases: CacheConfig
    ) -> None:
        container = _container(CacheRegistration(two_aliases))

        answer = await CachedCalls.of(container).wrap(fetch_answer)("q")

        assert answer == make(Answer, text="q")
        # The rendering the binder passes: every value labelled with its
        # qualified type, and the bound arguments as a list of pairs.
        key = call_key(
            module=fetch_answer.__module__,
            qualname=fetch_answer.__qualname__,
            version=1,
            arguments=["builtins.dict", [[["builtins.str", "query"], ["builtins.str", "q"]]]],
        )
        assert await caches.get("data").exists(key)
        assert not await caches.get("counters").exists(key)


class TestTheBinderReportsAnAbandonedLoad:
    async def test_a_failure_with_no_caller_left_is_logged(
        self, caplog: pytest.LogCaptureFixture, single_alias: CacheConfig
    ) -> None:
        container = _container(CacheRegistration(single_alias))
        started = asyncio.Event()
        gate = asyncio.Event()

        @cache_call()
        async def fail_later(query: str) -> Answer:
            started.set()
            await gate.wait()
            raise RuntimeError("upstream down")

        wrapped = CachedCalls.of(container).wrap(fail_later)

        with caplog.at_level(logging.WARNING, logger="loom.core.cache.calls"):
            # ensure_future, not create_task: wrap() is typed Awaitable, not Coroutine.
            caller = asyncio.ensure_future(wrapped("q"))
            await self._until(started.is_set)
            caller.cancel()
            gate.set()
            await asyncio.gather(caller, return_exceptions=True)
            await self._until(lambda: bool(self._abandoned_warnings(caplog)))

        records = self._abandoned_warnings(caplog)
        assert len(records) == 1
        assert CapturedLog(caplog).exception_types(CacheEvent.LOAD_ABANDONED) == [RuntimeError]

    async def _until(self, condition: Callable[[], bool]) -> None:
        """Yield the loop until *condition* holds, so a callback can run."""
        for _ in range(200):
            if condition():
                return
            await asyncio.sleep(0.005)
        raise AssertionError("the condition never held")

    def _abandoned_warnings(self, caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
        return [
            record for record in caplog.records if CacheEvent.LOAD_ABANDONED in record.getMessage()
        ]


class TestEncryptedReach:
    @pytest.mark.parametrize(
        ("repository_type", "model", "reached"),
        [
            pytest.param(
                CachedRowsRepository,
                AcmeVaultCustomer,
                "AcmeVaultCustomer.iban through its model",
                id="own-model",
            ),
            pytest.param(
                CachedRowsRepository,
                AcmeVaultInvoice,
                "AcmeVaultCustomer.iban through relation 'customer'",
                id="to-one-relation-of-another-profile",
            ),
            pytest.param(
                CachedRowsRepository,
                AcmeVaultRegion,
                "AcmeVaultCustomer.iban through relation 'customers'",
                id="to-many-relation",
            ),
            pytest.param(
                CachedRowsRepository,
                AcmeVaultStatement,
                "AcmeVaultCustomer.iban through projection 'accounts'",
                id="joined-columns",
            ),
            pytest.param(
                PagedCustomerRepository,
                AcmeCacheWidget,
                "AcmeVaultCustomer.iban through the return type of overdue",
                id="query-returns-a-struct-holding-it",
            ),
        ],
    )
    @pytest.mark.parametrize("repository_decorator", ["enabled"], indirect=True)
    def test_a_cached_repository_reaching_an_encrypted_column_is_refused(
        self,
        repository_decorator: RepositoryDecorator,
        repository_type: type[RowsRepository],
        model: type,
        reached: str,
    ) -> None:
        repository = repository_type(model)

        with pytest.raises(
            ConfigError, match=f"{repository_type.__name__} cannot be cached.*{reached}"
        ):
            repository_decorator(repository)

    @pytest.mark.parametrize("repository_decorator", ["disabled", "by-hand"], indirect=True)
    def test_every_entry_point_refuses_it(self, repository_decorator: RepositoryDecorator) -> None:
        with pytest.raises(ConfigError, match="AcmeVaultCustomer.iban through its model"):
            repository_decorator(CachedRowsRepository(AcmeVaultCustomer))

    @pytest.mark.parametrize(
        ("repository_type", "model"),
        [
            pytest.param(RowsRepository, AcmeVaultCustomer, id="uncached-encrypted-model"),
            pytest.param(CachedRowsRepository, AcmeCacheWidget, id="cached-plain-model"),
            pytest.param(CachedRowsRepository, AcmeVaultReceipt, id="joined-plain-columns"),
        ],
    )
    def test_a_repository_reaching_no_encrypted_column_into_the_cache_is_accepted(
        self,
        repository_decorator: RepositoryDecorator,
        repository_type: type[RowsRepository],
        model: type,
    ) -> None:
        assert repository_decorator(repository_type(model)).model is model
