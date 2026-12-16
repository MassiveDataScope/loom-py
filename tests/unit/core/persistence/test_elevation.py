"""Elevation across stores: D2 at startup, and one sink routing each flag to its store."""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass, field

import pytest

from loom.core.authz import Permission
from loom.core.authz.product import register_authz_product
from loom.core.config import ConfigContext, ConfigError
from loom.core.model.scoped import ScopedTables
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.elevation import (
    ElevableScopeInSeveralStores,
    ElevationErrorCode,
    ScopedElevationSink,
    StoreScopes,
)
from loom.core.stores.none import NullStorePlugin
from loom.testing import make
from tests.helpers.elevation import MANAGE, Product
from tests.helpers.issue_catalogue import IssueCall, check_renders, issue_calls
from tests.helpers.persistence import build_backend

pytestmark = pytest.mark.timeout(10)

AUDIT = StoreKey("audit")
EDITOR = "editor"
REVIEWER = "reviewer"
BOTH_SCOPES = frozenset({EDITOR, REVIEWER})


class TestStoreScopes:
    @staticmethod
    def _check(product: Product, tables: dict[StoreKey, ScopedTables]) -> None:
        scopes = make(StoreScopes, tables=tables)
        scopes.check_elevations(product)

    def test_an_elevable_scope_named_by_the_product_is_accepted(
        self, elevation_product: Product, elevation_tables: dict[str, ScopedTables]
    ) -> None:
        self._check(
            elevation_product,
            {DEFAULT_STORE: elevation_tables["boundary"], AUDIT: elevation_tables[EDITOR]},
        )

    @pytest.mark.parametrize(
        ("elevations", "message"),
        [
            ({"nope": MANAGE}, r"unknown scope 'nope'"),
            ({"holder": MANAGE}, r"'holder', which is not elevable"),
        ],
        ids=["unknown", "not-elevable"],
    )
    def test_a_scope_the_product_cannot_elevate_is_refused(
        self,
        elevations: dict[str, Permission],
        message: str,
        elevation_product: Product,
        elevation_tables: dict[str, ScopedTables],
    ) -> None:
        product = make(Product, catalog=elevation_product.catalog, elevations=elevations)
        editor_tables = elevation_tables[EDITOR]

        with pytest.raises(ConfigError, match=message):
            self._check(product, {DEFAULT_STORE: editor_tables, AUDIT: editor_tables})

    def test_an_elevated_scope_declared_by_two_stores_is_refused(
        self, elevation_product: Product, elevation_tables: dict[str, ScopedTables]
    ) -> None:
        stores = {DEFAULT_STORE: elevation_tables[EDITOR], AUDIT: elevation_tables["viewer"]}

        message = "stores audit, default all declare it"
        with pytest.raises(ElevableScopeInSeveralStores, match=message) as refused:
            self._check(elevation_product, stores)

        assert refused.value.issue.code is ElevationErrorCode.ELEVABLE_SCOPE_IN_SEVERAL_STORES

    def test_a_shared_scope_that_is_never_elevated_is_allowed(
        self, elevation_product: Product, elevation_tables: dict[str, ScopedTables]
    ) -> None:
        self._check(
            elevation_product,
            {DEFAULT_STORE: elevation_tables[EDITOR], AUDIT: elevation_tables["boundary"]},
        )


class TestTheCatalogue:
    @pytest.mark.parametrize("code", list(ElevationErrorCode), ids=str)
    def test_every_code_renders_from_exactly_its_declared_params(
        self, code: ElevationErrorCode
    ) -> None:
        check_renders(code)

    @pytest.mark.parametrize(
        "call", issue_calls(ElevationErrorCode), ids=lambda call: call.location
    )
    def test_every_call_site_passes_exactly_the_params_of_its_code(self, call: IssueCall) -> None:
        assert call.keywords == ElevationErrorCode[call.member].params


@dataclass
class _Store:
    """One store's elevation with a transaction open, recording what the sink asks of it."""

    tables: ScopedTables
    calls: list[tuple[str, frozenset[str]]] = field(default_factory=list)
    clearing: Callable[[], Awaitable[None]] | None = None
    made: list[Coroutine[object, object, None]] = field(default_factory=list)

    def scoped_tables(self) -> ScopedTables:
        return self.tables

    def in_transaction(self) -> bool:
        return True

    def set_flag(self, scope: str) -> Awaitable[object]:
        self.calls.append(("set", frozenset({scope})))
        return self._done()

    def clear_flags(self, scopes: frozenset[str]) -> Awaitable[object]:
        self.calls.append(("clear", scopes))
        step = self._done() if self.clearing is None else self.clearing()
        if inspect.iscoroutine(step):
            self.made.append(step)
        return step

    def invalidate(self) -> Awaitable[object]:
        self.calls.append(("invalidate", frozenset()))
        return self._done()

    @staticmethod
    async def _done() -> None:
        return None


class _RefusingStore(_Store):
    """A store whose checkpoint refuses the call itself, before any statement is built."""

    def clear_flags(self, _scopes: frozenset[str]) -> Awaitable[object]:
        raise RuntimeError("refused before any statement")


@pytest.mark.usefixtures("no_elevation_product")
class TestScopedElevationSink:
    @staticmethod
    def _sink(default: _Store, audit: _Store) -> ScopedElevationSink:
        return ScopedElevationSink({DEFAULT_STORE: default, AUDIT: audit})

    async def test_each_store_gets_only_the_scopes_it_declares(
        self, elevation_tables: dict[str, ScopedTables]
    ) -> None:
        default, audit = (
            make(_Store, tables=elevation_tables[EDITOR]),
            make(_Store, tables=elevation_tables[REVIEWER]),
        )
        sink = self._sink(default, audit)

        await sink.set_flag(REVIEWER)
        await sink.clear_flags(BOTH_SCOPES)

        assert (default.calls, audit.calls) == (
            [("clear", frozenset({"editor"}))],
            [("set", frozenset({"reviewer"})), ("clear", frozenset({"reviewer"}))],
        )

    async def test_a_failing_store_is_raised_once_every_store_finished(
        self, elevation_tables: dict[str, ScopedTables]
    ) -> None:
        finished: list[str] = []

        async def fails_fast() -> None:
            raise RuntimeError("clearing refused")

        async def slow() -> None:
            await asyncio.sleep(0.01)
            finished.append(AUDIT)

        default = make(_Store, tables=elevation_tables[EDITOR], clearing=fails_fast)
        audit = make(_Store, tables=elevation_tables[REVIEWER], clearing=slow)
        clearing = self._sink(default, audit).clear_flags(BOTH_SCOPES)

        with pytest.raises(RuntimeError, match="clearing refused"):
            await clearing

        assert finished == ["audit"]

    async def test_stores_are_cleared_one_after_another(
        self, elevation_tables: dict[str, ScopedTables]
    ) -> None:
        running: list[str] = []
        overlapped: list[bool] = []

        def clearing(name: str) -> Callable[[], Awaitable[None]]:
            async def clear() -> None:
                overlapped.append(bool(running))
                running.append(name)
                await asyncio.sleep(0)
                running.remove(name)

            return clear

        default = make(_Store, tables=elevation_tables[EDITOR], clearing=clearing("default"))
        audit = make(_Store, tables=elevation_tables[REVIEWER], clearing=clearing(AUDIT))

        await self._sink(default, audit).clear_flags(BOTH_SCOPES)

        assert overlapped == [False, False]

    def test_a_store_refusing_at_call_time_closes_the_calls_already_made(
        self, elevation_tables: dict[str, ScopedTables]
    ) -> None:
        default = make(_Store, tables=elevation_tables[EDITOR])
        audit = make(_RefusingStore, tables=elevation_tables[REVIEWER])
        sink = self._sink(default, audit)

        with pytest.raises(RuntimeError, match="refused before any statement"):
            sink.clear_flags(BOTH_SCOPES)

        assert [inspect.getcoroutinestate(step) for step in default.made] == [inspect.CORO_CLOSED]

    def test_an_elevable_scope_of_two_stores_is_refused_without_a_product(
        self, elevation_tables: dict[str, ScopedTables]
    ) -> None:
        default, audit = (
            make(_Store, tables=elevation_tables[EDITOR]),
            make(_Store, tables=elevation_tables[EDITOR]),
        )

        with pytest.raises(ElevableScopeInSeveralStores):
            self._sink(default, audit)

    def test_it_checks_the_registered_product_against_every_store(
        self, elevation_product: Product, elevation_tables: dict[str, ScopedTables]
    ) -> None:
        register_authz_product(elevation_product)
        default, audit = (
            make(_Store, tables=elevation_tables[EDITOR]),
            make(_Store, tables=elevation_tables[EDITOR]),
        )

        with pytest.raises(ElevableScopeInSeveralStores):
            self._sink(default, audit)

    def test_wirings_without_elevation_flags_need_no_sink(self, elevation_product: Product) -> None:
        register_authz_product(elevation_product)
        wiring = build_backend(NullStorePlugin(), ConfigContext.from_dict({}))

        assert ScopedElevationSink.from_wirings({DEFAULT_STORE: wiring}) is None
