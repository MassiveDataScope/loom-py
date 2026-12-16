from __future__ import annotations

import asyncio
import logging

import pytest

from loom.core.authz import Decision, ElevableScope, Grant, Permission, Role, RoleCatalog, Scope
from loom.core.authz.elevation import (
    ElevationEvent,
    ElevationFrame,
    ElevationKey,
    ReadOnlyElevation,
)
from loom.core.authz.product import clear_authz_product, load_authz_product, register_authz_product
from loom.core.config import ConfigError
from loom.core.errors import InvalidUse
from loom.testing import make
from tests.helpers.elevation import MANAGE, Product
from tests.unit.core.authz._elevation_doubles import FakeSink

WRITE = Permission("rows.write")
READ = Permission("rows.read")
CATALOG = RoleCatalog((WRITE, READ), (Role("editor", (WRITE, READ)), Role("viewer", (READ,))))
BOUNDARY = Scope.from_segments("b1")


class ElevationInterrupt(BaseException):
    """Stands in for a driver interruption outside the Exception hierarchy."""


@pytest.mark.usefixtures("elevation_product")
class TestElevationFrame:
    @staticmethod
    def _allowed(role: str = "editor", scope: Scope = BOUNDARY) -> Decision:
        return make(Decision, is_allowed=True, grant=make(Grant, role=role, scope=scope))

    async def _elevate(
        self, decision: Decision | None = None, *, at: Scope = BOUNDARY, scope: str = "editor"
    ) -> None:
        chosen = self._allowed() if decision is None else decision
        await ElevationFrame.current().elevate(scope, chosen, at=at, catalog=CATALOG)

    def test_no_frame_means_no_elevation(self) -> None:
        assert ElevationFrame.active_scopes() == frozenset()

    async def test_elevating_outside_an_execution_is_a_programming_error(self) -> None:
        with pytest.raises(InvalidUse, match="frame") as refusal:
            await self._elevate()
        assert type(refusal.value) is InvalidUse

    async def test_elevation_is_visible_inside_the_frame_and_gone_after_it(self) -> None:
        sink = make(FakeSink)
        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            await self._elevate()
            assert ElevationFrame.active_scopes() == frozenset({"editor"})
        assert ElevationFrame.active_scopes() == frozenset()

    async def test_a_retained_frame_exposes_no_scopes_after_exit(self) -> None:
        async with ElevationFrame.open(owns_transaction=True):
            frame = ElevationFrame.current()
            await self._elevate()

        assert frame.scopes == frozenset()

    async def test_a_retained_frame_refuses_elevation_after_exit(self) -> None:
        async with ElevationFrame.open(owns_transaction=True):
            frame = ElevationFrame.current()

        with pytest.raises(InvalidUse, match="execution frame"):
            await frame.elevate("editor", self._allowed(), at=BOUNDARY)

    async def test_a_parent_frame_refuses_elevation_while_a_child_is_current(self) -> None:
        async with ElevationFrame.open(owns_transaction=True):
            parent = ElevationFrame.current()
            async with ElevationFrame.open(owns_transaction=False):
                with pytest.raises(InvalidUse, match="execution frame"):
                    await parent.elevate("editor", self._allowed(), at=BOUNDARY)

    async def test_read_only_refusal_precedes_product_lookup(self) -> None:
        clear_authz_product()
        async with ElevationFrame.open(owns_transaction=True, read_only=True):
            with pytest.raises(
                ReadOnlyElevation, match=r"read-only execution; call ElevableScope\.elevate"
            ):
                await self._elevate()

    async def test_a_child_frame_inherits_the_read_only_refusal(self) -> None:
        async with (
            ElevationFrame.open(owns_transaction=True, read_only=True),
            ElevationFrame.open(owns_transaction=False),
        ):
            with pytest.raises(ReadOnlyElevation, match="'editor'"):
                await self._elevate()

    async def test_without_an_open_transaction_the_flag_is_left_to_the_provider(self) -> None:
        sink = make(FakeSink, is_open=False)
        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            await self._elevate()
        assert sink.flagged == []

    async def test_with_an_open_transaction_the_flag_is_set_immediately(self) -> None:
        sink = make(FakeSink, is_open=True)
        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            await self._elevate()
        assert sink.flagged == ["editor"]

    async def test_a_failing_sink_invalidates_leaves_the_scope_unelevated_and_re_raises(
        self,
    ) -> None:
        sink = make(FakeSink, is_open=True, fail_on_set=True)
        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            with pytest.raises(RuntimeError, match="database says no"):
                await self._elevate()
            assert ElevationFrame.active_scopes() == frozenset()
        assert sink.invalidation_count == 1

    async def test_a_cancellation_once_the_flag_was_sent_invalidates_the_session(self) -> None:
        sink = make(FakeSink, is_open=True, set_gate=asyncio.Event())
        assert sink.set_gate is not None
        task = asyncio.create_task(self._nested_elevation(sink))
        while not sink.flagged:
            await asyncio.sleep(0)
        task.cancel()
        await asyncio.sleep(0)
        sink.set_gate.set()

        with pytest.raises(asyncio.CancelledError):
            await task
        assert (sink.invalidation_count, sink.cleared_batches) == (1, [])

    async def test_a_clearing_interrupted_by_a_base_exception_invalidates_the_session(self) -> None:
        sink = make(FakeSink, is_open=True, clear_raises=ElevationInterrupt())

        with pytest.raises(ElevationInterrupt):
            await self._nested_elevation(sink)

        assert sink.invalidation_count == 1

    async def test_a_denied_decision_cannot_elevate(self) -> None:
        sink = make(FakeSink)
        denied = make(Decision, is_allowed=False, grant=None)
        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            with pytest.raises(PermissionError) as refusal:
                await self._elevate(denied)
        assert str(refusal.value) == "scope 'editor' cannot be elevated: the decision is denied"

    async def test_a_grant_whose_role_lacks_the_mapped_permission_cannot_elevate(self) -> None:
        sink = make(FakeSink)
        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            viewer_grant = self._allowed(role="viewer")
            with pytest.raises(PermissionError) as refusal:
                await self._elevate(viewer_grant)
        assert (
            str(refusal.value) == "scope 'editor' cannot be elevated: role 'viewer' lacks "
            "Permission(name='rows.write')"
        )

    async def test_a_grant_that_does_not_cover_the_boundary_cannot_elevate(self) -> None:
        sink = make(FakeSink)
        narrow = self._allowed(scope=Scope.from_segments("b1", "dept", "x"))
        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            with pytest.raises(PermissionError) as refusal:
                await self._elevate(narrow, at=BOUNDARY)
        assert (
            str(refusal.value)
            == "scope 'editor' cannot be elevated: grant on /b1/dept/x does not cover /b1"
        )

    @pytest.mark.usefixtures("second_elevable_scope")
    async def test_a_nested_frame_inherits_nothing_and_sees_only_what_it_elevated(self) -> None:
        sink = make(FakeSink, is_open=True)
        seen: list[frozenset[str]] = []
        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            await self._elevate()
            async with ElevationFrame.open(owns_transaction=False, sink=sink):
                seen.append(ElevationFrame.active_scopes())
                await self._elevate(scope="second")
                seen.append(ElevationFrame.active_scopes())

        assert seen == [frozenset(), frozenset({"second"})]

    @pytest.mark.usefixtures("second_elevable_scope")
    async def test_a_nested_frame_never_mutates_its_parent_and_clears_what_it_added(self) -> None:
        sink = make(FakeSink, is_open=True)
        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            await self._elevate()
            async with ElevationFrame.open(owns_transaction=False, sink=sink):
                await self._elevate(scope="second")
            assert ElevationFrame.active_scopes() == frozenset({"editor"})
        assert sink.cleared_batches == [frozenset({"second"})]

    async def test_a_nested_frame_elevating_an_already_elevated_scope_does_not_downgrade_it(
        self,
    ) -> None:
        sink = make(FakeSink, is_open=True)
        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            await self._elevate()
            async with ElevationFrame.open(owns_transaction=False, sink=sink):
                await self._elevate()
            assert ElevationFrame.active_scopes() == frozenset({"editor"})
        assert sink.cleared_batches == []

    async def test_an_owning_frame_never_clears_flags_the_commit_ends_them(self) -> None:
        sink = make(FakeSink, is_open=True)
        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            await self._elevate()
        assert sink.cleared_batches == []

    async def test_a_task_spawned_inside_the_frame_loses_elevation_when_the_frame_closes(
        self,
    ) -> None:
        sink = make(FakeSink)
        seen_inside: list[frozenset[str]] = []
        release = asyncio.Event()

        async def child() -> frozenset[str]:
            seen_inside.append(ElevationFrame.active_scopes())
            await release.wait()
            return ElevationFrame.active_scopes()

        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            await self._elevate()
            task = asyncio.create_task(child())
            await asyncio.sleep(0)
        release.set()

        assert seen_inside == [frozenset({"editor"})]
        assert await task == frozenset()

    async def test_a_cancelled_inner_frame_still_clears_what_it_added(self) -> None:
        sink = make(FakeSink, is_open=True)
        elevated = asyncio.Event()

        async def inner() -> None:
            async with ElevationFrame.open(owns_transaction=False, sink=sink):
                await self._elevate()
                elevated.set()
                await asyncio.Event().wait()

        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            task = asyncio.create_task(inner())
            await elevated.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert ElevationFrame.active_scopes() == frozenset()
        assert (sink.cleared_batches, sink.invalidation_count) == ([frozenset({"editor"})], 0)

    async def _nested_elevation(
        self, sink: FakeSink, elevated: asyncio.Event | None = None
    ) -> None:
        """Elevate in a nested frame; with ``elevated``, set it and wait to be cancelled."""
        outer = ElevationFrame.open(owns_transaction=True, sink=sink)
        inner = ElevationFrame.open(owns_transaction=False, sink=sink)
        async with outer, inner:
            await self._elevate()
            if elevated is not None:
                elevated.set()
                await asyncio.Event().wait()

    @pytest.mark.parametrize(
        ("sink", "message"),
        [
            (
                make(FakeSink, is_open=True, clear_raises=RuntimeError("database says no")),
                "database says no",
            ),
            (make(FakeSink, is_open=True, refuse_clear=True), "refused before any statement"),
        ],
        ids=["clear-fails", "clear-refused"],
    )
    async def test_a_failed_clear_invalidates_the_session_and_is_raised(
        self, sink: FakeSink, message: str
    ) -> None:
        with pytest.raises(RuntimeError, match=message):
            await self._nested_elevation(sink)

        assert sink.invalidation_count == 1

    async def test_a_failed_invalidation_after_a_failed_clear_is_raised_and_logged(
        self,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        sink = make(
            FakeSink,
            is_open=True,
            clear_raises=RuntimeError("database says no"),
            fail_on_invalidate=True,
        )

        with pytest.raises(RuntimeError, match="database says no") as raised:
            await self._nested_elevation(sink)

        assert isinstance(raised.value.__cause__, RuntimeError)
        assert [
            (record.msg, record.levelno, record.exc_info and record.exc_info[1])
            for record in caplog.records
        ] == [
            (ElevationEvent.FLAGS_CLEAR_FAILED, logging.ERROR, raised.value.__cause__),
            (ElevationEvent.INVALIDATION_FAILED, logging.ERROR, raised.value),
        ]
        assert caplog.records[0].__dict__[ElevationKey.SCOPES] == ["editor"]
        assert ElevationFrame.active_scopes() == frozenset()

    async def test_a_failed_invalidation_is_raised_over_a_cancellation(self) -> None:
        sink = make(
            FakeSink,
            is_open=True,
            clear_raises=RuntimeError("database says no"),
            fail_on_invalidate=True,
        )
        elevated = asyncio.Event()
        task = asyncio.create_task(self._nested_elevation(sink, elevated))
        await elevated.wait()
        task.cancel()

        with pytest.raises(RuntimeError, match="database says no"):
            await task
        assert sink.invalidation_count == 1

    async def test_elevate_outside_an_execution_raises_invalid_use_even_without_a_product(
        self,
    ) -> None:
        clear_authz_product()

        allowed_decision = self._allowed()

        with pytest.raises(
            InvalidUse, match=r"ElevableScope\.elevate requires an open execution frame"
        ) as refusal:
            await ElevationFrame.current().elevate("editor", allowed_decision, at=BOUNDARY)
        assert type(refusal.value) is InvalidUse


@pytest.mark.usefixtures("no_authz_product")
class TestElevationProduct:
    _catalog = RoleCatalog(
        (WRITE, MANAGE),
        (
            make(Role, name="editor", permissions=(WRITE,)),
            make(Role, name="admin", permissions=(WRITE, MANAGE)),
        ),
    )
    _admin_decision = make(
        Decision, is_allowed=True, grant=make(Grant, role="admin", scope=BOUNDARY)
    )
    _editor_decision = make(
        Decision, is_allowed=True, grant=make(Grant, role="editor", scope=BOUNDARY)
    )

    def test_no_product_is_registered_by_default(self) -> None:
        assert load_authz_product() is None

    def test_a_registered_product_is_what_the_loader_returns(self) -> None:
        product = make(Product, catalog=self._catalog)
        register_authz_product(product)

        assert load_authz_product() is product

    async def test_elevate_without_a_product_is_a_configuration_error(self) -> None:
        async with ElevationFrame.open(owns_transaction=True, sink=make(FakeSink)):
            with pytest.raises(ConfigError, match="loom.authz"):
                await ElevationFrame.current().elevate("editor", self._admin_decision, at=BOUNDARY)

    async def test_elevate_refuses_a_scope_the_product_did_not_map(self) -> None:
        register_authz_product(make(Product, catalog=self._catalog))
        async with ElevationFrame.open(owns_transaction=True, sink=make(FakeSink)):
            with pytest.raises(ConfigError, match="holder"):
                await ElevationFrame.current().elevate("holder", self._admin_decision, at=BOUNDARY)

    async def test_elevate_requires_the_mapped_permission_on_the_grant_role(self) -> None:
        register_authz_product(make(Product, catalog=self._catalog))
        async with ElevationFrame.open(owns_transaction=True, sink=make(FakeSink)):
            with pytest.raises(PermissionError, match="editor"):
                await ElevationFrame.current().elevate("editor", self._editor_decision, at=BOUNDARY)
            await make(ElevableScope, scope="editor").elevate(self._admin_decision, at=BOUNDARY)
            assert ElevationFrame.active_scopes() == frozenset({"editor"})

    async def test_elevate_outside_an_execution_is_a_programming_error(self) -> None:
        register_authz_product(make(Product, catalog=self._catalog))
        with pytest.raises(InvalidUse, match="frame") as refusal:
            await ElevationFrame.current().elevate("editor", self._admin_decision, at=BOUNDARY)
        assert type(refusal.value) is InvalidUse

    async def test_an_explicit_catalog_overrides_the_product_catalog(self) -> None:
        register_authz_product(make(Product, catalog=self._catalog))
        narrower = RoleCatalog((WRITE, MANAGE), (make(Role, name="admin", permissions=(WRITE,)),))
        async with ElevationFrame.open(owns_transaction=True, sink=make(FakeSink)):
            with pytest.raises(PermissionError):
                await make(ElevableScope, scope="editor").elevate(
                    self._admin_decision, at=BOUNDARY, catalog=narrower
                )
