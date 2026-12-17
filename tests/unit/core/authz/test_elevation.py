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
from loom.core.config import ConfigError
from loom.core.errors import InvalidUse
from loom.testing import make
from tests.helpers.elevation import MANAGE, EditorPolicy
from tests.unit.core.authz._elevation_doubles import FakeSink

WRITE = Permission("rows.write")
READ = Permission("rows.read")
CATALOG = RoleCatalog(
    (WRITE, READ),
    (
        make(Role, name="editor", permissions=(WRITE, READ)),
        make(Role, name="viewer", permissions=(READ,)),
    ),
)
BOUNDARY = Scope.from_segments("b1")
UNCONFIGURED_SCOPE = make(ElevableScope, scope="editor", policy=None)


class ElevationInterrupt(BaseException):
    """Stands in for a driver interruption outside the Exception hierarchy."""


class TestElevationFrame:
    @staticmethod
    def _allowed() -> Decision:
        return make(Decision, is_allowed=True, grant=make(Grant, role="editor", scope=BOUNDARY))

    async def _elevate(self, scope: ElevableScope, decision: Decision | None = None) -> None:
        chosen = self._allowed() if decision is None else decision
        await scope.elevate(chosen, at=BOUNDARY, catalog=CATALOG)

    def test_no_frame_means_no_elevation(self) -> None:
        assert ElevationFrame.active_scopes() == frozenset()

    async def test_elevation_is_visible_inside_the_frame_and_gone_after_it(
        self, editor_scope: ElevableScope
    ) -> None:
        sink = make(FakeSink)
        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            await self._elevate(editor_scope)
            assert ElevationFrame.active_scopes() == frozenset({"editor"})
        assert ElevationFrame.active_scopes() == frozenset()

    async def test_a_retained_frame_exposes_no_scopes_after_exit(
        self, editor_scope: ElevableScope
    ) -> None:
        async with ElevationFrame.open(owns_transaction=True):
            frame = ElevationFrame.current()
            await self._elevate(editor_scope)

        assert frame.scopes == frozenset()

    async def test_a_retained_frame_refuses_elevation_after_exit(self) -> None:
        async with ElevationFrame.open(owns_transaction=True):
            frame = ElevationFrame.current()

        with pytest.raises(InvalidUse, match="execution frame"):
            await frame.elevate(UNCONFIGURED_SCOPE, self._allowed(), at=BOUNDARY)

    async def test_a_parent_frame_refuses_elevation_while_a_child_is_current(self) -> None:
        async with ElevationFrame.open(owns_transaction=True):
            parent = ElevationFrame.current()
            async with ElevationFrame.open(owns_transaction=False):
                with pytest.raises(InvalidUse, match="execution frame"):
                    await parent.elevate(UNCONFIGURED_SCOPE, self._allowed(), at=BOUNDARY)

    async def test_read_only_refusal_precedes_product_lookup(self) -> None:
        async with ElevationFrame.open(owns_transaction=True, read_only=True):
            with pytest.raises(
                ReadOnlyElevation, match=r"read-only execution; call ElevableScope\.elevate"
            ):
                await self._elevate(UNCONFIGURED_SCOPE)

    async def test_a_child_frame_inherits_the_read_only_refusal(
        self, editor_scope: ElevableScope
    ) -> None:
        async with (
            ElevationFrame.open(owns_transaction=True, read_only=True),
            ElevationFrame.open(owns_transaction=False),
        ):
            with pytest.raises(ReadOnlyElevation, match="'editor'"):
                await self._elevate(editor_scope)

    @pytest.mark.parametrize(
        ("is_open", "flagged"), [(False, []), (True, ["editor"])], ids=["provider", "immediate"]
    )
    async def test_flags_are_sent_immediately_only_in_open_transactions(
        self, editor_scope: ElevableScope, is_open: bool, flagged: list[str]
    ) -> None:
        sink = make(FakeSink, is_open=is_open)
        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            await self._elevate(editor_scope)

        assert sink.flagged == flagged

    async def test_a_failing_sink_invalidates_leaves_the_scope_unelevated_and_re_raises(
        self,
        editor_scope: ElevableScope,
    ) -> None:
        sink = make(FakeSink, is_open=True, fail_on_set=True)
        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            with pytest.raises(RuntimeError, match="database says no"):
                await self._elevate(editor_scope)
            assert ElevationFrame.active_scopes() == frozenset()
        assert sink.invalidation_count == 1

    async def test_a_cancellation_once_the_flag_was_sent_invalidates_the_session(
        self, editor_scope: ElevableScope
    ) -> None:
        sink = make(FakeSink, is_open=True, set_gate=asyncio.Event())
        assert sink.set_gate is not None
        task = asyncio.create_task(self._nested_elevation(editor_scope, sink))
        while not sink.flagged:
            await asyncio.sleep(0)
        task.cancel()
        await asyncio.sleep(0)
        sink.set_gate.set()

        with pytest.raises(asyncio.CancelledError):
            await task
        assert (sink.invalidation_count, sink.cleared_batches) == (1, [])

    async def test_a_clearing_interrupted_by_a_base_exception_invalidates_the_session(
        self, editor_scope: ElevableScope
    ) -> None:
        sink = make(FakeSink, is_open=True, clear_raises=ElevationInterrupt())

        with pytest.raises(ElevationInterrupt):
            await self._nested_elevation(editor_scope, sink)

        assert sink.invalidation_count == 1

    @pytest.mark.parametrize(
        ("grant", "reason"),
        [
            (None, "the decision is denied"),
            (
                make(Grant, role="viewer", scope=BOUNDARY),
                "role 'viewer' lacks Permission(name='rows.write')",
            ),
            (
                make(Grant, role="editor", scope=Scope.from_segments("b1", "dept", "x")),
                "grant on /b1/dept/x does not cover /b1",
            ),
        ],
        ids=["denied", "permission", "boundary"],
    )
    async def test_an_inadequate_decision_cannot_elevate(
        self, editor_scope: ElevableScope, grant: Grant | None, reason: str
    ) -> None:
        decision = make(Decision, is_allowed=grant is not None, grant=grant)
        async with ElevationFrame.open(owns_transaction=True):
            with pytest.raises(PermissionError) as refusal:
                await self._elevate(editor_scope, decision)

        assert str(refusal.value) == f"scope 'editor' cannot be elevated: {reason}"

    async def test_a_nested_elevation_is_isolated_and_cleared_on_exit(
        self, editor_scope: ElevableScope, second_elevable_scope: ElevableScope
    ) -> None:
        sink = make(FakeSink, is_open=True)
        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            await self._elevate(editor_scope)
            async with ElevationFrame.open(owns_transaction=False, sink=sink):
                before = ElevationFrame.active_scopes()
                await self._elevate(second_elevable_scope)
                after = ElevationFrame.active_scopes()
            parent = ElevationFrame.active_scopes()

        assert (before, after, parent, sink.cleared_batches) == (
            frozenset(),
            frozenset({"second"}),
            frozenset({"editor"}),
            [frozenset({"second"})],
        )

    async def test_a_nested_frame_elevating_an_already_elevated_scope_does_not_downgrade_it(
        self,
        editor_scope: ElevableScope,
    ) -> None:
        sink = make(FakeSink, is_open=True)
        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            await self._elevate(editor_scope)
            async with ElevationFrame.open(owns_transaction=False, sink=sink):
                await self._elevate(editor_scope)
            assert ElevationFrame.active_scopes() == frozenset({"editor"})
        assert sink.cleared_batches == []

    async def test_an_owning_frame_never_clears_flags_the_commit_ends_them(
        self, editor_scope: ElevableScope
    ) -> None:
        sink = make(FakeSink, is_open=True)
        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            await self._elevate(editor_scope)
        assert sink.cleared_batches == []

    async def test_a_task_spawned_inside_the_frame_loses_elevation_when_the_frame_closes(
        self,
        editor_scope: ElevableScope,
    ) -> None:
        sink = make(FakeSink)
        seen_inside: list[frozenset[str]] = []
        release = asyncio.Event()

        async def child() -> frozenset[str]:
            seen_inside.append(ElevationFrame.active_scopes())
            await release.wait()
            return ElevationFrame.active_scopes()

        async with ElevationFrame.open(owns_transaction=True, sink=sink):
            await self._elevate(editor_scope)
            task = asyncio.create_task(child())
            await asyncio.sleep(0)
        release.set()

        assert seen_inside == [frozenset({"editor"})]
        assert await task == frozenset()

    async def test_a_cancelled_inner_frame_still_clears_what_it_added(
        self, editor_scope: ElevableScope
    ) -> None:
        sink = make(FakeSink, is_open=True)
        elevated = asyncio.Event()

        async def inner() -> None:
            async with ElevationFrame.open(owns_transaction=False, sink=sink):
                await self._elevate(editor_scope)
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
        self, editor_scope: ElevableScope, sink: FakeSink, elevated: asyncio.Event | None = None
    ) -> None:
        """Elevate in a nested frame; with ``elevated``, set it and wait to be cancelled."""
        outer = ElevationFrame.open(owns_transaction=True, sink=sink)
        inner = ElevationFrame.open(owns_transaction=False, sink=sink)
        async with outer, inner:
            await self._elevate(editor_scope)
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
        self, editor_scope: ElevableScope, sink: FakeSink, message: str
    ) -> None:
        with pytest.raises(RuntimeError, match=message):
            await self._nested_elevation(editor_scope, sink)

        assert sink.invalidation_count == 1

    async def test_a_failed_invalidation_after_a_failed_clear_is_raised_and_logged(
        self,
        editor_scope: ElevableScope,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        sink = make(
            FakeSink,
            is_open=True,
            clear_raises=RuntimeError("database says no"),
            fail_on_invalidate=True,
        )

        with pytest.raises(RuntimeError, match="database says no") as raised:
            await self._nested_elevation(editor_scope, sink)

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

    async def test_a_failed_invalidation_is_raised_over_a_cancellation(
        self, editor_scope: ElevableScope
    ) -> None:
        sink = make(
            FakeSink,
            is_open=True,
            clear_raises=RuntimeError("database says no"),
            fail_on_invalidate=True,
        )
        elevated = asyncio.Event()
        task = asyncio.create_task(self._nested_elevation(editor_scope, sink, elevated))
        await elevated.wait()
        task.cancel()

        with pytest.raises(RuntimeError, match="database says no"):
            await task
        assert sink.invalidation_count == 1


class TestElevationProduct:
    _admin_decision = make(
        Decision, is_allowed=True, grant=make(Grant, role="admin", scope=BOUNDARY)
    )
    _editor_decision = make(
        Decision, is_allowed=True, grant=make(Grant, role="editor", scope=BOUNDARY)
    )

    async def test_elevate_without_a_product_is_a_configuration_error(self) -> None:
        async with ElevationFrame.open(owns_transaction=True, sink=make(FakeSink)):
            with pytest.raises(
                ConfigError, match="this application was built without an authorization policy"
            ):
                await UNCONFIGURED_SCOPE.elevate(self._admin_decision, at=BOUNDARY)

    async def test_elevate_refuses_a_scope_the_product_did_not_map(
        self, product_with_admin: EditorPolicy
    ) -> None:
        async with ElevationFrame.open(owns_transaction=True, sink=make(FakeSink)):
            with pytest.raises(ConfigError, match="holder"):
                await make(ElevableScope, scope="holder", policy=product_with_admin).elevate(
                    self._admin_decision, at=BOUNDARY, catalog=CATALOG
                )

    async def test_elevate_requires_the_mapped_permission_on_the_grant_role(
        self, product_with_admin: EditorPolicy
    ) -> None:
        async with ElevationFrame.open(owns_transaction=True, sink=make(FakeSink)):
            with pytest.raises(PermissionError, match="editor"):
                await make(ElevableScope, scope="editor", policy=product_with_admin).elevate(
                    self._editor_decision, at=BOUNDARY
                )

    async def test_the_grant_role_with_the_mapped_permission_can_elevate(
        self, product_with_admin: EditorPolicy
    ) -> None:
        scope = make(ElevableScope, scope="editor", policy=product_with_admin)
        async with ElevationFrame.open(owns_transaction=True):
            await scope.elevate(self._admin_decision, at=BOUNDARY)

            assert ElevationFrame.active_scopes() == frozenset({"editor"})

    @pytest.mark.parametrize("configured", [False, True], ids=["without-product", "with-product"])
    async def test_elevating_outside_an_execution_is_a_programming_error(
        self, product_with_admin: EditorPolicy, configured: bool
    ) -> None:
        scope = make(
            ElevableScope, scope="editor", policy=product_with_admin if configured else None
        )

        with pytest.raises(
            InvalidUse, match=r"ElevableScope\.elevate requires an open execution frame"
        ) as refusal:
            await scope.elevate(self._admin_decision, at=BOUNDARY)

        assert type(refusal.value) is InvalidUse

    async def test_an_explicit_catalog_overrides_the_product_catalog(
        self, product_with_admin: EditorPolicy
    ) -> None:
        narrower = RoleCatalog((WRITE, MANAGE), (make(Role, name="admin", permissions=(WRITE,)),))
        async with ElevationFrame.open(owns_transaction=True, sink=make(FakeSink)):
            with pytest.raises(PermissionError):
                await make(ElevableScope, scope="editor", policy=product_with_admin).elevate(
                    self._admin_decision, at=BOUNDARY, catalog=narrower
                )
