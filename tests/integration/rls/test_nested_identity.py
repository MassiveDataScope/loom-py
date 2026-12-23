"""Regressions for how identity and elevation reach row-level security.

- H1: a nested execution started after its parent elevated ``editor`` is
  refused, so it never runs with the elevation flag on the shared transaction.
- H2: the row-level security settings follow the identity the executor
  received (``Caller()``), not the ambient ``IdentityContext.current().effective``; a nested
  execution that would join the parent's transaction as another identity is
  refused.
- H3: an inline job run or dispatched by an execution bound to identity X
  runs as X, not as the ambient (anonymous) identity.

The use cases run through the real composition (``Project.compose``) against
real Postgres with ``schema.mode: external``.
"""

from __future__ import annotations

import pytest

from loom.composition import Application
from loom.core.errors import NestedElevation, NestedIdentityMismatch, UndeclaredStoreWrite
from loom.core.use_case.invoker import AppInvoker
from tests.integration.rls.apps.nested_identity import (
    ANA,
    ElevateThenDispatch,
    ElevateThenNest,
    NestAsSelf,
    NestAsZoe,
    NestElevatingChild,
    ProbeRls,
    ProbeRlsAsCaller,
    ReadThenWriteAsZoe,
    RunOrDispatchJob,
    Seen,
)
from tests.integration.rls.conftest import (
    U1,
    U2,
)

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("notes_wiring")]


# --------------------------------------------------------------------- H1


class TestNestedIdentity:
    @pytest.mark.parametrize("ambient", [U1], indirect=True)
    @pytest.mark.usefixtures("ambient")
    async def test_h1_a_nested_execution_after_an_elevation_is_refused(
        self, identity_invoker: AppInvoker
    ) -> None:
        with pytest.raises(NestedElevation, match="ProbeRls cannot run inside an execution"):
            await identity_invoker.invoke(ElevateThenNest)

    @pytest.mark.parametrize("ambient", [U1], indirect=True)
    @pytest.mark.usefixtures("ambient")
    async def test_h1_the_next_execution_after_a_refused_nesting_is_not_elevated(
        self,
        identity_invoker: AppInvoker,
    ) -> None:
        with pytest.raises(NestedElevation):
            await identity_invoker.invoke(ElevateThenNest)

        seen: Seen = await identity_invoker.invoke(ProbeRls)

        assert (seen.editor_any, seen.bob_rows_writable, seen.bodies) == ("", 0, ("a", "b"))

    @pytest.mark.parametrize("ambient", [U1], indirect=True)
    @pytest.mark.usefixtures("ambient")
    async def test_h1_a_nested_execution_may_elevate_itself_and_clears_the_flag(
        self,
        identity_invoker: AppInvoker,
    ) -> None:
        child, parent_flag = await identity_invoker.invoke(NestElevatingChild)

        assert (child.editor_any, child.bob_rows_writable, parent_flag) == ("on", 1, "")

    @pytest.mark.parametrize("ambient", [U1], indirect=True)
    @pytest.mark.usefixtures("ambient")
    async def test_h1_a_job_dispatched_after_an_elevation_runs_without_the_flag(
        self, identity_invoker: AppInvoker, identity_app: Application
    ) -> None:
        handle = await identity_invoker.invoke(ElevateThenDispatch)

        await identity_app.jobs.wait_until_idle()

        seen: Seen = handle.wait()
        assert (seen.editor_any, seen.bob_rows_writable, seen.owner_setting) == ("", 0, U1)

    # --------------------------------------------------------------------- H2

    @pytest.mark.parametrize(
        "ambient", [U2, None], ids=["ambient-U2", "ambient-none"], indirect=True
    )
    @pytest.mark.usefixtures("ambient")
    async def test_h2_rls_follows_the_identity_the_executor_received(
        self, identity_invoker: AppInvoker
    ) -> None:
        seen: Seen = await identity_invoker.for_identity(ANA).invoke(ProbeRlsAsCaller)

        assert (seen.caller, seen.owner_setting, seen.bodies) == (U1, U1, ("a", "b"))

    async def test_h2_joining_the_parents_unit_of_work_as_another_identity_is_refused(
        self,
        identity_invoker: AppInvoker,
    ) -> None:
        refused, owner = await identity_invoker.for_identity(ANA).invoke(NestAsZoe)

        assert isinstance(refused, NestedIdentityMismatch)
        assert "ProbeRlsAsCaller would join the open unit of work" in refused.message
        assert owner == U1

    async def test_h2_joining_the_parents_unit_of_work_as_the_same_identity_is_allowed(
        self,
        identity_invoker: AppInvoker,
    ) -> None:
        seen: Seen = await identity_invoker.for_identity(ANA).invoke(NestAsSelf)

        assert (seen.caller, seen.owner_setting, seen.bodies) == (U1, U1, ("a", "b"))

    async def test_h2_a_writing_child_of_a_read_only_parent_is_refused_as_any_identity(
        self,
        identity_invoker: AppInvoker,
    ) -> None:
        caller = identity_invoker.for_identity(ANA)

        with pytest.raises(UndeclaredStoreWrite, match="the enclosing execution is read-only"):
            await caller.invoke(ReadThenWriteAsZoe)

    # --------------------------------------------------------------------- H3

    @pytest.mark.parametrize("dispatch", [False, True], ids=["run", "dispatch"])
    async def test_h3_an_inline_job_runs_as_the_invokers_identity(
        self,
        identity_invoker: AppInvoker,
        identity_app: Application,
        dispatch: bool,
    ) -> None:
        result = await identity_invoker.for_identity(ANA).invoke(
            RunOrDispatchJob, params={"dispatch": dispatch}
        )

        await identity_app.jobs.wait_until_idle()

        assert (result.wait() if dispatch else result) == U1
