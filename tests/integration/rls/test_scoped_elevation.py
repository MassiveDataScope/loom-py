"""The composition's one elevation sink against real Postgres (US7 PR 5).

Through ``Project.compose`` on a pool of one connection, so the next
checkout is the connection that held the flag. Flags set and cleared by a
nested execution are pinned in ``test_elevation.py``; here:

- the composition wires one ``ScopedElevationSink``;
- ``ElevableScope.elevate`` from a ``gather`` child is refused and elevates nothing;
- a failed clearing, or a timeout once the flag was sent, commits nothing,
  even when the parent catches the error, and leaves no flag in the pool.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from loom.core.errors import ScopeOwnershipError
from loom.core.stores.elevation import ScopedElevationSink
from loom.stores.sqlalchemy.rls import SQLAlchemyStoreElevation
from tests.integration.rls.apps.scoped_elevation import (
    FLAGS,
    ElevateFromGatherChild,
    WriteAndNest,
)
from tests.integration.rls.conftest import (
    FLAG,
    ScopedElevationApplication,
)

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("notes_wiring")]

_SEEDED = "a,b,z"


def _refused(message: str) -> Awaitable[object]:
    async def refuse() -> None:
        raise RuntimeError(message)

    return refuse()


class TestScopedElevation:
    def test_the_composition_wires_one_scoped_sink(
        self, elevation_app: ScopedElevationApplication
    ) -> None:
        assert isinstance(elevation_app.sink, ScopedElevationSink)

    async def test_elevate_from_a_gather_child_is_refused_and_elevates_nothing(
        self,
        elevation_app: ScopedElevationApplication,
    ) -> None:
        refused, elevated, flag = await elevation_app.app.invoke(ElevateFromGatherChild)

        assert isinstance(refused, ScopeOwnershipError)
        assert (elevated, flag) == (frozenset(), "")

    @pytest.mark.parametrize("catch", [False, True], ids=["uncaught", "caught"])
    @pytest.mark.parametrize("invalidation_fails", [False, True], ids=["invalidated", "kept"])
    async def test_a_failed_clearing_commits_nothing_and_leaves_no_flag(
        self,
        elevation_app: ScopedElevationApplication,
        monkeypatch: pytest.MonkeyPatch,
        catch: bool,
        invalidation_fails: bool,
    ) -> None:
        monkeypatch.setattr(
            SQLAlchemyStoreElevation, "clear_flags", lambda *_: _refused("clearing")
        )
        if invalidation_fails:
            monkeypatch.setattr(AsyncSession, "invalidate", lambda _: _refused("invalidation"))
        raised = "invalidation" if invalidation_fails and not catch else "clearing"

        with pytest.raises(RuntimeError, match=raised):
            await elevation_app.app.invoke(WriteAndNest, params={"catch": catch, "timeout_s": None})

        assert FLAGS == ["on"]
        assert await elevation_app.outcome() == (_SEEDED, "")

    async def test_a_timeout_once_the_flag_was_sent_commits_nothing_even_when_caught(
        self,
        elevation_app: ScopedElevationApplication,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        sent = SQLAlchemyStoreElevation.set_flag
        seen: list[str] = []

        def set_then_linger(store: SQLAlchemyStoreElevation, scope: str) -> Awaitable[object]:
            statement, session = sent(store, scope), store._open_session()

            async def linger() -> None:
                await statement  # set_config has run on the server
                seen.append((await session.execute(text(FLAG))).scalar_one())
                await asyncio.sleep(0.3)

            return linger()

        monkeypatch.setattr(SQLAlchemyStoreElevation, "set_flag", set_then_linger)

        with pytest.raises(RuntimeError, match="elevating scope 'editor' was interrupted"):
            await elevation_app.app.invoke(WriteAndNest, params={"catch": True, "timeout_s": 0.05})

        assert seen == ["on"]
        assert await elevation_app.outcome() == (_SEEDED, "")
