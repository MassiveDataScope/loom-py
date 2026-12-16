"""Test fixtures for this package."""

from __future__ import annotations

from collections.abc import AsyncIterator
from functools import partial

import pytest

from loom.core.authz import Decision, ElevableScope, Grant, Scope
from loom.core.stores.repository import CursorCodec
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import compile_all, get_compiled
from loom.testing import make
from tests.helpers.persistence import SessionManagerAt
from tests.unit.core._doubles import SQLiteStatementRecorder
from tests.unit.core.authz._elevation_doubles import CATALOG
from tests.unit.core.engine._lifecycle_doubles import Body

from ._doubles import AUDIT, _AuditEntry, _NewEntry, _Order, _Stores


@pytest.fixture
async def stores(
    session_manager_at: SessionManagerAt, ephemeral_cursor_codec: CursorCodec
) -> AsyncIterator[_Stores]:
    compile_all(_Order, _AuditEntry)
    default, audit = session_manager_at(), session_manager_at(store=AUDIT)
    pair = make(
        _Stores,
        default=default,
        audit=audit,
        orders=SQLAlchemyRepository(default, _Order, cursor_codec=ephemeral_cursor_codec),
        entries=SQLAlchemyRepository(audit, _AuditEntry, cursor_codec=ephemeral_cursor_codec),
    )
    for model, manager in ((_Order, default), (_AuditEntry, audit)):
        compiled = get_compiled(model)
        assert compiled is not None
        async with manager.engine.begin() as connection:
            await connection.run_sync(compiled.metadata.create_all)
    await pair.entries.create(make(_NewEntry, note="seed"))

    with SQLiteStatementRecorder().record(audit.engine.sync_engine) as captured:
        pair.audit_statements = captured
        yield pair


@pytest.fixture
def elevate_editor(editor_scope: ElevableScope) -> Body:
    """Authorize the editor scope as Ana at the executor test boundary."""
    boundary = Scope.from_segments("b1")
    decision = make(
        Decision, is_allowed=True, grant=make(Grant, subject="ana", role="editor", scope=boundary)
    )
    return partial(editor_scope.elevate, decision, at=boundary, catalog=CATALOG)
