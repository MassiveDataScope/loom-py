"""Test fixtures for this package."""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest

from loom.core.stores.repository import CursorCodec
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import compile_all, get_compiled
from loom.testing import make
from tests.helpers.persistence import SessionManagerAt
from tests.unit.core._doubles import SQLiteStatementRecorder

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
