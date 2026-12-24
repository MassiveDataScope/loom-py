"""Test fixtures for this package."""

from __future__ import annotations

from collections.abc import AsyncIterator
from functools import partial
from typing import Any, Protocol

import pytest

from loom.core.authz import Decision, ElevableScope, Grant, Scope
from loom.core.engine.plan import (
    ComputeStep,
    ExecutionPlan,
    ExistsStep,
    InputBinding,
    LoadStep,
    ParamBinding,
    RuleStep,
)
from loom.core.stores.repository import CursorCodec
from loom.core.use_case import Input, UseCase
from loom.core.use_case.markers import LookupKind, SourceKind
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import compile_all, get_compiled
from loom.testing import make
from tests.helpers.persistence import SessionManagerAt
from tests.unit.core._doubles import SQLiteStatementRecorder
from tests.unit.core.authz._elevation_doubles import CATALOG
from tests.unit.core.engine._lifecycle_doubles import Body

from ._doubles import AUDIT, _AuditEntry, _NewEntry, _Order, _Stores


class DeclareUseCase(Protocol):
    def __call__(
        self,
        command_type: type[Any],
        *,
        rules: tuple[Any, ...] = (),
        computes: tuple[Any, ...] = (),
    ) -> type[UseCase[Any, None]]: ...


@pytest.fixture
def declare_use_case() -> DeclareUseCase:
    """Declare a use case taking a ``member_id`` and a command, with the steps given."""

    def _declare(
        command_type: type[Any], *, rules: tuple[Any, ...] = (), computes: tuple[Any, ...] = ()
    ) -> type[UseCase[Any, None]]:
        class Declared(UseCase[Any, None]):
            async def execute(self, member_id: int, command: Any = Input()) -> None:
                return None

        Declared.execute.__annotations__["command"] = command_type
        Declared.rules = rules
        Declared.computes = computes
        return Declared

    return _declare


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


@pytest.fixture
def snapshot_plan() -> ExecutionPlan:
    """A plan with primitive, input, load, exists, compute and rule entries."""

    class SimpleUseCase:
        pass

    class CreateProductCmd:
        pass

    class Product:
        pass

    def _normalize(cmd: object, fields: frozenset[str]) -> object:
        return cmd

    def _rule_step_fn(cmd: object, fields: frozenset[str]) -> None:
        pass

    return make(
        ExecutionPlan,
        use_case_type=SimpleUseCase,
        param_bindings=(make(ParamBinding, name="user_id", annotation=int),),
        input_binding=make(InputBinding, name="cmd", command_type=CreateProductCmd),
        load_steps=(
            make(
                LoadStep,
                name="product",
                entity_type=Product,
                source_kind=SourceKind.PARAM,
                source_name="user_id",
                lookup_kind=LookupKind.BY_ID,
                against="id",
                profile="detail",
            ),
        ),
        exists_steps=(
            make(
                ExistsStep,
                name="taken",
                entity_type=Product,
                source_kind=SourceKind.PARAM,
                source_name="user_id",
                against="owner_id",
            ),
        ),
        compute_steps=(make(ComputeStep, fn=_normalize),),
        rule_steps=(make(RuleStep, fn=_rule_step_fn),),
    )
