"""Two Mongo stores on one replica set, each with a client of its own (ADR 0008, T046, T048).

The audit client's command listener sees every command sent through it.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any

import pytest
from pymongo import AsyncMongoClient

from loom.core.errors import ForeignSessionError, UndeclaredStoreWrite
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.uow.abc import UowEvent
from loom.core.stores.uow.coordinator import (
    InvocationOutcome,
    OrderedCommits,
    RolledBack,
    StoreOutcome,
)
from loom.core.stores.uow.scope import Frame, InvocationScope
from loom.stores.mongo.uow import MongoSessions, MongoUnitOfWorkFactory
from loom.testing import make
from tests.unit.core.repository.contract._doubles import CreateOrder, OrderStatus

from ._doubles import AUDIT, _Audit

pytestmark = [pytest.mark.integration, pytest.mark.mongo, pytest.mark.timeout(60)]


def _coordinator(default: AsyncMongoClient[Any], audit: _Audit) -> OrderedCommits:
    return OrderedCommits(
        {
            DEFAULT_STORE: MongoUnitOfWorkFactory.transactional(default, store=DEFAULT_STORE),
            AUDIT: MongoUnitOfWorkFactory.transactional(audit.client, AUDIT),
        }
    )


def _order() -> CreateOrder:
    return make(
        CreateOrder,
        id=1,
        customer="c",
        amount=1,
        status=OrderStatus.PENDING,
        created_at=datetime(2026, 1, 1, 12, 0),
    )


class TestUndeclaredWrite:
    async def test_an_undeclared_write_sends_no_command(
        self, mongo_client: AsyncMongoClient[Any], audit: _Audit
    ) -> None:
        order = _order()
        async with (
            InvocationScope.open(_coordinator(mongo_client, audit)) as scope,
            scope.frame(Frame(DEFAULT_STORE)),
        ):
            with pytest.raises(UndeclaredStoreWrite, match="store 'audit'"):
                await audit.orders.create(order)

        assert audit.commands.names == []

    async def test_a_joined_write_commits_with_the_invocation(
        self, mongo_client: AsyncMongoClient[Any], audit: _Audit
    ) -> None:
        async with (
            InvocationScope.open(_coordinator(mongo_client, audit)) as scope,
            scope.frame(Frame(DEFAULT_STORE, frozenset({AUDIT}))),
        ):
            await audit.orders.create(_order())

        assert audit.commands.names[-2:] == ["insert", "commitTransaction"]
        assert await audit.orders.count() == 1

    async def test_each_store_joins_a_session_of_its_own_client(
        self, mongo_client: AsyncMongoClient[Any], audit: _Audit
    ) -> None:
        async with (
            InvocationScope.open(_coordinator(mongo_client, audit)) as scope,
            scope.frame(Frame(DEFAULT_STORE, frozenset({AUDIT}))),
        ):
            default = MongoSessions(mongo_client, store=DEFAULT_STORE).active_session
            joined = MongoSessions(audit.client, AUDIT).active_session
            assert default is not None
            assert joined is not None
            assert default.client is mongo_client
            assert joined.client is audit.client
            foreign = MongoSessions(audit.client, store=DEFAULT_STORE)
            with pytest.raises(ForeignSessionError):
                foreign(True)

    async def test_a_commit_the_server_refuses_sends_no_abort(
        self, mongo_client: AsyncMongoClient[Any], audit: _Audit, caplog: pytest.LogCaptureFixture
    ) -> None:
        async with InvocationScope.open(_audit_only(audit)) as scope:
            async with scope.frame(Frame(AUDIT)):
                await audit.orders.create(_order())
                await mongo_client.admin.command({"killSessions": [_lsid(audit)]})
            with caplog.at_level(logging.ERROR):
                outcome = await scope.coordinator.finish(scope, None)

        assert _outcome_types(outcome) == [RolledBack]
        assert audit.commands.names[-1] == "commitTransaction"
        assert "abortTransaction" not in audit.commands.names
        assert UowEvent.ROLLBACK_FAILED not in caplog.text
        assert await audit.orders.count() == 0


def _audit_only(audit: _Audit) -> OrderedCommits:
    return OrderedCommits({AUDIT: MongoUnitOfWorkFactory.transactional(audit.client, AUDIT)})


def _lsid(audit: _Audit) -> Any:
    session = MongoSessions(audit.client, AUDIT).active_session
    assert session is not None
    return session.session_id


def _outcome_types(outcome: InvocationOutcome) -> list[type[StoreOutcome]]:
    return [type(store) for store in outcome.stores]
