"""Cancellation can leave an accepted DynamoDB write without an acknowledgement."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

import pytest

from loom.core.engine.post_commit import PostCommitChannel
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.uow.coordinator import OrderedCommits, RolledBack, Uncertain
from loom.core.stores.uow.scope import Frame, InvocationScope, invocation, invocation_error
from loom.stores.dynamodb.repository import DynamoDBRepository
from loom.testing import make
from tests.helpers.dynamodb import MotoTable
from tests.unit.core.uow._coordinator_fakes import PhasedStore

from .doubles import AUDIT, GatedDynamoWrite, Product, ProductCreate, ProductUpdate

Repository = DynamoDBRepository[Product, int]
Write = Callable[[Repository], Awaitable[object]]
_NOTE = "The DynamoDB write may still land after cancellation."


class TestDynamoDBCancelledWrite:
    @pytest.mark.parametrize(
        ("write", "requests", "acknowledged_items", "first_write"),
        [
            pytest.param(
                lambda repo: repo.create(make(ProductCreate, id=1)),
                ("put_item",),
                0,
                None,
                id="put-item",
            ),
            pytest.param(
                lambda repo: repo.create_many([make(ProductCreate, id=i) for i in range(1, 202)]),
                ("transact_write_items", "transact_write_items"),
                100,
                1,
                id="second-chunk",
            ),
            pytest.param(
                lambda repo: repo.update(0, make(ProductUpdate, name="updated")),
                ("update_item",),
                0,
                None,
                id="update-item",
            ),
            pytest.param(lambda repo: repo.delete(0), ("delete_item",), 0, None, id="delete-item"),
        ],
    )
    @pytest.mark.parametrize(
        ("complete", "late_acknowledgements"),
        [(GatedDynamoWrite.release, 1), (GatedDynamoWrite.reject, 0)],
        ids=["success", "rejection"],
    )
    async def test_cancelled_write_settles_before_worker_finishes(
        self,
        gated_write: tuple[GatedDynamoWrite, Repository],
        products_table: MotoTable,
        transactional_peer: PhasedStore,
        cancellation_coordinator: OrderedCommits,
        write: Write,
        requests: tuple[str, ...],
        acknowledged_items: int,
        first_write: int | None,
        complete: Callable[[GatedDynamoWrite], None],
        late_acknowledgements: int,
    ) -> None:
        client, repository = gated_write
        products_table.client.put_item(TableName=products_table.name, Item={"id": {"N": "0"}})
        client.cancel_on_acceptance(len(requests) - 1)
        hooks: list[str] = []
        drain = PostCommitChannel()

        with pytest.raises(asyncio.CancelledError, match="accepted write") as cancelled:
            async with invocation(cancellation_coordinator) as scope:
                scope.post_commit = PostCommitChannel()
                async with scope.frame(make(Frame, primary=DEFAULT_STORE)):
                    channel = InvocationScope.store_channel()
                    assert channel is not None
                    channel.enqueue_priority(lambda: hooks.append("priority"))
                    channel.enqueue_publish(lambda: hooks.append("publish"))
                    channel.enqueue(lambda: hooks.append("plain"))
                    async with scope.frame(make(Frame, primary=AUDIT)):
                        scope.participant_for(AUDIT, transactional_peer.owner, write=True)
                        transactional_peer.write("draft")
                    await write(repository)

        settled = scope.outcome
        assert settled is not None
        assert settled.stores == (
            make(RolledBack, key=AUDIT, cause=cancelled.value),
            make(Uncertain, key=DEFAULT_STORE, cause=cancelled.value),
        )
        assert getattr(cancelled.value, "__notes__", []) == [_NOTE]
        assert transactional_peer.ledger.calls_of(AUDIT) == ["begin", "rollback", "close"]
        assert tuple(client.started) == requests
        assert tuple(client.finished) == requests[:-1]
        assert set(products_table.items_by_id()) == {str(i) for i in range(acknowledged_items + 1)}
        participant = scope.participants[DEFAULT_STORE]
        assert (participant.first_write, participant.wrote) == (first_write, acknowledged_items > 0)

        scope.settle_post_commit(drain, cancelled.value)
        await drain.drain(committed=False)
        assert hooks == ["priority"]

        complete(client)
        await client.wait_for_finish()
        assert tuple(client.started) == tuple(client.finished) == requests
        assert len(client.acknowledged) == len(requests) - 1 + late_acknowledgements
        assert scope.outcome is settled

    async def test_caught_cancellation_still_poisons_the_invocation(
        self,
        gated_write: tuple[GatedDynamoWrite, Repository],
        cancellation_coordinator: OrderedCommits,
    ) -> None:
        client, repository = gated_write
        client.cancel_on_acceptance()

        async with (
            invocation(cancellation_coordinator) as scope,
            scope.frame(make(Frame, primary=DEFAULT_STORE, joined=frozenset({AUDIT}))),
        ):
            with pytest.raises(asyncio.CancelledError, match="accepted write") as cancelled:
                await repository.create(make(ProductCreate, id=1))

        assert scope.outcome is not None
        assert invocation_error(scope.outcome, None) is cancelled.value
        assert scope.outcome.stores == (
            make(RolledBack, key=AUDIT, cause=cancelled.value),
            make(Uncertain, key=DEFAULT_STORE, cause=cancelled.value),
        )

    async def test_direct_write_cancellation_says_the_write_may_still_land(
        self, gated_write: tuple[GatedDynamoWrite, Repository]
    ) -> None:
        client, repository = gated_write
        client.cancel_on_acceptance()

        with pytest.raises(asyncio.CancelledError, match="accepted write") as cancelled:
            await repository.create(make(ProductCreate, id=1))

        assert getattr(cancelled.value, "__notes__", []) == [_NOTE]
