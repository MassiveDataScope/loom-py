"""Cancellation can leave an accepted DynamoDB write without an acknowledgement."""

from __future__ import annotations

import asyncio

import pytest
from botocore.exceptions import ClientError

from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.uow.coordinator import OrderedCommits, RolledBack, Uncertain
from loom.core.stores.uow.scope import Frame, InvocationScope
from loom.stores.dynamodb.repository import DynamoDBRepository
from loom.testing import make
from tests.helpers.dynamodb import MotoTable
from tests.unit.core.uow._coordinator_fakes import PhasedStore

from .doubles import AUDIT, Product, ProductCreate, ProductUpdate, WriteCancellationExecutor

Repository = DynamoDBRepository[Product, int]
_UPDATE = (0, lambda repo: repo.update(0, make(ProductUpdate, name="updated")))
_BATCH = (1, lambda repo: repo.create_many([make(ProductCreate, id=i) for i in range(1, 202)]))
_SECOND_CHUNK = pytest.param(_BATCH, id="second-chunk")


class TestDynamoDBCancelledWrite:
    @pytest.mark.parametrize(
        "interrupted_write",
        [
            pytest.param(_UPDATE, id="update"),
            pytest.param((0, lambda repo: repo.delete(0)), id="delete"),
            _SECOND_CHUNK,
        ],
        indirect=True,
    )
    def test_caught_cancellation_settles_as_uncertain(
        self, interrupted_write: tuple[InvocationScope, asyncio.CancelledError]
    ) -> None:
        scope, cancelled = interrupted_write

        assert scope.outcome is not None
        assert scope.outcome.stores == (make(Uncertain, key=DEFAULT_STORE, cause=cancelled),)

    @pytest.mark.parametrize(
        ("interrupted_write", "recorded"),
        [(_UPDATE, (None, False)), (_BATCH, (0, True))],
        indirect=["interrupted_write"],
        ids=["first-request", "acknowledged-prefix"],
    )
    def test_only_acknowledgements_count_as_writes(
        self,
        interrupted_write: tuple[InvocationScope, asyncio.CancelledError],
        recorded: tuple[int | None, bool],
    ) -> None:
        scope, _ = interrupted_write
        participant = scope.participants[DEFAULT_STORE]
        assert (participant.first_write, participant.wrote) == recorded

    @pytest.mark.parametrize("interrupted_write", [_SECOND_CHUNK], indirect=True)
    @pytest.mark.usefixtures("interrupted_write")
    def test_acknowledged_chunk_stays_durable_at_settlement(
        self, products_table: MotoTable
    ) -> None:
        assert set(products_table.items_by_id()) == {str(id_) for id_ in range(1, 101)}

    @pytest.mark.parametrize("interrupted_write", [_SECOND_CHUNK], indirect=True)
    @pytest.mark.parametrize(
        ("existing_id", "result_type"),
        [(999, dict), (101, ClientError)],
        ids=["success", "rejection"],
    )
    async def test_late_worker_finishes_once_without_replay(
        self,
        gated_write: tuple[WriteCancellationExecutor, Repository],
        interrupted_write: tuple[InvocationScope, asyncio.CancelledError],
        products_table: MotoTable,
        existing_id: int,
        result_type: type[object],
    ) -> None:
        executor, _ = gated_write
        scope, _ = interrupted_write
        settled = scope.outcome
        request_states = [request.done() for request in executor.requests]
        products_table.client.put_item(
            TableName=products_table.name, Item={"id": {"N": str(existing_id)}}
        )

        executor.release()
        (result,) = await asyncio.wait_for(
            asyncio.gather(asyncio.wrap_future(executor.requests[1]), return_exceptions=True),
            timeout=10,
        )

        completed = (request_states, len(executor.requests), isinstance(result, result_type))
        assert completed == ([True, False], 2, True)
        assert scope.outcome is settled

    async def test_business_failure_preserves_the_original_write_cancellation(
        self,
        gated_write: tuple[WriteCancellationExecutor, Repository],
        cancellation_coordinator: tuple[OrderedCommits, PhasedStore],
    ) -> None:
        _, repository = gated_write
        coordinator, peer = cancellation_coordinator
        business_error = ValueError("order declined")
        command = make(ProductCreate, id=1)

        with pytest.raises(ValueError, match=str(business_error)):
            async with (
                InvocationScope.open(coordinator) as scope,
                scope.frame(make(Frame, primary=AUDIT, joined=frozenset({DEFAULT_STORE}))),
            ):
                scope.participant_for(AUDIT, peer.owner, write=True)
                peer.write("draft")
                with pytest.raises(asyncio.CancelledError) as cancelled:
                    await repository.create(command)
                raise business_error

        assert scope.outcome is not None
        assert scope.outcome.stores == (
            make(RolledBack, key=AUDIT, cause=business_error),
            make(Uncertain, key=DEFAULT_STORE, cause=cancelled.value),
        )

    async def test_direct_write_cancellation_says_the_write_may_still_land(
        self,
        gated_write: tuple[WriteCancellationExecutor, Repository],
    ) -> None:
        _, repository = gated_write

        with pytest.raises(asyncio.CancelledError) as cancelled:
            await repository.delete(0)

        assert getattr(cancelled.value, "__notes__", []) == [
            "The DynamoDB write may still land after cancellation."
        ]
