from __future__ import annotations

import asyncio

import pytest

from loom.core.errors import ScopeOwnershipError, UndeclaredStoreWrite
from loom.core.stores.uow.coordinator import OrderedCommits
from loom.core.stores.uow.scope import InvocationScope
from loom.testing.in_memory import InMemoryRepository

from .conftest import CodedTicket, CollectMutations, TablelessTicket, TicketCode


class TestInMemoryMutationCollection:
    async def test_creation_with_a_large_key_succeeds_without_collection(
        self, tickets: InMemoryRepository[TablelessTicket]
    ) -> None:
        key = 10**4800

        created = await tickets.create({"number": key})

        assert created.number == key

    async def test_collection_can_format_a_large_key(
        self,
        tickets: InMemoryRepository[TablelessTicket],
        collect_memory_mutations: CollectMutations,
    ) -> None:
        expected_key = "1" + "0" * 4800
        async with collect_memory_mutations() as scope:
            await tickets.create({"number": 10**4800})

        (event,) = scope.mutations
        assert event.entity == tickets.entity_name == "tablelessticket"
        assert event.tags == frozenset(
            {
                "tablelessticket:list",
                f"tablelessticket:id:{expected_key}",
                f"tablelessticket:number:{expected_key}",
            }
        )

    async def test_enum_identity_tags_use_the_value(
        self,
        coded_tickets: InMemoryRepository[CodedTicket],
        collect_memory_mutations: CollectMutations,
    ) -> None:
        async with collect_memory_mutations() as scope:
            await coded_tickets.create({"code": TicketCode.FIRST})

        (event,) = scope.mutations
        assert event.tags == frozenset(
            {"codedticket:list", "codedticket:id:first", "codedticket:code:first"}
        )

    async def test_a_collecting_scope_refuses_child_writes_before_storage(
        self,
        tickets: InMemoryRepository[TablelessTicket],
        collect_memory_mutations: CollectMutations,
    ) -> None:
        async with collect_memory_mutations() as scope:
            child = asyncio.create_task(tickets.create({"number": 17}))
            with pytest.raises(ScopeOwnershipError, match="other than the one that owns it"):
                await child

        assert (await tickets.get_by_id(17), scope.mutations) == (None, [])

    async def test_a_read_only_invocation_refuses_writes_before_storage(
        self, tickets: InMemoryRepository[TablelessTicket]
    ) -> None:
        async with InvocationScope.open(OrderedCommits({}), read_only=True):
            with pytest.raises(UndeclaredStoreWrite, match="the enclosing execution is read-only"):
                await tickets.create({"number": 17})

        assert await tickets.get_by_id(17) is None
