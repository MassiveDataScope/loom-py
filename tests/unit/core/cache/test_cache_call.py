"""Binding contract of ``@cache_call``: the key, the wrapper and ``wrap_methods``.

The decorator declares and the composition root binds, so everything observable
about a cached call lives here: the key is the arguments and nothing else, a
hit and a miss answer the same shape, concurrent callers share one load, a
predicate can refuse to store an answer, and a cache failure never fails a call
that already produced its result.

The suites that observe TTLs and write failures drive a ``CountingCacheStore``
or a double that raises, because ``_ConfiguredCalls`` takes a ``CacheStore``
rather than a gateway; the round-trip suites drive the real ``CacheGateway``
over a serialized memory alias, which is what a deployment gets.
"""

from __future__ import annotations

import asyncio
import dataclasses
import enum
import functools
import hashlib
import logging
import random
import socket
from contextvars import ContextVar
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any, NamedTuple
from uuid import UUID

import attrs
import msgspec
import pytest
from pydantic import BaseModel

from loom.core.cache import CachedCalls
from loom.core.cache.calls import _render, _UnconfiguredCalls
from loom.core.cache.decorators import cache_call
from loom.core.cache.event import CacheEvent
from loom.core.di.container import LoomContainer
from loom.core.errors import InvalidType
from loom.testing import make
from tests.helpers.loggers import CapturedLog

from ._doubles import (
    CALL_TTL,
    QUERY_Q_KEY,
    SEPARATE_AND_CACHED,
    CallConfigFactory,
    ConfiguredCallsFactory,
    CountingCacheStore,
    ExplodingCodec,
    GatewayFactory,
    PairOutcomes,
    RaisingBackend,
    ReadOutageBackend,
    RunsAndEntries,
    WriteOutageBackend,
)


class AcmeCallDoc(msgspec.Struct):
    """Return element inside the msgspec grammar."""

    title: str


class AcmeCallPydanticDoc(BaseModel):
    """Return type that only the pydantic branch can describe."""

    title: str


class OldDoc(msgspec.Struct):
    """Shape a previous deployment wrote under the key."""

    title: str


class NewDoc(msgspec.Struct):
    """Same read after the model gained a required field."""

    title: str
    author: str


class OldPydanticDoc(BaseModel):
    """Pydantic shape a previous deployment wrote under the key."""

    title: str


class NewPydanticDoc(BaseModel):
    """Same read after the pydantic model gained a required field."""

    title: str
    author: str


class AcmeCallLooseDoc(BaseModel):
    """Model whose ``Any`` field the JSON-mode dump changes shape of."""

    stale: bool
    moment: Any


@cache_call(version=3)
async def known_call(query: str, limit: int = 10) -> AcmeCallDoc:
    """Call whose key the suite asserts as a literal string."""
    return make(AcmeCallDoc, title=f"{query}:{limit}")


class TestWrappingIsIdempotent:
    """AC1: a wrapper is never wrapped again, so a call writes once."""

    async def test_wrapping_a_wrapper_returns_the_very_same_object(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """``functools.wraps`` copies the policy, so the marker cannot tell them apart."""

        @cache_call()
        async def fetch(query: str) -> AcmeCallDoc:
            return make(AcmeCallDoc, title=query)

        calls = configured_calls(CountingCacheStore())
        wrapped = calls.wrap(fetch)

        assert calls.wrap(wrapped) is wrapped

    async def test_a_call_through_a_rewrapped_function_writes_once(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """A double wrap would store the same key twice, once per layer."""

        @cache_call()
        async def fetch(query: str) -> AcmeCallDoc:
            return make(AcmeCallDoc, title=query)

        backend = CountingCacheStore()
        calls = configured_calls(backend)
        rewrapped = calls.wrap(calls.wrap(fetch))

        await rewrapped("q")

        assert len(backend.set_ttls) == 1

    async def test_an_unmarked_coroutine_is_returned_unchanged(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """Only a declared call is bound; everything else passes through."""

        async def fetch(query: str) -> AcmeCallDoc:
            return make(AcmeCallDoc, title=query)

        assert configured_calls(CountingCacheStore()).wrap(fetch) is fetch

    async def test_an_uncacheable_return_type_warns_once_and_returns_the_function(
        self, call_warnings: CapturedLog, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """A mapping return has no codec, so the coroutine runs uncached."""

        @cache_call()
        async def fetch(query: str) -> dict[str, Any]:
            return {"title": query}

        calls = configured_calls(CountingCacheStore())

        assert calls.wrap(fetch) is fetch
        calls.wrap(fetch)

        assert call_warnings.levels(CacheEvent.CALL_NOT_CACHEABLE) == [logging.WARNING]


class TestAPartialThatCopiedTheMarkerIsRefusedWhenWrapped:
    """``update_wrapper`` copies the name and the policy without the decorator."""

    @pytest.mark.parametrize("assigned", [functools.WRAPPER_ASSIGNMENTS, ()], ids=["named", "bare"])
    @pytest.mark.parametrize("configured", [True, False], ids=["configured", "unconfigured"])
    def test_the_binder_refuses_it(
        self, configured: bool, assigned: tuple[str, ...], configured_calls: ConfiguredCallsFactory
    ) -> None:
        """Wrapped, it would share every entry of the coroutine it copied."""

        @cache_call()
        async def fetch(query: str) -> AcmeCallDoc:
            return make(AcmeCallDoc, title=query)

        copied = functools.update_wrapper(functools.partial(fetch, "q"), fetch, assigned)
        calls = configured_calls(CountingCacheStore()) if configured else _UnconfiguredCalls()

        with pytest.raises(InvalidType, match="qualified name of its own"):
            calls.wrap(copied)

    @pytest.mark.parametrize("configured", [True, False], ids=["configured", "unconfigured"])
    def test_a_partial_of_a_built_wrapper_is_returned_unchanged(
        self, configured: bool, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """It calls the cached wrapper, which keys on every argument."""

        @cache_call()
        async def fetch(query: str) -> AcmeCallDoc:
            return make(AcmeCallDoc, title=query)

        built = configured_calls(CountingCacheStore()).wrap(fetch)
        copied = functools.update_wrapper(functools.partial(built, "q"), built)
        calls = configured_calls(CountingCacheStore()) if configured else _UnconfiguredCalls()

        assert calls.wrap(copied) is copied


class TestTheKeyIsTheArguments:
    """AC2: equal arguments, however they were written, share one entry."""

    async def test_equal_arguments_run_the_body_once(
        self, configured_calls: ConfiguredCallsFactory, open_gateway: GatewayFactory
    ) -> None:
        runs = 0

        @cache_call()
        async def fetch(query: str) -> AcmeCallDoc:
            nonlocal runs
            runs += 1
            return make(AcmeCallDoc, title=query)

        wrapped = configured_calls(open_gateway("calls_equal_args")).wrap(fetch)

        first = await wrapped("q")
        second = await wrapped("q")

        assert runs == 1
        assert first == second == make(AcmeCallDoc, title="q")

    async def test_different_arguments_run_the_body_twice(
        self, configured_calls: ConfiguredCallsFactory, open_gateway: GatewayFactory
    ) -> None:
        runs = 0

        @cache_call()
        async def fetch(query: str) -> AcmeCallDoc:
            nonlocal runs
            runs += 1
            return make(AcmeCallDoc, title=query)

        wrapped = configured_calls(open_gateway("calls_other_args")).wrap(fetch)

        await wrapped("a")
        await wrapped("b")

        assert runs == 2

    async def test_an_omitted_default_and_an_explicit_one_share_the_key(
        self, configured_calls: ConfiguredCallsFactory, open_gateway: GatewayFactory
    ) -> None:
        """``apply_defaults`` binds the default, so the two calls agree."""
        runs = 0

        @cache_call()
        async def fetch(query: str, limit: int = 10) -> AcmeCallDoc:
            nonlocal runs
            runs += 1
            return make(AcmeCallDoc, title=f"{query}:{limit}")

        wrapped = configured_calls(open_gateway("calls_defaults")).wrap(fetch)

        await wrapped("q")
        await wrapped("q", limit=10)

        assert runs == 1

    async def test_a_positional_and_a_keyword_argument_share_the_key(
        self, configured_calls: ConfiguredCallsFactory, open_gateway: GatewayFactory
    ) -> None:
        """Binding normalises both spellings onto one parameter."""
        runs = 0

        @cache_call()
        async def fetch(query: str) -> AcmeCallDoc:
            nonlocal runs
            runs += 1
            return make(AcmeCallDoc, title=query)

        wrapped = configured_calls(open_gateway("calls_positional")).wrap(fetch)

        await wrapped("q")
        await wrapped(query="q")

        assert runs == 1

    async def test_keyword_arguments_in_a_different_order_share_the_key(
        self, configured_calls: ConfiguredCallsFactory, open_gateway: GatewayFactory
    ) -> None:
        """The ``**kwargs`` mapping is sorted like every other mapping."""
        runs = 0

        @cache_call()
        async def fetch(**criteria: int) -> AcmeCallDoc:
            nonlocal runs
            runs += 1
            return make(AcmeCallDoc, title=str(sorted(criteria.items())))

        wrapped = configured_calls(open_gateway("calls_kwargs_order")).wrap(fetch)

        await wrapped(a=1, b=2)
        await wrapped(b=2, a=1)

        assert runs == 1

    async def test_a_frozenset_argument_is_cacheable(
        self, configured_calls: ConfiguredCallsFactory, open_gateway: GatewayFactory
    ) -> None:
        """A set has a rendering at all, so a call taking one is not skipped."""
        runs = 0

        @cache_call()
        async def fetch(tags: frozenset[str]) -> AcmeCallDoc:
            nonlocal runs
            runs += 1
            return make(AcmeCallDoc, title=str(sorted(tags)))

        wrapped = configured_calls(open_gateway("calls_frozenset")).wrap(fetch)

        await wrapped(frozenset({"a", "b"}))
        await wrapped(frozenset({"b", "a"}))

        assert runs == 1

    def test_a_set_renders_sorted_rather_than_in_its_iteration_order(self) -> None:
        """``{1, 8}`` iterates ``8, 1``: the rendering must not inherit that.

        Two equal sets iterate identically, so a behavioural test cannot tell a
        sorted rendering from the raw one. The rendering itself can.
        """
        assert list(frozenset({1, 8})) == [8, 1]

        assert _render({"tags": frozenset({1, 8})}) == [
            "builtins.dict",
            [
                [
                    ["builtins.str", "tags"],
                    ["builtins.frozenset", [["builtins.int", 1], ["builtins.int", 8]]],
                ]
            ],
        ]


class AcmeCallColour(enum.Enum):
    """Enum member whose value is exactly the string it renders to."""

    RED = "red"


class Shade(enum.StrEnum):
    """``isinstance(Shade.RED, str)`` is ``True``, so no ``isinstance`` rule can tag it."""

    RED = "red"


class Rank(enum.IntEnum):
    """The same trap on the integer side."""

    ONE = 1


class Query(msgspec.Struct):
    """Struct whose one field holds whatever the suite nests inside it."""

    when: Any


@dataclasses.dataclass(frozen=True)
class Window:
    """Stdlib dataclass, which the walk descends through its fields."""

    start: Any


class Endpoints(NamedTuple):
    """A ``tuple`` subclass, so it renders under its own concrete type."""

    left: str
    right: str


@attrs.define
class Sensor:
    """An ``attrs`` class, which neither structural branch of the walk knows.

    :func:`msgspec.to_builtins` expands it into a mapping, so it is the one
    shape that reaches the recursive branch of ``_render_leaf``.
    """

    name: str
    reading: Any


class IdentityKey(msgspec.Struct, eq=False):
    """Mapping key equal only to itself, though it renders like its twin.

    Two of them live side by side in one mapping and render identically, which
    is the only way to observe that pairs are ordered by the **whole** pair:
    ordering by the encoded key alone would leave two such pairs to
    ``list.sort``'s stability, and therefore to insertion order.
    """

    name: str


_ERASED_SCALARS: list[tuple[Any, Any]] = [
    (datetime(2020, 1, 1), "2020-01-01T00:00:00"),
    (date(2020, 1, 1), "2020-01-01"),
    (UUID(int=1), "00000000-0000-0000-0000-000000000001"),
    (Decimal("1"), "1"),
    (b"a", "YQ=="),
    (bytearray(b"a"), b"a"),
    (memoryview(b"a"), b"a"),
    (AcmeCallColour.RED, "red"),
    (Shade.RED, "red"),
    (Rank.ONE, 1),
]
"""Each shape beside the scalar msgspec renders it to, which used to be one key."""

_ERASED_SCALAR_IDS = [
    "datetime",
    "date",
    "uuid",
    "decimal",
    "bytes",
    "bytearray",
    "memoryview",
    "enum",
    "str-enum",
    "int-enum",
]

_NESTED_ARGUMENTS: list[tuple[Any, Any]] = [
    (make(Query, when=datetime(2020, 1, 1)), make(Query, when="2020-01-01T00:00:00")),
    (make(Window, start=datetime(2020, 1, 1)), make(Window, start="2020-01-01T00:00:00")),
    ([datetime(2020, 1, 1)], ["2020-01-01T00:00:00"]),
    ({"when": datetime(2020, 1, 1)}, {"when": "2020-01-01T00:00:00"}),
    ({datetime(2020, 1, 1)}, {"2020-01-01T00:00:00"}),
    (make(Query, when=AcmeCallColour.RED), make(Query, when="red")),
    (make(Query, when={"a"}), make(Query, when=["a"])),
]
"""A typed value and its erased twin, each nested one level down."""

_NESTED_ARGUMENT_IDS = [
    "datetime-in-a-struct",
    "datetime-in-a-dataclass",
    "datetime-in-a-list",
    "datetime-in-a-mapping-value",
    "datetime-in-a-set",
    "enum-in-a-struct",
    "set-in-a-struct",
]


class TestAValueDoesNotShareTheKeyOfWhatItRendersTo:
    """AC1: the type of an argument separates entries, not only its content."""

    def test_every_shape_renders_to_a_different_value(self) -> None:
        """Ten types whose renderings used to collapse onto four scalars."""
        encodings = {msgspec.json.encode(_render(typed)) for typed, _ in _ERASED_SCALARS}

        assert len(encodings) == len(_ERASED_SCALARS)

    @pytest.mark.parametrize(("typed", "erased"), _ERASED_SCALARS, ids=_ERASED_SCALAR_IDS)
    def test_the_rendering_differs_from_the_scalar_it_used_to_erase_to(
        self, typed: Any, erased: Any
    ) -> None:
        assert _render(typed) != _render(erased)

    @pytest.mark.parametrize(("typed", "erased"), _ERASED_SCALARS, ids=_ERASED_SCALAR_IDS)
    async def test_the_two_are_two_entries_and_each_one_is_still_cached(
        self, typed: Any, erased: Any, pair_outcomes: PairOutcomes
    ) -> None:
        assert await pair_outcomes(typed, erased) == SEPARATE_AND_CACHED


class TestANestedValueKeepsItsType:
    """AC2: the walk reaches a value before msgspec can flatten it.

    This is the case a leaf-only fix would have left broken, and the one
    ``builtin_types=`` cannot reach: a struct handed whole to
    :func:`msgspec.to_builtins` comes back with its ``datetime`` already a
    string, and its ``Enum`` and ``set`` already erased.
    """

    @pytest.mark.parametrize(("typed", "erased"), _NESTED_ARGUMENTS, ids=_NESTED_ARGUMENT_IDS)
    def test_the_renderings_differ(self, typed: Any, erased: Any) -> None:
        assert _render(typed) != _render(erased)

    @pytest.mark.parametrize(("typed", "erased"), _NESTED_ARGUMENTS, ids=_NESTED_ARGUMENT_IDS)
    async def test_the_two_are_two_entries_and_each_one_is_still_cached(
        self, typed: Any, erased: Any, pair_outcomes: PairOutcomes
    ) -> None:
        assert await pair_outcomes(typed, erased) == SEPARATE_AND_CACHED


class TestTheShapeOfAContainerIsPartOfTheKey:
    """AC3: a list, a tuple, a set and a frozenset are four arguments."""

    def test_four_containers_with_the_same_members_render_four_ways(self) -> None:
        containers: list[Any] = [["a", "b"], ("a", "b"), {"a", "b"}, frozenset({"a", "b"})]

        encodings = {msgspec.json.encode(_render(container)) for container in containers}

        assert len(encodings) == len(containers)

    def test_a_named_tuple_renders_under_its_own_concrete_type(self) -> None:
        """It is a ``tuple``, so the tuple branch catches it and labels it as itself."""
        assert _render(Endpoints("a", "b")) != _render(("a", "b"))

    def test_a_struct_and_a_mapping_with_the_same_fields_differ(self) -> None:
        assert _render(make(Query, when="x")) != _render({"when": "x"})

    async def test_a_list_and_a_tuple_are_two_entries_and_each_one_is_still_cached(
        self, pair_outcomes: PairOutcomes
    ) -> None:
        assert await pair_outcomes(["a", "b"], ("a", "b")) == SEPARATE_AND_CACHED


class TestAMappingKeepsEveryPair:
    """AC4: two keys that render alike stay two pairs instead of collapsing."""

    def test_two_keys_that_used_to_collapse_stay_two_pairs(self) -> None:
        """The old rendering was ``{"red": 2}``: one pair short of the argument."""
        rendered = _render({AcmeCallColour.RED: 1, "red": 2})

        assert len(rendered[1]) == 2

    def test_the_mapping_differs_from_the_one_it_used_to_render_as(self) -> None:
        assert _render({AcmeCallColour.RED: 1, "red": 2}) != _render({"red": 2})

    async def test_the_two_mappings_are_two_entries_and_each_one_is_still_cached(
        self, pair_outcomes: PairOutcomes
    ) -> None:
        mixed = {AcmeCallColour.RED: 1, "red": 2}

        assert await pair_outcomes(mixed, {"red": 2}) == SEPARATE_AND_CACHED

    def test_two_keys_with_identical_renderings_are_still_two_pairs(self) -> None:
        """A ``dict`` built from the pairs would keep one of them and lose the other.

        The type label separates most keys on its own; two keys of one type
        that render alike are what the pair list itself is for.
        """
        first, second = make(IdentityKey, name="a"), make(IdentityKey, name="a")

        assert len(_render({first: 1, second: 2})[1]) == 2


class TestTheTypeLabelCannotBeForged:
    """AC5: a caller's own list is labelled too, so it cannot pose as a label."""

    def test_the_literal_pair_the_renderer_emits_is_itself_labelled_a_list(self) -> None:
        forged = _render(["datetime.datetime", "2020-01-01T00:00:00"])

        assert forged[0] == "builtins.list"

    async def test_the_forged_pair_and_the_datetime_are_two_entries(
        self, pair_outcomes: PairOutcomes
    ) -> None:
        forged = ["datetime.datetime", "2020-01-01T00:00:00"]

        assert await pair_outcomes(datetime(2020, 1, 1), forged) == SEPARATE_AND_CACHED


class TestAnObjectMsgspecExpandsIsWalkedOnce:
    """FR-093: what ``to_builtins`` turns into a container is rendered in turn.

    An ``attrs`` class is the shape that gets here: a mapping, a set, a list, a
    tuple, a ``msgspec.Struct`` and a stdlib dataclass are all dispatched
    before the leaf, and a ``NamedTuple`` is a ``tuple``.
    """

    def test_the_expansion_is_discriminated_like_any_other_mapping(self) -> None:
        """Without the recursive branch the expansion stays a bare ``dict``."""
        rendered = _render(Sensor(name="a", reading=1))

        assert rendered[0].endswith(".Sensor")
        assert rendered[1] == _render({"name": "a", "reading": 1})

    def test_what_the_expansion_erased_stays_erased(self) -> None:
        """FR-093's stated limitation: msgspec flattens the fields before the walk sees them.

        The walk descends a struct and a dataclass itself, so it reaches their
        fields untouched; an ``attrs`` class it only sees expanded, with its
        ``datetime`` already a string. That is one key for two arguments, and
        it is the documented residual case rather than a defect.
        """
        assert _render(Sensor(name="a", reading=datetime(2020, 1, 1))) == _render(
            Sensor(name="a", reading="2020-01-01T00:00:00")
        )

    async def test_two_attrs_arguments_are_two_entries_and_each_one_is_cached(
        self, pair_outcomes: PairOutcomes
    ) -> None:
        first, second = Sensor(name="a", reading=1), Sensor(name="b", reading=1)

        assert await pair_outcomes(first, second) == SEPARATE_AND_CACHED


class TestThePairOrderOfAMappingIsTotal:
    """AC6: no part of a mapping's rendering depends on insertion order."""

    def test_two_keys_that_encode_identically_render_the_same_either_way(self) -> None:
        """Two pairs differing only in the value: only the whole pair orders them.

        That there really are two pairs is pinned by
        ``TestAMappingKeepsEveryPair``, so this assertion cannot hold for an
        empty reason.
        """
        first, second = make(IdentityKey, name="a"), make(IdentityKey, name="a")

        assert _render({first: 1, second: 2}) == _render({second: 2, first: 1})


class TestTheKeyIsTheDocumentedString:
    """FR-083: the key format and the full digest, asserted as values."""

    async def test_the_stored_key_is_the_documented_string(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """The digest covers the bound default too.

        The rendered arguments are one labelled pair per parameter, ordered by
        the encoding of the whole pair.
        """
        backend = CountingCacheStore()

        await configured_calls(backend).wrap(known_call)("q")

        rendered = [
            "builtins.dict",
            [
                [["builtins.str", "limit"], ["builtins.int", 10]],
                [["builtins.str", "query"], ["builtins.str", "q"]],
            ],
        ]
        digest = hashlib.sha256(msgspec.json.encode(rendered)).hexdigest()
        expected = f"call:{known_call.__module__}.{known_call.__qualname__}:v3:{digest}"
        assert list(backend.data) == [expected]

    async def test_the_digest_is_the_full_sha256(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """Not ``stable_hash``: these arguments are often chosen by a model."""
        backend = CountingCacheStore()

        await configured_calls(backend).wrap(known_call)("q")

        digest = next(iter(backend.data)).rsplit(":", 1)[1]
        assert len(digest) == 64
        assert set(digest) <= set("0123456789abcdef")


class TestConcurrentCallersShareOneLoad:
    """AC3: a burst on a cold key runs the body once."""

    async def test_two_concurrent_calls_run_the_body_once(
        self, configured_calls: ConfiguredCallsFactory, open_gateway: GatewayFactory
    ) -> None:
        runs = 0

        @cache_call()
        async def fetch(query: str) -> AcmeCallDoc:
            nonlocal runs
            runs += 1
            await asyncio.sleep(0.01)
            return make(AcmeCallDoc, title=query)

        wrapped = configured_calls(open_gateway("calls_single_flight")).wrap(fetch)

        first, second = await asyncio.gather(wrapped("q"), wrapped("q"))

        assert runs == 1
        assert first == second == make(AcmeCallDoc, title="q")


class TestAHitAnswersWhatAMissAnswered:
    """AC4: the declared type survives the round trip on both paths."""

    async def test_a_list_of_structs_round_trips(
        self, configured_calls: ConfiguredCallsFactory, open_gateway: GatewayFactory
    ) -> None:
        @cache_call()
        async def fetch(query: str) -> list[AcmeCallDoc]:
            return [make(AcmeCallDoc, title=query)]

        wrapped = configured_calls(open_gateway("calls_struct_list")).wrap(fetch)

        assert await wrapped("q") == await wrapped("q") == [make(AcmeCallDoc, title="q")]

    async def test_a_pydantic_model_round_trips(
        self, configured_calls: ConfiguredCallsFactory, open_gateway: GatewayFactory
    ) -> None:
        """The L13 shape: a pydantic value used to raise on write and read as a miss."""

        @cache_call()
        async def fetch(query: str) -> AcmeCallPydanticDoc:
            return AcmeCallPydanticDoc(title=query)

        wrapped = configured_calls(open_gateway("calls_pydantic")).wrap(fetch)

        assert await wrapped("q") == await wrapped("q") == AcmeCallPydanticDoc(title="q")

    async def test_an_optional_list_of_models_round_trips(
        self, configured_calls: ConfiguredCallsFactory, open_gateway: GatewayFactory
    ) -> None:
        @cache_call()
        async def fetch(query: str) -> list[AcmeCallPydanticDoc] | None:
            return [AcmeCallPydanticDoc(title=query)]

        wrapped = configured_calls(open_gateway("calls_optional_models")).wrap(fetch)

        assert await wrapped("q") == await wrapped("q") == [AcmeCallPydanticDoc(title="q")]

    async def test_the_wrapper_carries_resolved_annotations(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """The wrapper answers for itself, with the metadata a schema needs.

        ``functools.wraps`` would leave the strings of the declaring module
        behind; the resolved hints keep ``Annotated`` metadata, which is where
        a tool parameter's description lives.
        """

        @cache_call()
        async def fetch(query: str) -> AcmeCallDoc:
            return make(AcmeCallDoc, title=query)

        wrapped = configured_calls(CountingCacheStore()).wrap(fetch)

        assert wrapped.__annotations__ == {"query": str, "return": AcmeCallDoc}


class TestUnlessRefusesToStore:
    """AC5: an answer the caller calls worthless is returned but never stored."""

    async def test_an_empty_answer_is_returned_and_not_stored(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        runs = 0

        @cache_call(unless=lambda docs: not docs)
        async def fetch(query: str) -> list[AcmeCallDoc]:
            nonlocal runs
            runs += 1
            return []

        backend = CountingCacheStore()
        wrapped = configured_calls(backend).wrap(fetch)

        assert await wrapped("q") == []
        assert await wrapped("q") == []
        assert runs == 2
        assert backend.data == {}
        assert backend.set_ttls == []

    async def test_a_non_empty_answer_is_stored(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        @cache_call(unless=lambda docs: not docs)
        async def fetch(query: str) -> list[AcmeCallDoc]:
            return [make(AcmeCallDoc, title=query)]

        backend = CountingCacheStore()
        wrapped = configured_calls(backend).wrap(fetch)

        await wrapped("q")

        assert len(backend.data) == 1

    async def test_a_skipped_result_is_the_body_own_object(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """FR-086c: the one path where the caller is not handed a decoded value.

        ``moment`` is typed ``Any``, so the codec's JSON-mode dump would turn
        the ``datetime`` into a ``str``. A skipped result never reaches the
        codec, so the caller gets the object the body built.
        """
        moment = datetime(2026, 9, 8, tzinfo=UTC)

        @cache_call(unless=lambda doc: doc.stale)
        async def fetch(*, stale: bool) -> AcmeCallLooseDoc:
            return AcmeCallLooseDoc(stale=stale, moment=moment)

        backend = CountingCacheStore()
        wrapped = configured_calls(backend).wrap(fetch)

        skipped = await wrapped(stale=True)
        stored = await wrapped(stale=False)

        assert skipped.moment is moment
        assert isinstance(stored.moment, str)
        assert len(backend.data) == 1

    async def test_a_predicate_that_raises_propagates_and_stores_nothing(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """A broken predicate is a bug in the caller, not something to swallow."""

        def explode(_result: object) -> bool:
            raise RuntimeError("broken predicate")

        @cache_call(unless=explode)
        async def fetch(query: str) -> list[AcmeCallDoc]:
            return [make(AcmeCallDoc, title=query)]

        backend = CountingCacheStore()
        wrapped = configured_calls(backend).wrap(fetch)

        with pytest.raises(RuntimeError, match="broken predicate"):
            await wrapped("q")

        assert backend.data == {}


class TestTheKeyNamesTheFunctionAndItsVersion:
    """AC6: nothing but this function, at this version, reads its entries."""

    async def test_bumping_the_version_changes_the_key(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        @cache_call(version=1)
        async def fetch_v1(query: str) -> AcmeCallDoc:
            return make(AcmeCallDoc, title=query)

        @cache_call(version=2)
        async def fetch_v2(query: str) -> AcmeCallDoc:
            return make(AcmeCallDoc, title=query)

        fetch_v2.__qualname__ = fetch_v1.__qualname__
        backend = CountingCacheStore()
        calls = configured_calls(backend)

        await calls.wrap(fetch_v1)("q")
        await calls.wrap(fetch_v2)("q")

        assert len(backend.data) == 2

    async def test_the_same_qualname_in_two_modules_gives_two_keys(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """The module is in the key, so two homonyms never share an entry."""

        @cache_call()
        async def fetch(query: str) -> AcmeCallDoc:
            return make(AcmeCallDoc, title=query)

        @cache_call()
        async def fetch_elsewhere(query: str) -> AcmeCallDoc:
            return make(AcmeCallDoc, title=query)

        fetch_elsewhere.__qualname__ = fetch.__qualname__
        fetch_elsewhere.__module__ = "another.module"
        backend = CountingCacheStore()
        calls = configured_calls(backend)

        await calls.wrap(fetch)("q")
        await calls.wrap(fetch_elsewhere)("q")

        assert len(backend.data) == 2


class _Base:
    """Base of the bound toolset, contributing one inherited coroutine."""

    calls_made = 0

    @cache_call()
    async def search(self, query: str) -> AcmeCallDoc:
        type(self).calls_made += 1
        return make(AcmeCallDoc, title=query)

    @property
    def broken(self) -> str:
        """Property that must never be evaluated by discovery."""
        raise AssertionError("bind evaluated a property")


class _Tools(_Base):
    """Toolset class whose own methods follow its base's."""

    async def summarise(self, text: str) -> str:
        return text.upper()

    async def _hidden(self) -> str:
        return "private"

    def sync_helper(self) -> str:
        return "not a coroutine"


class _SyncOverride(_Base):
    """Subclass that shadows the base's coroutine with a property.

    The incompatible override is the point: a toolset that replaces an async
    base tool with a plain attribute is exactly what FR-087 must unpublish.
    """

    @property
    def search(self) -> str:  # type: ignore[override]  # pyright: ignore[reportIncompatibleMethodOverride]
        """Not awaitable, so it cannot be published as a tool."""
        return "not a coroutine"


class TestAnOverrideThatIsNotACoroutine:
    """FR-087: the method is unpublished, and the change is announced."""

    def test_the_shadowed_method_is_not_published_and_is_announced(
        self, call_warnings: CapturedLog, configured_calls: ConfiguredCallsFactory
    ) -> None:
        calls = configured_calls(CountingCacheStore())

        bound = calls.wrap_methods(_SyncOverride())
        calls.wrap_methods(_SyncOverride())

        assert bound == []
        assert call_warnings.levels(CacheEvent.CALL_OVERRIDDEN_BY_SYNC) == [logging.WARNING]
        (text,) = call_warnings.rendered(CacheEvent.CALL_OVERRIDDEN_BY_SYNC)
        assert "_SyncOverride.search" in text


class TestWrapMethodsPublishesTheCoroutineMethods:
    """AC7: binding an object yields its public coroutines, base first."""

    def test_the_methods_are_published_in_declaration_order(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        bound = configured_calls(CountingCacheStore()).wrap_methods(_Tools())

        assert [method.__name__ for method in bound] == ["search", "summarise"]

    def test_a_property_is_never_evaluated(self, configured_calls: ConfiguredCallsFactory) -> None:
        """Discovery reads the class attribute, so a raising getter is harmless."""
        calls = configured_calls(CountingCacheStore())

        assert calls.wrap_methods(_Tools())

    async def test_an_unmarked_method_is_bound_and_unchanged(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        bound = configured_calls(CountingCacheStore()).wrap_methods(_Tools())
        summarise = bound[1]

        assert await summarise("hi") == "HI"
        assert not getattr(summarise, "__cache_call_wrapped__", False)

    async def test_two_instances_share_one_entry(
        self,
        monkeypatch: pytest.MonkeyPatch,
        configured_calls: ConfiguredCallsFactory,
        open_gateway: GatewayFactory,
    ) -> None:
        """The key is the arguments, so a stateless toolset caches across instances."""
        calls = configured_calls(open_gateway("calls_two_instances"))
        first = calls.wrap_methods(_Tools())[0]
        second = calls.wrap_methods(_Tools())[0]
        monkeypatch.setattr(_Tools, "calls_made", 0)

        await first("q")
        await second("q")

        assert _Tools.calls_made == 1


class _StaticTools:
    """Toolset whose tools are static and class methods, marked and not.

    An ``async`` ``staticmethod`` reaches ``wrap_methods`` as a descriptor rather than
    as a function, so discovery that asks the raw class entry whether it is a
    coroutine unpublishes it — the very silence ``loom.cache.call_overridden_by_sync``
    exists to prevent.
    """

    static_calls = 0
    class_calls = 0

    @staticmethod
    @cache_call()
    async def cached_static(query: str) -> AcmeCallDoc:
        _StaticTools.static_calls += 1
        return make(AcmeCallDoc, title=query)

    @classmethod
    @cache_call()
    async def cached_class(cls, query: str) -> AcmeCallDoc:
        cls.class_calls += 1
        return make(AcmeCallDoc, title=query)

    @staticmethod
    async def plain_static(text: str) -> str:
        return text.upper()

    @classmethod
    async def plain_class(cls, text: str) -> str:
        return f"{cls.__name__}:{text}"

    async def instance_method(self, text: str) -> str:
        return text.lower()


class TestWrapMethodsPublishesStaticAndClassMethods:
    """FR-087: a descriptor holds a coroutine, so the tool must be published."""

    def test_every_public_coroutine_is_published(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        bound = configured_calls(CountingCacheStore()).wrap_methods(_StaticTools())

        assert [method.__name__ for method in bound] == [
            "cached_static",
            "cached_class",
            "plain_static",
            "plain_class",
            "instance_method",
        ]

    async def test_a_marked_static_method_is_cached(
        self,
        monkeypatch: pytest.MonkeyPatch,
        configured_calls: ConfiguredCallsFactory,
        open_gateway: GatewayFactory,
    ) -> None:
        calls = configured_calls(open_gateway("calls_static_method"))
        wrapped = calls.wrap_methods(_StaticTools())[0]
        monkeypatch.setattr(_StaticTools, "static_calls", 0)

        assert await wrapped("q") == make(AcmeCallDoc, title="q")
        assert await wrapped("q") == make(AcmeCallDoc, title="q")

        assert _StaticTools.static_calls == 1

    async def test_a_marked_class_method_is_cached(
        self,
        monkeypatch: pytest.MonkeyPatch,
        configured_calls: ConfiguredCallsFactory,
        open_gateway: GatewayFactory,
    ) -> None:
        calls = configured_calls(open_gateway("calls_class_method"))
        wrapped = calls.wrap_methods(_StaticTools())[1]
        monkeypatch.setattr(_StaticTools, "class_calls", 0)

        assert await wrapped("q") == make(AcmeCallDoc, title="q")
        assert await wrapped("q") == make(AcmeCallDoc, title="q")

        assert _StaticTools.class_calls == 1

    @pytest.mark.parametrize(
        ("result", "expected"),
        [
            pytest.param(2, "HI", id="an_unmarked_static_method_is_bound_and_unchanged"),
            pytest.param(
                3, "_StaticTools:hi", id="an_unmarked_class_method_is_bound_and_unchanged"
            ),
        ],
    )
    async def test_an_unmarked_static_or_class_method_is_bound_and_unchanged(
        self, result: int, expected: str, configured_calls: ConfiguredCallsFactory
    ) -> None:
        bound = configured_calls(CountingCacheStore()).wrap_methods(_StaticTools())[result]

        assert await bound("hi") == expected
        assert not getattr(bound, "__cache_call_wrapped__", False)

    def test_a_static_property_is_still_never_evaluated(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """Unwrapping the descriptors must not start reading the instance."""
        assert configured_calls(CountingCacheStore()).wrap_methods(_Tools())


_TENANT: ContextVar[str] = ContextVar("tenant")


class TestAmbientStateLeaksBetweenCallers:
    """AC8: why ``@cache_call`` demands a pure function of its arguments.

    This is a characterisation test, not a wish: a coroutine that reads a
    contextvar tenant serves the **first** caller's answer to every later one,
    because the key sees only the arguments and the load is detached into its
    own task. It is the reason the purity contract exists, and it fails the day
    ambient state starts reaching the key — which is the point.
    """

    async def test_the_first_callers_tenant_is_served_to_the_second(
        self, configured_calls: ConfiguredCallsFactory, open_gateway: GatewayFactory
    ) -> None:
        @cache_call()
        async def whoami() -> str:
            return _TENANT.get()

        wrapped = configured_calls(open_gateway("calls_contextvar")).wrap(whoami)

        _TENANT.set("tenant-a")
        first = await wrapped()
        _TENANT.set("tenant-b")
        second = await wrapped()

        assert first == "tenant-a"
        assert second == "tenant-a"


class TestWithoutASection:
    """AC9: an unconfigured deployment learns at boot, not from its bill."""

    async def test_a_marked_function_runs_uncached_and_warns_once(
        self, call_warnings: CapturedLog
    ) -> None:
        runs = 0

        @cache_call()
        async def fetch(query: str) -> AcmeCallDoc:
            nonlocal runs
            runs += 1
            return make(AcmeCallDoc, title=query)

        calls = _UnconfiguredCalls()
        wrapped = calls.wrap(fetch)
        calls.wrap(fetch)

        assert wrapped is fetch
        await wrapped("q")
        await wrapped("q")

        assert runs == 2
        assert call_warnings.levels(CacheEvent.CALL_NOT_CONFIGURED) == [logging.WARNING]
        (text,) = call_warnings.rendered(CacheEvent.CALL_NOT_CONFIGURED)
        assert f"{fetch.__module__}.{fetch.__qualname__}" in text

    def test_an_unmarked_function_is_not_announced(self, call_warnings: CapturedLog) -> None:
        async def fetch(query: str) -> AcmeCallDoc:
            return make(AcmeCallDoc, title=query)

        assert _UnconfiguredCalls().wrap(fetch) is fetch
        assert call_warnings.levels(CacheEvent.CALL_NOT_CONFIGURED) == []

    def test_a_bare_container_gets_a_fresh_pass_through(self) -> None:
        container = LoomContainer()
        first = CachedCalls.of(container)
        assert isinstance(first, _UnconfiguredCalls)
        assert CachedCalls.of(container) is not first

    def test_a_registered_implementation_is_returned(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        container = LoomContainer()
        calls = configured_calls(CountingCacheStore())
        container.register_instance(CachedCalls, calls)

        assert CachedCalls.of(container) is calls

    def test_the_pass_through_wraps_the_same_methods(self) -> None:
        bound = _UnconfiguredCalls().wrap_methods(_Tools())

        assert [method.__name__ for method in bound] == ["search", "summarise"]


class TestAFailedWriteNeverFailsTheCall:
    """AC10: the answer is already produced; the cache is the optional part."""

    async def test_a_write_error_is_logged_once_and_the_value_returned(
        self, call_warnings: CapturedLog, configured_calls: ConfiguredCallsFactory
    ) -> None:
        @cache_call()
        async def fetch(query: str) -> AcmeCallDoc:
            return make(AcmeCallDoc, title=query)

        wrapped = configured_calls(RaisingBackend()).wrap(fetch)

        assert await wrapped("q") == make(AcmeCallDoc, title="q")
        assert await wrapped("q") == make(AcmeCallDoc, title="q")

        assert call_warnings.levels(CacheEvent.CALL_WRITE_FAILED) == [logging.WARNING]
        (message,) = call_warnings.rendered(CacheEvent.CALL_WRITE_FAILED)
        assert f"'loom.cache.function': '{fetch.__module__}.{fetch.__qualname__}'" in message
        key = QUERY_Q_KEY.format(module=fetch.__module__, qualname=fetch.__qualname__)
        assert f"'loom.cache.key': '{key}'" in message
        assert "'loom.cache.result_type': 'AcmeCallDoc'" in message

    async def test_an_error_from_the_body_propagates_and_stores_nothing(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        @cache_call()
        async def fetch(query: str) -> AcmeCallDoc:
            raise RuntimeError("upstream down")

        backend = CountingCacheStore()
        wrapped = configured_calls(backend).wrap(fetch)

        with pytest.raises(RuntimeError, match="upstream down"):
            await wrapped("q")

        assert backend.data == {}


class TestABackendOutageDegradesToAnUncachedCall:
    """FR-089 taken to its conclusion: a cache problem is not an outage.

    ``CacheWriteError`` covers a value the serializer refused and nothing else,
    so guarding only that leaves every transport failure — a connection reset,
    a timeout — failing calls that a cache-less deployment would have served.
    """

    async def test_a_failing_read_runs_the_body_and_logs_once(
        self, call_warnings: CapturedLog, configured_calls: ConfiguredCallsFactory
    ) -> None:
        runs = 0

        @cache_call()
        async def fetch(query: str) -> AcmeCallDoc:
            nonlocal runs
            runs += 1
            return make(AcmeCallDoc, title=query)

        wrapped = configured_calls(ReadOutageBackend()).wrap(fetch)

        assert await wrapped("q") == make(AcmeCallDoc, title="q")
        assert await wrapped("q") == make(AcmeCallDoc, title="q")

        assert runs == 2
        assert call_warnings.levels(CacheEvent.CALL_READ_FAILED) == [logging.WARNING]
        (message,) = call_warnings.rendered(CacheEvent.CALL_READ_FAILED)
        assert f"'loom.cache.function': '{fetch.__module__}.{fetch.__qualname__}'" in message
        key = QUERY_Q_KEY.format(module=fetch.__module__, qualname=fetch.__qualname__)
        assert f"'loom.cache.key': '{key}'" in message
        assert call_warnings.exception_types(CacheEvent.CALL_READ_FAILED) == [ConnectionError]

    async def test_a_failing_write_returns_the_value_and_logs_once(
        self, call_warnings: CapturedLog, configured_calls: ConfiguredCallsFactory
    ) -> None:
        @cache_call()
        async def fetch(query: str) -> AcmeCallDoc:
            return make(AcmeCallDoc, title=query)

        wrapped = configured_calls(WriteOutageBackend()).wrap(fetch)

        assert await wrapped("q") == make(AcmeCallDoc, title="q")
        assert await wrapped("q") == make(AcmeCallDoc, title="q")

        assert call_warnings.levels(CacheEvent.CALL_WRITE_FAILED) == [logging.WARNING]
        (text,) = call_warnings.rendered(CacheEvent.CALL_WRITE_FAILED)
        key = QUERY_Q_KEY.format(module=fetch.__module__, qualname=fetch.__qualname__)
        assert f"'loom.cache.key': '{key}'" in text
        assert call_warnings.exception_types(CacheEvent.CALL_WRITE_FAILED) == [ConnectionError]

    async def test_an_error_from_the_body_still_propagates_under_an_outage(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """The guards cover the two gateway calls, never the body between them."""

        @cache_call()
        async def fetch(query: str) -> AcmeCallDoc:
            raise RuntimeError("upstream down")

        wrapped = configured_calls(ReadOutageBackend()).wrap(fetch)

        with pytest.raises(RuntimeError, match="upstream down"):
            await wrapped("q")


class TestTheWarningMemo:
    """The dedupe is per event, per function and per binder instance."""

    async def test_two_events_about_one_function_are_both_logged(
        self, call_warnings: CapturedLog, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """Deduping on the function alone would hide the second failure."""

        @cache_call()
        async def fetch(sample: Any) -> AcmeCallDoc:
            return make(AcmeCallDoc, title="fetched")

        wrapped = configured_calls(RaisingBackend()).wrap(fetch)

        await wrapped(float("nan"))
        await wrapped(1.0)

        assert call_warnings.levels(CacheEvent.CALL_KEY_UNRENDERABLE) == [logging.WARNING]
        assert call_warnings.levels(CacheEvent.CALL_WRITE_FAILED) == [logging.WARNING]

    def test_one_event_about_two_functions_is_logged_twice(
        self, call_warnings: CapturedLog, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """Deduping on the event alone would announce only the first function."""

        @cache_call()
        async def first(query: str) -> dict[str, Any]:
            return {"title": query}

        @cache_call()
        async def second(query: str) -> dict[str, Any]:
            return {"title": query}

        calls = configured_calls(CountingCacheStore())
        calls.wrap(first)
        calls.wrap(second)

        assert call_warnings.levels(CacheEvent.CALL_NOT_CACHEABLE) == [
            logging.WARNING,
            logging.WARNING,
        ]

    def test_a_second_binder_warns_again(
        self, call_warnings: CapturedLog, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """The memo belongs to the instance, not to the module."""

        @cache_call()
        async def fetch(query: str) -> dict[str, Any]:
            return {"title": query}

        configured_calls(CountingCacheStore()).wrap(fetch)
        configured_calls(CountingCacheStore()).wrap(fetch)

        assert call_warnings.levels(CacheEvent.CALL_NOT_CACHEABLE) == [
            logging.WARNING,
            logging.WARNING,
        ]


class TestTheDecodeGuardIsNotACatchAll:
    """A stale payload is a miss; a broken codec is a bug and must be seen."""

    async def test_an_error_that_is_not_a_validation_failure_propagates(
        self,
        monkeypatch: pytest.MonkeyPatch,
        call_warnings: CapturedLog,
        configured_calls: ConfiguredCallsFactory,
    ) -> None:
        @cache_call()
        async def fetch(query: str) -> AcmeCallDoc:
            return make(AcmeCallDoc, title=query)

        monkeypatch.setattr(
            "loom.core.cache.calls.build_call_codec", lambda _func: ExplodingCodec()
        )
        wrapped = configured_calls(CountingCacheStore()).wrap(fetch)
        await wrapped("q")

        with pytest.raises(RuntimeError, match="the codec is broken"):
            await wrapped("q")

        assert call_warnings.levels(CacheEvent.PAYLOAD_MISMATCHED) == []


class Point(msgspec.Struct):
    """Argument whose float field the renderer has to reach."""

    value: float


class Unbounded(enum.Enum):
    """Enum whose members are floats, so the walk only sees them as a leaf.

    :func:`msgspec.to_builtins` hands back the raw value, which is why the
    rendering has to be checked as well as the argument.
    """

    NAN = float("nan")
    INFINITY = float("inf")
    NEGATIVE_INFINITY = float("-inf")
    FINITE = 1.5


@dataclasses.dataclass
class Pending:
    """Dataclass whose ``init=False`` field is never assigned any value.

    Reading it raises :class:`AttributeError`, which the walk owes the caller a
    cached-or-uncached answer for rather than the error.
    """

    name: str
    computed: int = dataclasses.field(init=False)


@dataclasses.dataclass
class Threshold:
    """Dataclass whose field has a class-level default.

    Passing the **class** itself is what the walk's ``isinstance(value, type)``
    guard is for: without it the default would be read off the class and the
    class would be keyed as though it were an instance of itself.
    """

    limit: int = 10


class TestAnArgumentWithoutACanonicalRendering:
    """AC11: a key that cannot be built runs the call, it does not break it."""

    @pytest.mark.parametrize(
        "argument",
        [
            pytest.param(float("nan"), id="nan"),
            pytest.param(float("inf"), id="infinity"),
            pytest.param(make(Point, value=float("nan")), id="nan-inside-a-struct"),
            pytest.param(make(Point, value=float("-inf")), id="infinity-inside-a-struct"),
            pytest.param(Unbounded.NAN, id="nan-as-an-enum-value"),
            pytest.param(Unbounded.INFINITY, id="infinity-as-an-enum-value"),
            pytest.param(Unbounded.NEGATIVE_INFINITY, id="negative-infinity-as-an-enum-value"),
        ],
    )
    async def test_a_non_finite_float_runs_the_call_uncached(
        self, argument: object, call_warnings: CapturedLog, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """msgspec renders ``nan`` as ``null``, which would collide with ``None``."""
        runs = 0

        @cache_call()
        async def measure(sample: Any) -> AcmeCallDoc:
            nonlocal runs
            runs += 1
            return make(AcmeCallDoc, title="measured")

        backend = CountingCacheStore()
        wrapped = configured_calls(backend).wrap(measure)

        assert await wrapped(argument) == make(AcmeCallDoc, title="measured")
        assert await wrapped(argument) == make(AcmeCallDoc, title="measured")

        assert runs == 2
        assert backend.data == {}
        assert call_warnings.levels(CacheEvent.CALL_KEY_UNRENDERABLE) == [logging.WARNING]

    async def test_an_open_socket_runs_the_call_uncached(
        self, call_warnings: CapturedLog, configured_calls: ConfiguredCallsFactory
    ) -> None:
        runs = 0

        @cache_call()
        async def probe(connection: Any) -> AcmeCallDoc:
            nonlocal runs
            runs += 1
            return make(AcmeCallDoc, title="probed")

        backend = CountingCacheStore()
        wrapped = configured_calls(backend).wrap(probe)

        with socket.socket() as connection:
            await wrapped(connection)
            await wrapped(connection)

        assert runs == 2
        assert backend.data == {}
        assert call_warnings.levels(CacheEvent.CALL_KEY_UNRENDERABLE) == [logging.WARNING]

    async def test_a_self_referential_list_runs_the_call_uncached(
        self, call_warnings: CapturedLog, runs_and_entries: RunsAndEntries
    ) -> None:
        """The walk cannot terminate on a cycle, and exhausting the stack is not an answer."""
        cyclic: list[Any] = []
        cyclic.append(cyclic)

        assert await runs_and_entries(cyclic, cyclic) == (2, 0)
        assert call_warnings.levels(CacheEvent.CALL_KEY_UNRENDERABLE) == [logging.WARNING]

    async def test_a_self_referential_mapping_runs_the_call_uncached(
        self, call_warnings: CapturedLog, runs_and_entries: RunsAndEntries
    ) -> None:
        cyclic: dict[str, Any] = {}
        cyclic["self"] = cyclic

        assert await runs_and_entries(cyclic, cyclic) == (2, 0)
        assert call_warnings.levels(CacheEvent.CALL_KEY_UNRENDERABLE) == [logging.WARNING]

    async def test_an_unassigned_dataclass_field_runs_the_call_uncached(
        self, call_warnings: CapturedLog, runs_and_entries: RunsAndEntries
    ) -> None:
        """``getattr`` raises for the field, and no argument shape may reach the caller."""
        pending = Pending(name="a")

        assert await runs_and_entries(pending, pending) == (2, 0)
        assert call_warnings.levels(CacheEvent.CALL_KEY_UNRENDERABLE) == [logging.WARNING]

    async def test_a_dataclass_class_runs_the_call_uncached(
        self, call_warnings: CapturedLog, runs_and_entries: RunsAndEntries
    ) -> None:
        """A class is not an instance: msgspec refuses it, and the walk must not descend it.

        Walked as an instance it would key on its class-level defaults, so two
        distinct classes with the same defaults would share one entry.
        """
        assert await runs_and_entries(Threshold, Threshold) == (2, 0)
        assert call_warnings.levels(CacheEvent.CALL_KEY_UNRENDERABLE) == [logging.WARNING]

    async def test_a_mapping_keyed_by_none_is_cached(
        self, call_warnings: CapturedLog, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """It was refused only because a rendered mapping had to be a ``dict``.

        A mapping is now a list of pairs, which is valid JSON whatever its keys
        are, so a legitimate argument that JSON cannot use as an object key is
        cached like any other instead of running uncached forever.
        """
        runs = 0

        @cache_call()
        async def fetch(criteria: Any) -> AcmeCallDoc:
            nonlocal runs
            runs += 1
            return make(AcmeCallDoc, title="fetched")

        backend = CountingCacheStore()
        wrapped = configured_calls(backend).wrap(fetch)

        assert await wrapped({None: "v"}) == make(AcmeCallDoc, title="fetched")
        assert await wrapped({None: "v"}) == make(AcmeCallDoc, title="fetched")

        assert runs == 1
        assert len(backend.data) == 1
        assert call_warnings.levels(CacheEvent.CALL_KEY_UNRENDERABLE) == []

    async def test_a_finite_enum_float_is_cached(self, runs_and_entries: RunsAndEntries) -> None:
        """The control: the refusal is about the value, not about the ``Enum``."""
        assert await runs_and_entries(Unbounded.FINITE, Unbounded.FINITE) == (1, 1)

    async def test_a_finite_float_argument_is_cached(
        self, configured_calls: ConfiguredCallsFactory, open_gateway: GatewayFactory
    ) -> None:
        runs = 0

        @cache_call()
        async def measure(sample: float) -> AcmeCallDoc:
            nonlocal runs
            runs += 1
            return make(AcmeCallDoc, title="measured")

        wrapped = configured_calls(open_gateway("calls_finite_float")).wrap(measure)

        await wrapped(1.5)
        await wrapped(1.5)

        assert runs == 1


_TWENTY_QUERIES = tuple(f"q{index}" for index in range(20))


class TestTheWrittenTtl:
    """AC11: the TTL a cached call writes, its override and its spread."""

    async def _write(self, calls: CachedCalls, *arguments: str) -> None:
        @cache_call(ttl_key="web_search")
        async def fetch(query: str) -> AcmeCallDoc:
            return make(AcmeCallDoc, title=query)

        wrapped = calls.wrap(fetch)
        for argument in arguments:
            await wrapped(argument)

    async def test_the_ttl_key_override_is_written(
        self, configured_calls: ConfiguredCallsFactory, call_config: CallConfigFactory
    ) -> None:
        backend = CountingCacheStore()

        await self._write(
            configured_calls(backend, config=call_config(ttl={"web_search": 900})), "q"
        )

        assert backend.set_ttls == [900]

    async def test_without_an_override_the_default_ttl_is_written(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        backend = CountingCacheStore()

        await self._write(configured_calls(backend), "q")

        assert backend.set_ttls == [CALL_TTL]

    async def test_a_call_without_a_ttl_key_writes_the_default(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        @cache_call()
        async def fetch(query: str) -> AcmeCallDoc:
            return make(AcmeCallDoc, title=query)

        backend = CountingCacheStore()

        await configured_calls(backend).wrap(fetch)("q")

        assert backend.set_ttls == [CALL_TTL]

    async def test_the_written_ttls_are_not_all_the_same(
        self, configured_calls: ConfiguredCallsFactory, call_config: CallConfigFactory
    ) -> None:
        """Deleting the spread would keep every band assertion green."""
        backend = CountingCacheStore()

        await self._write(
            configured_calls(backend, config=call_config(ttl_jitter=0.2)), *_TWENTY_QUERIES
        )

        assert len(set(backend.set_ttls)) > 1

    async def test_the_written_ttl_lands_inside_the_jitter_band(
        self, configured_calls: ConfiguredCallsFactory, call_config: CallConfigFactory
    ) -> None:
        backend = CountingCacheStore()

        await self._write(
            configured_calls(backend, config=call_config(ttl_jitter=0.1)), *_TWENTY_QUERIES
        )

        assert len(backend.set_ttls) == 20
        assert all(ttl is not None and 90 <= ttl <= 110 for ttl in backend.set_ttls)

    @pytest.mark.usefixtures("restore_global_random")
    async def test_the_generator_belongs_to_the_instance(
        self, configured_calls: ConfiguredCallsFactory, call_config: CallConfigFactory
    ) -> None:
        """Seeding the process-wide ``random`` must not decide a cache TTL."""
        config = call_config(ttl_jitter=0.2)
        first, second = CountingCacheStore(), CountingCacheStore()

        random.seed(1)
        await self._write(
            configured_calls(first, config=config, rng=random.Random(1234)), *_TWENTY_QUERIES
        )
        random.seed(2)
        await self._write(
            configured_calls(second, config=config, rng=random.Random(1234)), *_TWENTY_QUERIES
        )

        assert first.set_ttls == second.set_ttls
        assert len(set(first.set_ttls)) > 1


class TestAPayloadThatNoLongerFits:
    """AC16: a stale entry is a miss, not an outage for a whole TTL."""

    async def test_a_stale_payload_is_re_stored_and_logged_once(
        self, call_warnings: CapturedLog, configured_calls: ConfiguredCallsFactory
    ) -> None:
        @cache_call()
        async def read(query: str) -> OldDoc:
            return make(OldDoc, title=query)

        @cache_call()
        async def read_new(query: str) -> NewDoc:
            return make(NewDoc, title=query, author="ada")

        read_new.__qualname__ = read.__qualname__
        read_new.__module__ = read.__module__
        backend = CountingCacheStore()
        calls = configured_calls(backend)

        await calls.wrap(read)("q")
        first = await calls.wrap(read_new)("q")
        second = await calls.wrap(read_new)("q")

        assert first == second == make(NewDoc, title="q", author="ada")
        assert len(backend.set_ttls) == 2
        assert call_warnings.levels(CacheEvent.PAYLOAD_MISMATCHED) == [logging.WARNING]
        (text,) = call_warnings.rendered(CacheEvent.PAYLOAD_MISMATCHED)
        assert "call:" in text

    async def test_a_mismatch_logs_no_value_from_the_stored_payload(
        self, call_warnings: CapturedLog, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """A pydantic error spells ``input_value=``; the log must not repeat it."""
        stored_title = "another-callers-private-answer"

        @cache_call()
        async def read(query: str) -> OldPydanticDoc:
            return OldPydanticDoc(title=stored_title)

        @cache_call()
        async def read_new(query: str) -> NewPydanticDoc:
            return NewPydanticDoc(title=stored_title, author="ada")

        read_new.__qualname__ = read.__qualname__
        read_new.__module__ = read.__module__
        calls = configured_calls(CountingCacheStore())

        await calls.wrap(read)("q")
        await calls.wrap(read_new)("q")

        assert call_warnings.levels(CacheEvent.PAYLOAD_MISMATCHED) == [logging.WARNING]
        (message,) = call_warnings.rendered(CacheEvent.PAYLOAD_MISMATCHED)
        assert "call:" in message
        assert stored_title not in message
        assert "input_value" not in message

    async def test_a_none_result_is_stored_and_read_back_as_a_miss(
        self, configured_calls: ConfiguredCallsFactory
    ) -> None:
        """``None`` is the backends' miss sentinel; declare ``unless`` when it costs."""
        runs = 0

        @cache_call()
        async def fetch(query: str) -> str | None:
            nonlocal runs
            runs += 1
            return None

        backend = CountingCacheStore()
        wrapped = configured_calls(backend).wrap(fetch)

        assert await wrapped("q") is None
        assert await wrapped("q") is None

        assert runs == 2
        assert len(backend.set_ttls) == 2
