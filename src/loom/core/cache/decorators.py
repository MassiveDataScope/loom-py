from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from functools import partial
from typing import Any, Protocol, TypeVar, cast

from typing_extensions import TypeIs

from loom.core.errors import InvalidType
from loom.core.symbols import qualified_name

T = TypeVar("T", bound=type[object])
F = TypeVar("F", bound=Callable[..., object])


class _DeclaresCachePolicy(Protocol):
    """A repository class marked with :func:`cached`."""

    __cache_policy__: bool


class _DeclaresCacheQuery(Protocol):
    """A coroutine method marked with :func:`cache_query`."""

    __cache_query__: dict[str, object]

    def __call__(self, *args: Any, **kwargs: Any) -> Awaitable[Any]:
        """Run the read."""
        ...


class _DeclaresCacheCall(Protocol):
    """A coroutine function marked with :func:`cache_call` that names itself."""

    __qualname__: str
    __cache_call__: _CallPolicy

    def __call__(self, *args: Any, **kwargs: Any) -> Awaitable[Any]:
        """Run the call."""
        ...


def cached(cls: T) -> T:
    """Declarative marker for repositories that support cache wrapping.

    The assignment adds an attribute the class does not declare, which no type
    can express, so that one line is exempt from the attribute check.
    """
    cls.__cache_policy__ = True  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]
    return cls


def declares_cache_policy(cls: object) -> TypeIs[_DeclaresCachePolicy]:
    """Return whether *cls* was marked with :func:`cached`."""
    return bool(getattr(cls, "__cache_policy__", False))


def cache_query(
    *,
    scope: str = "list",
    ttl_key: str | None = None,
) -> Callable[[F], F]:
    """Declarative marker for custom repository read methods.

    Annotate the return type.  The wrapper derives a codec from it and applies
    it to the cached read and to the fresh one alike, so a hit and a miss
    return the same type; the supported grammar is a :class:`msgspec.Struct`,
    a scalar, or a ``list``, ``tuple`` or optional of those.  A missing return
    annotation or one outside the grammar — a mapping, a generic container,
    ``Any``, a forward reference the defining module cannot resolve — makes
    wrapping the repository raise ``RuntimeError``, naming the method.

    The declared type is what the caller gets, on the fresh call as on the
    cached one: a method annotated ``-> Stats`` that returns a subclass of
    ``Stats`` hands back a narrowed ``Stats``, and the fields the subclass
    added are dropped.  Declare the type you mean to return.

    A method that returns ``None`` is not cached: the backend cannot tell a
    stored ``None`` from a miss, so the read runs again next time.  A cached
    payload that no longer fits the declared type — an older deployment wrote
    it, and the type has since gained a field — is treated as a miss and
    overwritten, not raised to the caller.

    Treat the returned value as immutable.  Concurrent callers that miss
    together are served the *same object* by the coalesced load, while a
    caller served from the cache gets a freshly decoded one, so mutating a
    result makes the two paths disagree.  Return a struct, or a fresh copy.

    ``scope="entity"`` requires the model's primary key as the first
    positional argument (a keyword argument does not count); the wrapper
    raises ``TypeError`` otherwise, before touching the cache backend.  When
    the primary-key type resolves to a plain class the argument must be of
    that exact type — a ``datetime`` for a ``date`` key or a ``bool`` for an
    ``int`` key is rejected — while a key declared ``int | None`` resolves
    no class and gets no call-time validation.  A read keyed by any other
    field is a list-scoped read.

    Args:
        scope: ``"entity"`` for a single-entity read, ``"list"`` otherwise;
            decides which tags invalidate the entry and which TTL applies.
        ttl_key: Entity name whose TTL override applies, when the method
            caches something other than its own entity.

    Returns:
        The decorator that marks the method.
    """

    def decorator(func: F) -> F:
        """Mark *func*; no type can express the attribute the assignment adds."""
        func.__cache_query__ = {"scope": scope, "ttl_key": ttl_key}  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]
        return func

    return decorator


def _declares_cache_query(attr: object) -> TypeIs[_DeclaresCacheQuery]:
    """Return whether *attr* is a coroutine function marked with :func:`cache_query`.

    A value that is not callable is answered first, so its marker is never read.
    """
    return (
        callable(attr)
        and getattr(attr, "__cache_query__", None) is not None
        and inspect.iscoroutinefunction(attr)
    )


@dataclass(frozen=True, slots=True)
class _CallPolicy:
    """What a ``@cache_call`` coroutine declares about its own caching.

    Attributes:
        ttl_key: Key whose ``ttl:`` override applies, or ``None`` for the
            configured default TTL.
        unless: Predicate over the result; truthy means store nothing.
        version: Bumped by the caller to invalidate every existing entry of
            this function, which nothing else can invalidate.
    """

    ttl_key: str | None
    unless: Callable[[Any], bool] | None
    version: int

    def attach(self, func: F) -> F:
        """Write this policy on *func* and return the very same object.

        The assignment adds an attribute the function does not declare, which
        no type can express, so that one line is exempt from the attribute check.

        Args:
            func: Coroutine function to mark.

        Returns:
            *func* itself, carrying this policy.

        Raises:
            InvalidType: *func* is not a coroutine function, or it is one
                :meth:`require_own_name` refuses. Nothing is written on it.
        """
        if not inspect.iscoroutinefunction(func):
            name = getattr(func, "__qualname__", None) or qualified_name(func)
            raise InvalidType(f"@cache_call requires a coroutine function; {name} is not one")
        self.require_own_name(func)
        func.__cache_call__ = self  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]
        return cast(F, func)

    @staticmethod
    def require_own_name(func: Callable[..., object]) -> None:
        """Refuse a callable whose cache key would be another callable's.

        The key is the module and the qualified name. Nothing a policy declares
        changes which callable may carry one, so the rule reads no policy state.

        Args:
            func: Callable about to carry, or already carrying, a policy.

        Raises:
            InvalidType: *func* is a ``functools.partial`` or has no qualified
                name of its own.
        """
        if isinstance(func, partial) or not isinstance(getattr(func, "__qualname__", None), str):
            raise InvalidType(
                "@cache_call requires a coroutine function with a qualified name of its own; "
                f"{qualified_name(func)} names a partial or a callable instance"
            )


def cache_call(
    *,
    ttl_key: str | None = None,
    unless: Callable[[Any], bool] | None = None,
    version: int = 1,
) -> Callable[[F], F]:
    """Mark a coroutine whose result a bound ``CachedCalls`` may store.

    The decorator only declares: it writes the policy on the function and
    returns the very same object, so the module imports with no configuration
    and the coroutine stays importable and unit-testable on its own. The
    composition root binds it later.

    The coroutine must be a **pure function of its arguments**: it may not read
    ambient identity — a contextvar tenant, a caller's credential — and may not
    hold a caller-scoped session. The key sees only the arguments, and the load
    is detached into its own task, so a coroutine that reads ambient state
    serves one caller's answer to another.

    A cached call is a TTL cache with no invalidation: unlike a repository read
    it carries no dependency tags, because loom cannot know what a coroutine
    depends on. It expires, or the caller bumps *version*.

    Args:
        ttl_key: Key whose ``ttl:`` override applies. It shares the namespace
            with entity TTLs, so a key equal to an entity name deliberately
            shares that entity's override.
        unless: Predicate over the result; truthy means the result is returned
            and nothing is stored. An empty answer from a rate-limited service
            is the case it exists for.
        version: Bump to invalidate every entry this function already wrote.

    Returns:
        The decorator that marks the coroutine.

    Raises:
        InvalidType: The decorated object is not a coroutine function, is a
            ``functools.partial``, or has no qualified name of its own. A
            cached call is awaited once and its single result is stored, which
            a plain function, a generator and an async generator cannot honour.
    """
    return _CallPolicy(ttl_key, unless, version).attach


def declares_cache_call(func: Callable[..., object]) -> TypeIs[_DeclaresCacheCall]:
    """Return whether *func* carries a policy written by :func:`cache_call`.

    Args:
        func: Any callable, marked or not.

    Returns:
        Whether *func* carries a policy. Whether it may carry one is
        :meth:`_CallPolicy.require_own_name`'s answer, which the binders ask next.
    """
    return isinstance(getattr(func, "__cache_call__", None), _CallPolicy)
