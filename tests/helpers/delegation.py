"""Acting as a caller and checking a new delegation, shared by the identity tests."""

from __future__ import annotations

import time
from collections.abc import Iterator
from contextlib import contextmanager

from loom.core.identity import Identity, IdentityContext


@contextmanager
def acting_as(caller: Identity | None, *, until: float | None = None) -> Iterator[None]:
    """Install *caller* as a transport does around the body: a new delegation, or *until*."""
    with IdentityContext.as_transport_caller(caller, until=until):
        yield


def assert_new_delegation(deadline: float | None, before: float, window: float) -> None:
    """*deadline* is a delegation of *window* started between *before* and now."""
    assert deadline is not None
    assert before + window <= deadline <= time.time() + window


__all__ = [
    "acting_as",
    "assert_new_delegation",
]
