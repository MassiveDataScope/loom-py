"""The delegation window, the clock past it, acting as a caller, and the switches logged.

Shared by every test of the acting identity (spec 011, T09a); the root
conftest registers the fixtures.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager

import pytest

from loom.core.identity import Identity, IdentityContext
from loom.core.identity import context as identity_context
from tests.helpers.loggers import CapturedLog, install_subject_key


@pytest.fixture
def window() -> Iterator[float]:
    """Set a one-minute delegation window and restore the process setting after the test."""
    previous = identity_context._max_delegation_seconds  # pyright: ignore[reportPrivateUsage]
    IdentityContext.limit_delegation_to(60.0)
    try:
        yield 60.0
    finally:
        IdentityContext.limit_delegation_to(previous)


@pytest.fixture
def past_the_window(window: float, monkeypatch: pytest.MonkeyPatch) -> Callable[[], None]:
    """Move the clock past the window of a delegation starting now, when called."""
    late = time.time() + window + 1

    def move() -> None:
        monkeypatch.setattr(time, "time", lambda: late)

    return move


@pytest.fixture
def switches(caplog: pytest.LogCaptureFixture) -> CapturedLog:
    """Every identity switch reported during the test, its callers keyed."""
    install_subject_key()
    caplog.set_level(logging.DEBUG, logger=identity_context.__name__)
    return CapturedLog(caplog, identity_context.__name__)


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
    "past_the_window",
    "switches",
    "window",
]
