"""Doubles of an RDS IAM login: the signing client and the wall clock."""

from __future__ import annotations

import threading
import time


class FakeRdsSigner:
    """The ``rds`` client: signs ``token-1``, ``token-2``... and records each request.

    Attributes:
        requests: The arguments of every signature, in order.
        threads: The thread of every signature, in order.
        seconds: How long each signature takes, to widen a race between threads.
    """

    def __init__(self) -> None:
        self.requests: list[dict[str, object]] = []
        self.threads: list[int] = []
        self.seconds = 0.0

    def generate_db_auth_token(self, **request: object) -> str:
        time.sleep(self.seconds)
        self.requests.append(request)
        self.threads.append(threading.get_ident())
        return f"token-{len(self.requests)}"


class FakeWallClock:
    """A wall clock that moves only when told to."""

    def __init__(self) -> None:
        self._now = 1_000_000.0

    def __call__(self) -> float:
        return self._now

    def advance(self, *, minutes: int) -> None:
        self._now += minutes * 60
