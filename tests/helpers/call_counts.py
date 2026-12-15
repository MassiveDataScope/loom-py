"""Observe Python calls without replacing the callable."""

from __future__ import annotations

import sys
import threading
from functools import partial
from types import CodeType, FrameType
from typing import Self


class CallCounter:
    """Record a named argument per call in this thread and threads started inside the context."""

    def __init__(self, code: CodeType, *, argument: str = "self") -> None:
        self.code = code
        self._argument = argument
        self.receivers: list[object] = []

    def __enter__(self) -> Self:
        self._previous = sys.getprofile()
        self._previous_thread = threading.getprofile()
        threading.setprofile(partial(self._observe, self._previous_thread))
        sys.setprofile(partial(self._observe, self._previous))
        return self

    def __exit__(self, *_error: object) -> None:
        sys.setprofile(self._previous)
        threading.setprofile(self._previous_thread)

    def _observe(self, previous: object, frame: FrameType, event: str, arg: object) -> None:
        if event == "call" and frame.f_code is self.code:
            self.receivers.append(frame.f_locals.get(self._argument))
        if callable(previous):
            previous(frame, event, arg)
