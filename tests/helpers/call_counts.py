"""Observe Python calls without replacing the callable."""

from __future__ import annotations

import sys
from types import CodeType, FrameType
from typing import Self


class CallCounter:
    """Record the receivers of calls to one exact code object."""

    def __init__(self, code: CodeType) -> None:
        self.code = code
        self.receivers: list[object] = []

    def __enter__(self) -> Self:
        self._previous = sys.getprofile()
        sys.setprofile(self._observe)
        return self

    def __exit__(self, *_error: object) -> None:
        sys.setprofile(self._previous)

    def _observe(self, frame: FrameType, event: str, arg: object) -> None:
        if event == "call" and frame.f_code is self.code:
            self.receivers.append(frame.f_locals.get("self"))
