"""Counts of Python calls observed by tests without replacing the callable."""

from __future__ import annotations

from cProfile import Profile
from types import CodeType


class CallCounter(Profile):
    """Count entries to one code object within a profiling scope."""

    def calls_to(self, code: CodeType) -> int:
        """Return the total calls to this exact code object, or zero when absent."""
        return next((entry.callcount for entry in self.getstats() if entry.code is code), 0)
