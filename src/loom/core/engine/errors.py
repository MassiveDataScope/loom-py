"""Errors of the use-case engine."""

from __future__ import annotations


class CompilationError(Exception):
    """A use case or job does not compile; raised at startup, the message says why."""


__all__ = ["CompilationError"]
