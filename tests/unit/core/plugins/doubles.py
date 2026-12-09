"""Engines and entry points the entry-point loader tests resolve."""

from __future__ import annotations

from importlib.metadata import EntryPoint

GROUP = "loom.ai.engines"
NAME = "pydantic-ai"


class SupportedEngine:
    LOOM_AI_ENGINE_API = 1


class UnsupportedEngine:
    LOOM_AI_ENGINE_API = 99


class BoolDeclaredEngine:
    LOOM_AI_ENGINE_API = True


class UndeclaredEngine:
    """Declares no engine API version."""


SUPPORTED = EntryPoint(NAME, f"{__name__}:SupportedEngine", GROUP)
UNSUPPORTED = EntryPoint(NAME, f"{__name__}:UnsupportedEngine", GROUP)
BOOL_DECLARED = EntryPoint(NAME, f"{__name__}:BoolDeclaredEngine", GROUP)
UNDECLARED = EntryPoint(NAME, f"{__name__}:UndeclaredEngine", GROUP)
OTHER = EntryPoint("other-engine", f"{__name__}:SupportedEngine", GROUP)
ZETA = EntryPoint("zeta-engine", f"{__name__}:SupportedEngine", GROUP)
ELSEWHERE_GROUP = "loom.etl.engines"
ELSEWHERE = EntryPoint(NAME, f"{__name__}:SupportedEngine", ELSEWHERE_GROUP)
