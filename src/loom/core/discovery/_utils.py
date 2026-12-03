"""Internal helpers for discovery engine implementations."""

from __future__ import annotations

import typing
from typing import Any

from loom.core.model import BaseModel
from loom.core.use_case.use_case import UseCase


def infer_model_from_use_case(
    use_case_type: type[UseCase[object, object]],
) -> type[BaseModel] | None:
    for base in getattr(use_case_type, "__orig_bases__", ()):
        if typing.get_origin(base) is not UseCase:
            continue
        args = typing.get_args(base)
        if len(args) < 2:
            continue
        candidate = args[0]
        if candidate is Any:
            return None
        if isinstance(candidate, type) and issubclass(candidate, BaseModel):
            return candidate
        return None
    return None
