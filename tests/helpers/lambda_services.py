"""Entries of the ``services`` section that run on AWS Lambda."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any


def lambda_service(
    trigger: Mapping[str, Any],
    *,
    stores: Sequence[str] = (),
    secrets: Sequence[str] = (),
    **runtime: Any,
) -> dict[str, Any]:
    """A service invoked by *trigger* that opens *stores* and *secrets*, its runtime *runtime*."""
    service: dict[str, Any] = {"runtime": {"kind": "lambda", **runtime}, "trigger": dict(trigger)}
    if stores:
        service["stores"] = list(stores)
    if secrets:
        service["secrets"] = list(secrets)
    return service
