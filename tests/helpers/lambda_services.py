"""Entries of the ``services`` section that run on AWS Lambda."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any


def lambda_service(
    trigger: Mapping[str, Any], *, stores: Sequence[str] = (), **runtime: Any
) -> dict[str, Any]:
    """A service invoked by *trigger* that opens *stores*, its runtime declaring *runtime*."""
    service = {"runtime": {"kind": "lambda", **runtime}, "trigger": dict(trigger)}
    return {**service, "stores": list(stores)} if stores else service
