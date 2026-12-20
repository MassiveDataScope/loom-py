"""Entries of the ``services`` section that run on AWS Lambda."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


def lambda_service(trigger: Mapping[str, Any], **runtime: Any) -> dict[str, Any]:
    """A service invoked by *trigger*, its Lambda runtime declaring *runtime*."""
    return {"runtime": {"kind": "lambda", **runtime}, "trigger": dict(trigger)}
