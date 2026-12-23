"""The levels loom logs at, and the libraries it quiets by default."""

from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum
from types import MappingProxyType
from typing import Final


class LogLevel(StrEnum):
    """A level of the standard library, written as it names it."""

    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


QUIET_LIBRARIES: Final[Mapping[str, LogLevel]] = MappingProxyType(
    {
        "asyncio": LogLevel.WARNING,
        "botocore": LogLevel.WARNING,
        "boto3": LogLevel.WARNING,
        "s3transfer": LogLevel.WARNING,
        "urllib3": LogLevel.WARNING,
        "httpx": LogLevel.WARNING,
        "httpcore": LogLevel.WARNING,
        "sqlalchemy.engine": LogLevel.WARNING,
    }
)
"""Minimum level of the libraries that write a record per request or query below WARNING."""
