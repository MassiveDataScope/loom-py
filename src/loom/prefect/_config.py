"""The retry policy of a deployment."""

from __future__ import annotations

from typing import Annotated, Any, Self

import msgspec

from loom.core.config.convert import convert_config
from loom.core.config.errors import ConfigError
from loom.core.model import StrictStruct


class RetryPolicy(StrictStruct, frozen=True):
    """The ``retry`` block of a deployment: how often a run is attempted, and how far apart.

    The process of the run waits for the next attempt, so its container stays up,
    and is paid for, during the whole delay.

    Attributes:
        max_attempts: Attempts before the run is final, the first one included.
        delay_seconds: Seconds between a failed attempt and the next one.
    """

    max_attempts: Annotated[int, msgspec.Meta(ge=1)] = 3
    delay_seconds: Annotated[int, msgspec.Meta(ge=0)] = 60

    @classmethod
    def from_mapping(cls, section: Any) -> Self:
        """Decode a ``retry`` block; ``None`` yields the defaults.

        The block holds counts only, no secret, so no environment applies.

        Raises:
            ConfigError: When the block holds another key or a value out of range.
        """
        try:
            return convert_config(
                {} if section is None else section, cls, strict=False, environment=None
            )
        except msgspec.ValidationError as exc:
            keys = " and ".join(cls.__struct_fields__)
            raise ConfigError(f"retry: {exc}; its keys are {keys}") from exc

    @property
    def retries(self) -> int:
        """Attempts that follow the first one."""
        return self.max_attempts - 1


__all__ = ["RetryPolicy"]
