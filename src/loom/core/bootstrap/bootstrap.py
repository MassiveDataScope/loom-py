"""The error raised when building a kernel fails."""

from __future__ import annotations

from collections.abc import Callable
from typing import Self

from loom.core.di.errors import describe_key
from loom.core.errors.base import LoomError


class BootstrapError(LoomError):
    """Raised when the application bootstrap pipeline fails.

    Args:
        message: Human-readable description of the failure.

    Example::

        raise BootstrapError("Failed to compile CreateOrderUseCase") from exc
    """

    @classmethod
    def for_kernel_key(cls, module: Callable[..., object], key: object) -> Self:
        """Return the error for a module binding a key that the kernel owns."""
        name = getattr(module, "__qualname__", None) or repr(module)
        return cls(f"{name} binds {describe_key(key)}, a key the kernel binds itself")
