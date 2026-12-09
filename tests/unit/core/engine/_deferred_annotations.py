"""A use case whose annotations Python evaluates only when read (PEP 649, Python 3.14+).

This module has no ``from __future__ import annotations`` on purpose: below
3.14, importing it fails, so tests import it only on 3.14 and later.
"""

from typing import TYPE_CHECKING, Any

from loom.core.use_case.use_case import UseCase

if TYPE_CHECKING:
    from decimal import Decimal


class DeferredPayOrder(UseCase[Any, str]):
    async def execute(self, amount: Decimal) -> str:
        raise NotImplementedError
