"""Scoped repository registrations shared by test suites."""

from collections.abc import Iterator
from contextlib import contextmanager

from loom.core.model import LoomStruct
from loom.core.stores.repository import repository_for


@contextmanager
def registered_repository(model: type[LoomStruct], repository_type: type) -> Iterator[None]:
    """Register *repository_type* for *model* for the block, then forget it.

    ``repository_for`` writes the registration on the model class, so a test
    that leaves it behind would leak into every later suite.
    """
    repository_for(model)(repository_type)
    try:
        yield
    finally:
        delattr(model, "__loom_repository__")
