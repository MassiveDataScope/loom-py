"""Public classes that use the public base, a private module and a private package."""

from loom.core._internal.store import Store
from loom.core._private import hidden
from loom.core.base import Base


class Engine(Base):
    def __init__(self) -> None:
        self.store = Store()
        self.base = Base()

    @classmethod
    def build(cls) -> "Engine":
        hidden()
        return Engine()

    def run(self) -> str:
        return self.describe() + self.describe()


class _Helper(Base):
    def assist(self) -> Engine:
        return Engine.build()


def _make_local() -> Base:
    class Local(Base):
        def assist(self) -> Engine:
            return Engine()

    return Local()
