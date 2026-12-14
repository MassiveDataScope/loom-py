"""A private module: nothing here is public, whatever its name."""

from loom.core.base import Base


def hidden() -> None:
    Visible().describe()


class Visible(Base):
    pass
