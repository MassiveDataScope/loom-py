"""A miniature loom: the source CodeGraph indexes for the PublicGraph fixture."""

from loom.core.engine import Engine


def start() -> str:
    return Engine.build().run()
