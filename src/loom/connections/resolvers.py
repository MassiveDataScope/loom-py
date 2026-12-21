"""The resolvers loom registers for a configuration: the AWS ones and the core's own."""

from __future__ import annotations

from collections.abc import Sequence

from loom.connections.aws import SecretResolver
from loom.core.config import ConfigResolver
from loom.core.config.resolver import default_resolvers, merge_resolvers


def built_in_resolvers() -> tuple[ConfigResolver, ...]:
    """Return ``secrets`` and the core's default resolvers, freshly built.

    ``secrets`` reads a secret by its name under ``secrets``, from SSM or
    Secrets Manager. Its readers build their client lazily on the first fetch,
    from the ``aws:`` section of the configuration they resolve, as written, and
    the AWS SDK's default credential chain.
    """
    return (SecretResolver(), *default_resolvers())


def with_built_in_resolvers(
    explicit: Sequence[ConfigResolver] = (),
) -> tuple[ConfigResolver, ...]:
    """Return *explicit* followed by the built-in resolvers whose names are free.

    Args:
        explicit: User resolvers that keep their position and always win their name.

    Returns:
        ``explicit`` in order, followed by the built-in resolvers whose name is neither
        taken by ``explicit`` nor already registered.
    """
    return merge_resolvers(explicit, built_in_resolvers())


__all__ = ["built_in_resolvers", "with_built_in_resolvers"]
