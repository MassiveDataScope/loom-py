"""Pluggable config resolver protocol.

Resolvers extend the YAML loader with custom ``${prefix:key}`` interpolation,
reading values from other sources at parse time.

Register resolvers via :meth:`~loom.core.config.ConfigContext.from_yaml`::

    config = ConfigContext.from_yaml("s3://bucket/prod.yaml", resolvers=[MyResolver()])

YAML placeholders::

    storage:
      catalogs:
        main:
          region: ${myresolver:prod/databricks/region}

The resolver name becomes the placeholder prefix.  Values are resolved
when OmegaConf materialises the config — i.e. at job startup, so secret
rotation takes effect on the next run without redeployment.

Built-in resolvers
------------------
``${secrets:<name>}`` is loom's own: it reads a secret declared under
``secrets`` by its name, as a reference revealed only where it is used (see
:mod:`loom.core.config.secret_reads`). Every load registers it, and no other
resolver may take the name ``secrets``.
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from loom.core.config._interpolations import referenced
from loom.core.config.resolution import _split_resolver_key


@runtime_checkable
class ConfigResolver(Protocol):
    """Protocol for pluggable config value resolvers.

    Implementors provide a *name* (used as the OmegaConf placeholder prefix)
    and a *resolve* callable that fetches the actual value at parse time.

    Custom resolvers only need to satisfy this two-member protocol::

        class RegionResolver:
            @property
            def name(self) -> str:
                return "region"

            def resolve(self, key: str) -> object:
                return regions.lookup(key)

        config = ConfigContext.from_yaml("config/prod.yaml", resolvers=[RegionResolver()])
    """

    @property
    def name(self) -> str:
        """OmegaConf resolver prefix.

        Used as the placeholder prefix in YAML: ``${<name>:key}``.
        Must be unique across all registered resolvers.

        Returns:
            Resolver name string (e.g. ``"region"``).
        """
        ...

    def resolve(self, key: str) -> object:
        """Resolve *key* to its string value.

        Called by OmegaConf when materialising ``${<name>:key}``
        placeholders.  Runs at config parse time (job startup), so the
        returned value reflects the current state of the backing store.

        Args:
            key: Key portion of the placeholder after the prefix separator
                (e.g. ``"db_url"`` for ``${secrets:db_url}``).

        Returns:
            Resolved value. Typically a string, but may be a structured type
            when the resolver supports JSON navigation.
        """
        ...


def fetched_name(key: str) -> str:
    """The secret or parameter a resolver *key* fetches: no JSON tail, ``%VAR%`` unexpanded.

    ``/app/db.host`` fetches ``/app/db`` and navigates ``host``; the manifest
    names ``/app/db``.
    """
    return _split_resolver_key(key)[0]


__all__ = [
    "ConfigResolver",
    "fetched_name",
    "referenced",
]
