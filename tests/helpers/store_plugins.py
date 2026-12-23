"""Store plugins and the entry points registering them, for the tests that resolve stores."""

from __future__ import annotations

from importlib.metadata import EntryPoint
from typing import ClassVar

from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.catalog import PLUGIN_ENTRY_POINT_GROUP, StoreCapabilities, StoreSpec


class FakePlugin:
    """A plugin that only carries its name."""

    name: ClassVar[str] = "fake"


class CustomPlugin:
    """A plugin whose store is transactional when its section says so."""

    name: ClassVar[str] = "custom"

    def capabilities(self, spec: StoreSpec) -> StoreCapabilities:
        return StoreCapabilities(
            can_serve_models=True,
            is_transactional=spec.section().get("transactional", False),
        )


class LegacyPlugin:
    """A plugin that does not describe its store."""

    name: ClassVar[str] = "legacy"


FAKE = EntryPoint("fake", f"{__name__}:FakePlugin", PLUGIN_ENTRY_POINT_GROUP)
ALPHA = EntryPoint("alpha", FAKE.value, PLUGIN_ENTRY_POINT_GROUP)
ZETA = EntryPoint("zeta", FAKE.value, PLUGIN_ENTRY_POINT_GROUP)
CUSTOM = EntryPoint("custom", f"{__name__}:CustomPlugin", PLUGIN_ENTRY_POINT_GROUP)
LEGACY = EntryPoint("legacy", f"{__name__}:LegacyPlugin", PLUGIN_ENTRY_POINT_GROUP)
AUDIT_WITHOUT_ITS_DRIVER = EntryPoint(
    "audit", "acme_driver.plugin:Plugin", PLUGIN_ENTRY_POINT_GROUP
)
"""A plugin whose module needs ``acme_driver``, which is never installed."""
AUDIT_WITHOUT_A_LOOM_MODULE = EntryPoint("audit", "loom.x:Plugin", PLUGIN_ENTRY_POINT_GROUP)
"""A plugin in a module of loom that does not exist."""

WITHOUT_ITS_DRIVER = {
    name: EntryPoint(name, AUDIT_WITHOUT_ITS_DRIVER.value, PLUGIN_ENTRY_POINT_GROUP)
    for name in ("sqlalchemy", "mongo", "clickhouse")
}
"""By name, a registration of each built-in store kind whose module does not import."""

NO_PLUGIN = InstalledEntryPoints([])
