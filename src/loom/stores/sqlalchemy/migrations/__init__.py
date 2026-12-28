"""Alembic support for a store's schema: the environment, its revision lines and the hook.

``ENV_TEMPLATE_PATH`` points at the structure ``env.py`` a product copies into
its script directory; it is a data file, not a module, because it is not
importable outside an Alembic run. The data directory's ``env.py`` is the
same call with ``kind=RevisionKind.DATA``.
"""

from __future__ import annotations

from pathlib import Path

from loom.core.stores.migrations import RevisionKind
from loom.stores.sqlalchemy.migrations.alembic_env import alembic_config
from loom.stores.sqlalchemy.migrations.hook import ScopeProtectionRewriter
from loom.stores.sqlalchemy.migrations.revision_line import RevisionLine
from loom.stores.sqlalchemy.migrations.upgrade import UpgradeReport

ENV_TEMPLATE_PATH = Path(__file__).with_name("env_template.py.txt")

__all__ = [
    "ENV_TEMPLATE_PATH",
    "RevisionKind",
    "RevisionLine",
    "ScopeProtectionRewriter",
    "UpgradeReport",
    "alembic_config",
]
