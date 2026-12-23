"""The Claude Code plugin: the skill directory, listed by the catalog at the repository root."""

from __future__ import annotations

import json
from pathlib import Path

from loom_devtools.agent_setup import LOOM_SERVER

REPOSITORY = Path(__file__).resolve().parents[2]
PLUGIN = REPOSITORY / "devtools" / "src" / "loom_devtools" / "skill"
MANIFEST = json.loads((PLUGIN / ".claude-plugin" / "plugin.json").read_text(encoding="utf-8"))
CATALOG = json.loads(
    (REPOSITORY / ".claude-plugin" / "marketplace.json").read_text(encoding="utf-8")
)


def test_the_catalog_lists_the_directory_that_holds_the_skill() -> None:
    [entry] = CATALOG["plugins"]

    assert (REPOSITORY / entry["source"]).resolve() == PLUGIN
    assert (PLUGIN / "SKILL.md").is_file()


def test_the_catalog_and_the_manifest_agree_on_the_name() -> None:
    """The installation id takes the first and the skill prefix the second."""
    assert (CATALOG["name"], CATALOG["plugins"][0]["name"], MANIFEST["name"]) == ("loom",) * 3


def test_the_plugin_starts_the_server_that_install_writes() -> None:
    assert MANIFEST["mcpServers"] == {"loom": LOOM_SERVER}
