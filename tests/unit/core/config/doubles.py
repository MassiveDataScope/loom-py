"""Doubles shared by config tests."""

from __future__ import annotations

from pathlib import Path

from loom.core.model import LoomFrozenStruct


class AcmeDbConfig(LoomFrozenStruct, frozen=True):
    host: str
    port: int = 5432


class BotocoreClientError(Exception):
    """Stand-in for ``botocore.exceptions.ClientError`` (not a test dep)."""

    def __init__(self, message: str, response: dict[str, object]) -> None:
        super().__init__(message)
        self.response = response


class YamlTree:
    """Build YAML files under a test's temporary directory."""

    def __init__(self, root: Path) -> None:
        self.root = root

    def __call__(self, files: dict[str, str], /) -> None:
        for name, content in files.items():
            target = self.root / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content, encoding="utf-8")

    def path(self, name: str) -> str:
        """Return a file path for the config loader."""
        return str(self.root / name)

    @staticmethod
    def includes(*entries: str) -> str:
        """Render include entries in declaration order."""
        return "includes:\n" + "".join(f"  - {entry}\n" for entry in entries)
