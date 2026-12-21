"""Doubles shared by config tests."""

from __future__ import annotations

from pathlib import Path
from typing import Any, ClassVar

import yaml
from fsspec.implementations.memory import MemoryFileSystem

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

    def document(self, document: dict[str, Any], name: str = "base.yaml") -> str:
        """Write *document* as YAML under *name* and return its path for the config loader."""
        self({name: yaml.safe_dump(document)})
        return self.path(name)


DEPLOYED_DOCUMENT: dict[str, Any] = {
    "shared": {"audience": "api"},
    "app": {
        "name": "x",
        "code_path": "src",
        "rest": {
            "title": "Base",
            "auth": {"jwt": {"audience": "${shared.audience}"}},
            "interfaces": {"orders": {"prefix": "/orders"}},
            "disable_routes": [{"method": "GET", "path": "/orders/"}],
        },
        "matrix": [[{"cell": 1}]],
    },
    "observability": {"log": {"config": {"level": "INFO"}}, "prometheus": {"enabled": True}},
    "checks": {"silenced": ["loom.rest.W001"]},
    "stores": {
        "default": {
            "backend": "sqlalchemy",
            "url": "postgresql+asyncpg://app@db/app",
            "pool": {"size": 5},
        },
        "warehouse": {
            "backend": "sqlalchemy",
            "url": "postgresql+asyncpg://app@wh/wh",
            "pool": {"size": 2},
        },
        "sessions": {"backend": "dynamodb", "region": "eu-west-1", "table": "t", "read_timeout": 5},
    },
}


class RecordingFileSystem(MemoryFileSystem):
    """An in-memory filesystem that records every file opened for reading."""

    opened: ClassVar[list[str]] = []

    def _open(self, path: str, mode: str = "rb", *args: Any, **kwargs: Any) -> Any:
        if "r" in mode:
            self.opened.append(path)
        return super()._open(path, mode, *args, **kwargs)


class FixedSecretReader:
    """A secret reader that answers every fetch with *value*, as a JSON key could."""

    def __init__(self, value: object) -> None:
        self._value = value

    def read(self, source: Any, config: Any) -> object:
        return self._value
