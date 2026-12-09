"""Cloud URI schemes the ETL storage layer recognises, and how its URIs join.

Internal module — not part of the public API.
"""

from __future__ import annotations

CLOUD_SCHEMES = frozenset({"s3", "gs", "gcs", "abfss", "abfs", "az", "r2"})
"""URI schemes of the object stores loom reads and writes."""


def is_cloud_path(path: str) -> bool:
    """Return ``True`` when *path* uses a supported cloud URI scheme."""
    if "://" not in path:
        return False
    scheme, _ = path.split("://", 1)
    return scheme.lower() in CLOUD_SCHEMES


def join_uri(base: str, *parts: str) -> str:
    """*base* and *parts* joined by single slashes, keeping a cloud scheme intact.

    An empty *base* joins from the filesystem root: ``join_uri("", "raw")`` is ``/raw``.
    """
    root = base.rstrip("/")
    suffix = "/".join(part.strip("/") for part in parts if part)
    if not root:
        return f"/{suffix}" if suffix else "/"
    return f"{root}/{suffix}" if suffix else root


__all__ = ["CLOUD_SCHEMES", "is_cloud_path", "join_uri"]
