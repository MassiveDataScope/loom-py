"""Deploy checks of the configuration as written, run for every root.

The checks read the document as written and resolve nothing. A finding names
the key and never the value.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final
from urllib.parse import urlparse

from loom.core.checks import Finding, deploy_check
from loom.core.config.keys import INTERPOLATION
from loom.core.model.redaction import mask_dsn

if TYPE_CHECKING:
    from loom.core.config.context import ConfigContext

EMBEDDED_PASSWORD_CHECK: Final = "loom.config.W001"  # noqa: S105
"""Id of the check warning about a password embedded in a configuration URL."""

INSECURE_EXPORTER_CHECK: Final = "loom.config.W002"
"""Id of the check warning about an insecure OTLP exporter for an endpoint that is not local."""

_LOCAL_HOSTS: Final = frozenset({"127.0.0.1", "localhost", "::1"})


@deploy_check(EMBEDDED_PASSWORD_CHECK)
def _embedded_password(config: ConfigContext) -> Finding | None:
    paths = _password_urls(config.document(), "")
    if not paths:
        return None
    named = ", ".join(paths)
    return Finding(
        message=f"{named} embeds a password in a URL.",
        hint="move the password to a password field and leave it out of the URL.",
    )


@deploy_check(INSECURE_EXPORTER_CHECK)
def _insecure_exporter(config: ConfigContext) -> Finding | None:
    enabled = config.raw("observability.otel.enabled", False)
    insecure = config.raw("observability.otel.config.insecure", False)
    endpoint = config.raw("observability.otel.config.endpoint")
    if enabled is False or insecure is False or endpoint is None:
        return None
    if _is_local_endpoint(endpoint):
        return None
    return Finding(
        message="the OTLP exporter is set insecure for an endpoint that is not local.",
        hint="write observability.otel.config.insecure: false, or export to a local collector.",
    )


def _is_local_endpoint(endpoint: object) -> bool:
    written = str(endpoint)
    if INTERPOLATION in written:
        return False
    try:
        url = urlparse(written)
        host, _port = url.hostname, url.port
    except ValueError:
        return False
    return host in _LOCAL_HOSTS


def _password_urls(node: object, path: str) -> list[str]:
    if isinstance(node, str):
        if INTERPOLATION in node or not path:
            return []
        if mask_dsn(node) != node:
            return [path]
        return []
    if isinstance(node, dict):
        found: list[str] = []
        for key, item in node.items():
            child = f"{path}.{key}" if path else str(key)
            found.extend(_password_urls(item, child))
        return found
    if isinstance(node, list):
        found = []
        for index, item in enumerate(node):
            found.extend(_password_urls(item, f"{path}[{index}]"))
        return found
    return []
