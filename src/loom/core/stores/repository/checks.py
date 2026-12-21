"""Deploy check of pagination cursors: tokens a deployed application cannot trust.

``loom.cursors.E001``: a configuration that turns cursor paging on, with a
``stores.settings.cursors`` section, does not sign its cursors with a
configured key. ``signing: unsigned`` lets any client forge a position, and
``signing: ephemeral`` signs with a key no other instance or restart shares. A
``signed`` section without a ``current_key_id`` naming one of its ``keys``
fails at startup anyway; the check reports it in ``loom check --deploy`` too.
Without the section no cursor is issued and nothing is checked.

``loom.cursors.E002``: a service opens a store, the implicit default one
included, but does not open the secret of every signing key. A service opens
the stores it lists and, as composition does, the default store when
``stores`` does not declare it. Each key is a secret read by its name, and
``stores.settings`` gives no service a secret, so every service that opens a
store lists the secrets of the keys under ``services.<service>.secrets``.

The check reads the keys as written and resolves no placeholder, so it runs
in CI without the keys themselves: ``signing`` must be absent or the literal
``signed``, and ``current_key_id`` a literal entry of ``keys``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final

from loom.core.checks import CheckSet, Finding
from loom.core.config.keys import ConfigSection
from loom.core.config.secret_reads import SecretReads
from loom.core.config.secrets import ServiceSecrets
from loom.core.stores.catalog import StoreCatalog
from loom.core.stores.repository.cursor import CURSOR_SIGNING_CHECK, CURSORS_SECTION, CursorConfig

if TYPE_CHECKING:
    from loom.core.checks import CheckRun
    from loom.core.config.context import ConfigContext

CHECKS: Final = CheckSet()
"""Checks of ``stores.settings.cursors``, run when the process uses that path."""

_SECTION = CURSORS_SECTION
_SIGNED = CursorConfig().signing
_HINT = (
    f"drop {_SECTION}.signing from the deployed configuration (signed is the default) "
    f"and set {_SECTION}.current_key_id and {_SECTION}.keys, each key a secret read by "
    "its name: ${secrets:<name>}."
)
CURSOR_KEY_GRANT_CHECK: Final = "loom.cursors.E002"
"""The id of the check that every service opening a store opens the cursor keys."""


@CHECKS.register(CURSOR_SIGNING_CHECK)
def _cursors_signed(config: ConfigContext) -> Finding | None:
    written = config.raw(_SECTION)
    if written is None:
        return None
    cursors = written if isinstance(written, dict) else {}
    signing = cursors.get("signing", _SIGNED)
    if signing != _SIGNED:
        return Finding(
            message=f"{_SECTION}.signing is {signing!r}: cursor tokens are not signed "
            "with a key every instance shares.",
            hint=_HINT,
        )
    keys = cursors.get("keys")
    current = cursors.get("current_key_id")
    if isinstance(keys, dict) and isinstance(current, str) and current in keys:
        return None
    return Finding(
        message=f"{_SECTION} names no signing key: current_key_id must name an entry of keys.",
        hint=_HINT,
    )


@CHECKS.register_run_check(CURSOR_KEY_GRANT_CHECK)
def _cursor_keys_opened(run: CheckRun) -> Finding | None:
    written = run.config.raw(_SECTION)
    if not isinstance(written, dict) or written.get("signing", _SIGNED) != _SIGNED:
        return None
    keys = {name for _key, name in SecretReads(written.get("keys")).names()}
    services = ServiceSecrets(run.config.document())
    catalog = StoreCatalog.from_config(run.config, installed=run.installed)
    missing = {
        service: sorted(keys - (services.grant(service).names or frozenset()))
        for service in services.declared
        if catalog.opening(services.stores(service)).opens_a_store()
    }
    lacking = {service: names for service, names in missing.items() if names}
    if not lacking:
        return None
    return Finding(
        message="; ".join(
            f"{ConfigSection.SERVICES}.{service} opens a store but not the cursor key "
            f"secrets {', '.join(map(repr, names))}"
            for service, names in sorted(lacking.items())
        ),
        hint=f"list the secrets of {_SECTION}.keys under services.<service>.secrets of every "
        "service that opens a store: stores.settings gives no service a secret.",
    )


__all__ = ["CHECKS", "CURSOR_KEY_GRANT_CHECK"]
