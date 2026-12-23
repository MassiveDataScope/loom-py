"""``loom.audit.W001``: a store whose audit log is switched off records nothing (FR-008)."""

from __future__ import annotations

from loom.core.checks import CheckRun, Finding
from loom.core.config import ConfigContext
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.audit_checks import AUDIT_DISABLED_CHECK, CHECKS
from loom.testing import make


class TestAuditCheck:
    def _run(self, stores: dict[str, object]) -> Finding | None:
        check = dict(CHECKS.items())[AUDIT_DISABLED_CHECK]
        config = ConfigContext.from_dict({"stores": stores})
        return check(
            make(CheckRun, config=config, installed=make(InstalledEntryPoints, entries=[]))
        )

    def test_audit_switched_off_is_reported_with_the_store(self) -> None:
        finding = self._run(
            {"main": {"backend": "sqlalchemy", "schema": {"audit": {"enabled": False}}}}
        )

        assert finding is not None
        assert "stores.main.schema.audit.enabled" in finding.message

    def test_audit_left_on_or_unset_is_quiet(self) -> None:
        assert (
            self._run({"main": {"backend": "sqlalchemy", "schema": {"audit": {"enabled": True}}}})
            is None
        )
        assert self._run({"main": {"backend": "sqlalchemy"}}) is None
        assert self._run({}) is None

    def test_the_shared_settings_are_not_read_as_a_store(self) -> None:
        assert self._run({"settings": {"schema": {"audit": {"enabled": False}}}}) is None
