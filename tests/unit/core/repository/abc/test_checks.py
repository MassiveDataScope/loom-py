"""``loom.cursors.E001``: a deployment serving repositories with cursors it cannot trust.

An ``unsigned`` cursor can be forged by any client and an ``ephemeral`` one
is refused by every other instance and after a restart; a ``signed`` section
needs a ``current_key_id`` naming one of its ``keys``. The check judges the
keys as written, so it runs in CI without the key material.
"""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.config import ConfigContext
from loom.core.stores.repository import CURSOR_SIGNING_CHECK
from loom.core.stores.repository.checks import CURSOR_KEY_GRANT_CHECK
from tests.helpers.deploy_checks import DeployReportFactory

_DATABASE = {"stores": {"default": {"backend": "sqlalchemy", "url": "${oc.env:DATABASE_URL}"}}}
_MONGO = {
    "stores": {"default": {"backend": "mongo", "url": "${oc.env:MONGO_URI}", "database": "store"}}
}
_SIGNED = {"current_key_id": "2026-10", "keys": {"2026-10": "${secrets:cursor_2026_10}"}}
_CURSOR_SECRETS = {"cursor_2026_10": {"ssm": "/shop/cursor-2026-10"}}


def _found(deploy_report: DeployReportFactory, raw: dict[str, Any]) -> bool:
    report = deploy_report(ConfigContext.from_dict(raw))
    return any(result.id == CURSOR_SIGNING_CHECK for result in report.errors)


def _with_cursors(backend: dict[str, Any], cursors: dict[str, Any]) -> dict[str, Any]:
    stores = backend.get("stores", {})
    return {**backend, "stores": {**stores, "settings": {"cursors": cursors}}}


class TestCursorSigningChecks:
    @pytest.mark.parametrize("backend", [_DATABASE, _MONGO], ids=["sqlalchemy", "mongo"])
    def test_keys_signing_the_cursors_pass(
        self, deploy_report: DeployReportFactory, backend: dict[str, Any]
    ) -> None:
        assert not _found(deploy_report, _with_cursors(backend, _SIGNED))
        assert not _found(deploy_report, _with_cursors(backend, {"signing": "signed", **_SIGNED}))

    @pytest.mark.parametrize("backend", [_DATABASE, _MONGO], ids=["sqlalchemy", "mongo"])
    @pytest.mark.parametrize(
        "cursors",
        [
            {"signing": "unsigned"},
            {"signing": "ephemeral", **_SIGNED},
            {"signing": "${oc.env:CURSOR_SIGNING}", **_SIGNED},
            {},
            {"current_key_id": "2026-11", "keys": _SIGNED["keys"]},
            {"current_key_id": "${oc.env:CURSOR_KEY_ID}", "keys": _SIGNED["keys"]},
        ],
        ids=[
            "unsigned",
            "ephemeral",
            "placeholder-mode",
            "no-key",
            "unknown-key",
            "placeholder-key",
        ],
    )
    def test_cursors_not_signed_with_a_configured_key_fail(
        self, deploy_report: DeployReportFactory, backend: dict[str, Any], cursors: dict[str, Any]
    ) -> None:
        assert _found(deploy_report, _with_cursors(backend, cursors))

    @pytest.mark.parametrize("backend", [_DATABASE, _MONGO], ids=["sqlalchemy", "mongo"])
    def test_a_store_without_cursor_settings_is_not_judged(
        self, deploy_report: DeployReportFactory, backend: dict[str, Any]
    ) -> None:
        assert not _found(deploy_report, backend)


class TestCursorKeyGrantChecks:
    @staticmethod
    def _findings(
        deploy_report: DeployReportFactory,
        services: dict[str, Any],
        stores: dict[str, Any] = _DATABASE,
    ) -> list[str]:
        raw = {
            **_with_cursors(stores, _SIGNED),
            "secrets": _CURSOR_SECRETS,
            "services": services,
        }
        report = deploy_report(ConfigContext.from_dict(raw))
        return [result.message for result in report.errors if result.id == CURSOR_KEY_GRANT_CHECK]

    def test_a_service_opening_a_store_without_the_cursor_key_secret_fails(
        self, deploy_report: DeployReportFactory
    ) -> None:
        services = {"orders": {"stores": ["default"]}}

        assert self._findings(deploy_report, services) == [
            "services.orders opens a store but not the cursor key secrets 'cursor_2026_10'"
        ]

    def test_a_service_listing_the_cursor_key_secret_passes(
        self, deploy_report: DeployReportFactory
    ) -> None:
        services = {"orders": {"stores": ["default"], "secrets": ["cursor_2026_10"]}}

        assert self._findings(deploy_report, services) == []

    def test_a_service_opening_no_store_needs_no_cursor_key(
        self, deploy_report: DeployReportFactory
    ) -> None:
        assert self._findings(deploy_report, {"notify": {}}) == []

    def test_a_service_listing_no_store_opens_the_implicit_default_store(
        self, deploy_report: DeployReportFactory
    ) -> None:
        services = {"api": {"stores": []}}

        assert self._findings(deploy_report, services, stores={}) == [
            "services.api opens a store but not the cursor key secrets 'cursor_2026_10'"
        ]
