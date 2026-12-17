"""Doubles shared by the seal tests."""

from __future__ import annotations

from typing_extensions import override

from loom.core.execution import ExecutionResolver, Kind


class AcmeBoundLedger:
    """Bound before seal."""


class AcmeLateLedger(AcmeBoundLedger):
    """What a late registration tries to bind."""


ACME_CRM = Kind("acme-crm")


class AcmeCrmMarker:
    """A constructor marker of :data:`ACME_CRM`."""


class AcmeCrmAdapter:
    def __init__(self, crm: object = AcmeCrmMarker()) -> None:
        self.crm = crm


class AcmeUsesCrm:
    def __init__(self, adapter: AcmeCrmAdapter) -> None:
        self.adapter = adapter


class AcmeCrmResolver(ExecutionResolver):
    """An in-memory resolver for the CRM marker."""

    @override
    def resolve(self, declaration: object, annotation: object) -> object:
        return "acme-crm-handle"
