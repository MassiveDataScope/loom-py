"""Fixtures shared by the Prometheus adapter unit tests."""

from __future__ import annotations

import pytest
from prometheus_client import CollectorRegistry

from tests.unit.prometheus.doubles import InstrumentContract


@pytest.fixture
def instrument_contract() -> InstrumentContract:
    def contract(registry: CollectorRegistry) -> set[tuple[str, str, str, tuple[str, ...]]]:
        labelnames: dict[str, tuple[str, ...]] = {
            str(getattr(collector, "_name", "")): tuple(getattr(collector, "_labelnames", ()))
            for collector in registry._collector_to_names
        }
        return {
            (metric.name, metric.documentation, metric.type, labelnames.get(metric.name, ()))
            for metric in registry.collect()
        }

    return contract
