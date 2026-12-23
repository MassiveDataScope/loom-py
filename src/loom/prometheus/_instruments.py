"""Declarative construction and process-wide caching of Prometheus instruments.

Internal module.  Each adapter in :mod:`loom.prometheus` declares a table of
:class:`InstrumentSpec` values and resolves that table through the
shared instrument cache::

    _REQUESTS = counter_spec("loom_usecase_requests", "Executions by outcome.", "usecase")
    _SPECS = (_REQUESTS,)

    instruments = instrument_cache.for_registry(registry, _SPECS)
    requests_total = instruments[_REQUESTS]
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from threading import Lock
from typing import TYPE_CHECKING, Any, Generic, TypeVar, cast
from weakref import WeakKeyDictionary

from prometheus_client import REGISTRY, CollectorRegistry, Counter, Histogram
from prometheus_client.metrics import MetricWrapperBase

from loom.core.errors import InvalidValue

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

_InstrumentT = TypeVar("_InstrumentT", bound="MetricWrapperBase")


class InstrumentKind(Enum):
    """Prometheus instrument type a spec is built as."""

    COUNTER = "counter"
    HISTOGRAM = "histogram"

    def _factory(self) -> type[MetricWrapperBase]:
        """Return the prometheus_client class for this kind."""
        factories: dict[InstrumentKind, type[MetricWrapperBase]] = {
            InstrumentKind.COUNTER: Counter,
            InstrumentKind.HISTOGRAM: Histogram,
        }
        return factories[self]


@dataclass(frozen=True)
class InstrumentSpec(Generic[_InstrumentT]):
    """Immutable description of a single Prometheus instrument.

    Doubles as the lookup key of the instrument built from it in
    :class:`InstrumentSet`.

    Args:
        kind: Instrument type to build.
        name: Metric name as exported to Prometheus.
        documentation: Metric help string.
        labelnames: Label names, in declaration order.
    """

    kind: InstrumentKind
    name: str
    documentation: str
    labelnames: tuple[str, ...]

    def _resolve(
        self,
        cache: dict[str, MetricWrapperBase],
        registry: CollectorRegistry,
    ) -> MetricWrapperBase:
        """Return the instrument from the registry's name cache, building it as needed.

        Raises:
            InvalidValue: If the cached instrument has a different kind or labels.
        """
        cached = cache.get(self.name)
        if cached is None:
            cached = self._build(registry)
            cache[self.name] = cached
            return cached
        self._reject_mismatch(cached)
        return cached

    def _reject_mismatch(self, cached: MetricWrapperBase) -> None:
        """Check the instrument already registered under this spec's name.

        Raises:
            InvalidValue: If kind or label names differ from the cached instrument.
        """
        labelnames = tuple(cached._labelnames)  # noqa: SLF001
        if isinstance(cached, self.kind._factory()) and labelnames == self.labelnames:
            return
        message = (
            f"Metric {self.name!r} is already registered as {type(cached).__name__} "
            f"with labels {labelnames}, cannot build it as {self.kind.value} "
            f"with labels {self.labelnames}."
        )
        raise InvalidValue(message)

    def _build(self, registry: CollectorRegistry) -> MetricWrapperBase:
        """Build and register the instrument described by this spec."""
        return self.kind._factory()(
            self.name,
            self.documentation,
            self.labelnames,
            registry=registry,
        )


def counter_spec(name: str, documentation: str, *labelnames: str) -> InstrumentSpec[Counter]:
    """Declare a Counter instrument.

    Args:
        name: Metric name as exported to Prometheus.
        documentation: Metric help string.
        *labelnames: Label names, in declaration order.

    Returns:
        Spec that yields a ``Counter``.
    """
    return InstrumentSpec(InstrumentKind.COUNTER, name, documentation, labelnames)


def histogram_spec(name: str, documentation: str, *labelnames: str) -> InstrumentSpec[Histogram]:
    """Declare a Histogram instrument.

    Args:
        name: Metric name as exported to Prometheus.
        documentation: Metric help string.
        *labelnames: Label names, in declaration order.

    Returns:
        Spec that yields a ``Histogram``.
    """
    return InstrumentSpec(InstrumentKind.HISTOGRAM, name, documentation, labelnames)


class InstrumentSet:
    """Instruments built from a spec table, addressable by their spec.

    Args:
        instruments: Instrument per spec, as built for one registry.
    """

    def __init__(self, instruments: Mapping[InstrumentSpec[Any], MetricWrapperBase]) -> None:
        self._instruments = instruments

    def __getitem__(self, spec: InstrumentSpec[_InstrumentT]) -> _InstrumentT:
        """Return the instrument built from *spec*.

        Args:
            spec: Spec that is part of the table this set was built from.

        Returns:
            The instrument, typed as the spec declares it.

        Raises:
            KeyError: If *spec* is not part of the table.
        """
        return cast("_InstrumentT", self._instruments[spec])


class InstrumentCache:
    """Share one instrument per metric name and live registry."""

    def __init__(self) -> None:
        self._by_registry: WeakKeyDictionary[CollectorRegistry, dict[str, MetricWrapperBase]] = (
            WeakKeyDictionary()
        )
        self._lock = Lock()

    def for_registry(
        self,
        registry: CollectorRegistry | None,
        specs: Sequence[InstrumentSpec[Any]],
    ) -> InstrumentSet:
        """Return the instruments for *specs* bound to *registry*.

        Every registry holds at most one instrument per metric name, built on first
        request and reused afterwards, so several adapters sharing a registry share
        its instruments instead of colliding on duplicate collectors.  Passing the
        global default registry explicitly is the same registry as passing ``None``.
        Registries keep separate instruments from each other, and a
        garbage-collected registry releases its own.  The first spec to claim a name
        fixes its documentation.

        Args:
            registry: Target ``CollectorRegistry``, or ``None`` for the global
                default registry.
            specs: Instrument table to build.

        Returns:
            Set of instruments, addressable by the specs in *specs*.

        Raises:
            InvalidValue: If a spec asks for a metric name the registry already holds
                as a different instrument kind or with different label names.
        """
        target = registry if registry is not None else REGISTRY
        with self._lock:
            cache = self._by_registry.setdefault(target, {})
            return InstrumentSet({spec: spec._resolve(cache, target) for spec in specs})


instrument_cache = InstrumentCache()
