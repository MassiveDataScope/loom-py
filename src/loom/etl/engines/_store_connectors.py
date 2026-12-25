"""The store connectors of one run."""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

from loom.core.errors import InvalidUse, InvalidValue
from loom.etl.declarative._declared_table import ModelBoundSpec
from loom.etl.declarative.source import SourceSpec
from loom.etl.declarative.target import TargetSpec
from loom.etl.ports import StoreConnector, TargetWriter

if TYPE_CHECKING:
    from loom.etl.lineage._records import WriteContext


class StoreConnectors(TargetWriter):
    """Find the connector of a spec, and write each target through it.

    Args:
        default: Connector of every spec that names no other store.
        *named: Connectors of the stores a spec names by its ``kind``.
        routed: Connector of each table routed to a store, by logical table name.

    Raises:
        InvalidValue: When two connectors have the same ``backend``.
    """

    def __init__(
        self,
        default: StoreConnector,
        *named: StoreConnector,
        routed: Mapping[str, StoreConnector] = MappingProxyType({}),
    ) -> None:
        counts = Counter(connector.backend for connector in (default, *named))
        repeated = sorted(backend for backend, count in counts.items() if count > 1)
        if repeated:
            raise InvalidValue(f"More than one connector for the store: {', '.join(repeated)}")
        self._default = default
        self._named = {connector.backend: connector for connector in named}
        self._routed = dict(routed)

    def of(self, spec: SourceSpec | TargetSpec) -> StoreConnector:
        """Return the connector of the routed table, of the named store, or the default one."""
        if isinstance(spec, ModelBoundSpec) and spec.table_ref.ref in self._routed:
            return self._routed[spec.table_ref.ref]
        return self._named.get(getattr(spec, "kind", ""), self._default)

    def write(
        self,
        frame: Any,
        spec: TargetSpec,
        params_instance: Any,
        /,
        *,
        streaming: bool = False,
        write_ctx: WriteContext | None = None,
    ) -> None:
        """Write *frame* into *spec* through the writer of its store.

        Args:
            frame: Frame returned by the step's ``execute()``.
            spec: Compiled target specification.
            params_instance: Concrete params for current run.
            streaming: Hint for lazy backends to use streaming materialization.
            write_ctx: Execution context for audit-column injection.

        Raises:
            InvalidUse: When the store is read-only or not configured.
        """
        connector = self.of(spec)
        writer = connector.writer
        if writer is None:
            raise InvalidUse(f"The {connector.backend} store is read-only.")
        writer.write(frame, spec, params_instance, streaming=streaming, write_ctx=write_ctx)


__all__ = ["StoreConnectors"]
