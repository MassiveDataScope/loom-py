"""PySpark backend with physical adapters loaded when their exports are requested."""

from importlib import import_module
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from loom.etl.engines.spark._reader import SparkSourceReader
    from loom.etl.engines.spark._schema import apply_schema_spark
    from loom.etl.engines.spark._writer import SparkTargetWriter

_EXPORTS = {
    "SparkSourceReader": "._reader",
    "SparkTargetWriter": "._writer",
    "apply_schema_spark": "._schema",
}

__all__ = [
    "SparkSourceReader",
    "SparkTargetWriter",
    "apply_schema_spark",
]


def __getattr__(name: str) -> Any:
    """Load a public export on first access."""
    module = _EXPORTS.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(import_module(module, __name__), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    """Include the deferred exports in module discovery."""
    return sorted({*globals(), *__all__})
