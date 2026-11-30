"""The ``from_json`` decoding of each JSON mismatch policy and recognition of a FAILFAST refusal."""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import suppress
from typing import Any, Final

from py4j.protocol import Py4JError
from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql import types as T

from loom.core.errors import InvalidType
from loom.etl.schema import JsonMismatch

_FROM_JSON_OPTIONS: Final[Mapping[JsonMismatch, Mapping[str, str]]] = {
    JsonMismatch.FAIL: {"mode": "FAILFAST", "timeZone": "UTC"},
    JsonMismatch.NULL: {"mode": "PERMISSIVE", "timeZone": "UTC"},
}

_REFUSAL_CLASS: Final = "MALFORMED_RECORD_IN_PARSING"
_ERROR_CLASS_GETTERS: Final = ("getCondition", "getErrorClass")


def json_decoded(column: str, schema: T.DataType, on_mismatch: JsonMismatch) -> Column:
    """The JSON text of *column* decoded into *schema* under the *on_mismatch* policy.

    Raises:
        InvalidType: *schema* is neither a struct nor an array, the shapes Spark decodes into.
    """
    if not isinstance(schema, T.StructType | T.ArrayType):
        raise InvalidType(f"schema must be a Spark struct or array, not {type(schema).__name__}")
    return F.from_json(F.col(column), schema, dict(_FROM_JSON_OPTIONS[on_mismatch]))


def is_json_decode_failure(error: Exception) -> bool:
    """Whether *error* is a FAILFAST ``from_json`` rejecting a document."""
    java_error = getattr(error, "java_exception", None)
    while java_error is not None:
        if _error_class_of(java_error).startswith(_REFUSAL_CLASS):
            return True
        java_error = java_error.getCause()
    return False


def _error_class_of(java_error: Any) -> str:
    for getter in _ERROR_CLASS_GETTERS:
        with suppress(Py4JError):
            return str(getattr(java_error, getter)() or "")
    return ""
