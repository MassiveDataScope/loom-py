"""Put the chosen format on the process's logging."""

from __future__ import annotations

import logging
import sys
from typing import Final, TextIO

HANDLER_NAME: Final = "loom"
"""Name of the handler loom installs, so a second configuration replaces it only."""

EXPORT_HANDLER_NAME: Final = "loom.export"
"""Name of the handler that exports the records, so a second configuration replaces it too."""


def _stream_handler(
    root: logging.Logger, formatter: logging.Formatter, stream: TextIO | None
) -> None:
    """Put loom's handler with *formatter* on *root*, writing to *stream* or stdout."""
    handler = logging.StreamHandler(sys.stdout if stream is None else stream)
    handler.setFormatter(formatter)
    handler.set_name(HANDLER_NAME)
    root.addHandler(handler)
