"""Names of the handlers Loom owns."""

from __future__ import annotations

from typing import Final

HANDLER_NAME: Final = "loom"
"""Name of the handler loom installs, so a second configuration replaces it only."""

EXPORT_HANDLER_NAME: Final = "loom.export"
"""Name of the handler that exports the records, so a second configuration replaces it too."""
