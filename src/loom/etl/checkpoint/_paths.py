"""Folder layout of the checkpoints under their root."""

from __future__ import annotations

from dataclasses import dataclass

from loom.etl._uri import join_uri


@dataclass(frozen=True, slots=True)
class CheckpointRoot:
    """The root the checkpoints are stored under.

    Args:
        uri: Cloud URI or local path of the root.
    """

    uri: str

    def run(self, run_id: str) -> str:
        """The folder of the RUN-scope checkpoints of *run_id*."""
        return join_uri(self.uri, "runs", run_id)

    def correlation(self, correlation_id: str) -> str:
        """The folder of the CORRELATION-scope checkpoints of *correlation_id*."""
        return join_uri(self.uri, "correlations", correlation_id)
