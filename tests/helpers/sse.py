"""Readers of the server-sent events the agent surfaces put on the wire.

:class:`SseFrame` is one encoded event frame, refused unless it has the
published shape. :class:`SseBody` is a whole response body: the HTTP agent
surface's named frames, or the A2A surface's JSON-RPC frames.
"""

from __future__ import annotations

import json
import re
from collections.abc import AsyncIterable
from dataclasses import dataclass
from typing import Any

_FRAME = re.compile(r"event: (?P<name>[^\n]+)\ndata: (?P<data>[^\n]*)\n\n")
_EVENT_LINE = "event: "
_DATA_LINE = "data: "
_FRAME_END = "\n\n"
_COMMENT = ":"


@dataclass(frozen=True, slots=True)
class SseFrame:
    """One event frame: ``event: <name>``, ``data: <json>`` and a blank line, nothing else."""

    name: str
    data: dict[str, Any]

    @classmethod
    def parse(cls, frame: bytes) -> SseFrame:
        """Read one encoded frame.

        Raises:
            ValueError: When *frame* is not exactly one event line, one data
                line and the blank line that ends it.
        """
        text = frame.decode("utf-8")
        matched = _FRAME.fullmatch(text)
        if matched is None:
            raise ValueError(f"not one SSE event frame: {text!r}")
        return cls(name=matched["name"], data=dict(json.loads(matched["data"])))


@dataclass(frozen=True, slots=True)
class SseBody:
    """A whole SSE response body, comment frames included."""

    text: str

    @classmethod
    async def from_stream(cls, stream: AsyncIterable[bytes]) -> SseBody:
        """Read every frame *stream* sends, until it ends."""
        return cls(b"".join([frame async for frame in stream]).decode("utf-8"))

    def frames(self) -> list[SseFrame]:
        """Every event frame in order, comment frames skipped.

        Raises:
            ValueError: When the body does not end a frame, or a frame does not
                have the published shape.
        """
        *chunks, rest = self.text.split(_FRAME_END)
        if rest:
            raise ValueError(f"the body does not end a frame: {rest!r}")
        return [
            SseFrame.parse(f"{chunk}{_FRAME_END}".encode())
            for chunk in chunks
            if not chunk.startswith(_COMMENT)
        ]

    def count(self, frame: bytes) -> int:
        """How many times the exact *frame* was sent."""
        return self.text.count(frame.decode("utf-8"))

    def names(self) -> list[str]:
        """The event names in order, ignoring comment frames."""
        return [line[len(_EVENT_LINE) :] for line in self._lines(_EVENT_LINE)]

    def frame(self, name: str) -> dict[str, Any]:
        """The decoded data of the single frame named *name*.

        Raises:
            ValueError: When the body carries no frame or several frames of that name.
        """
        lines = self.text.splitlines()
        (position,) = [index for index, line in enumerate(lines) if line == f"{_EVENT_LINE}{name}"]
        return dict(json.loads(lines[position + 1][len(_DATA_LINE) :]))

    def rpc_results(self) -> list[dict[str, Any]]:
        """The ``result`` object of every JSON-RPC frame, in order."""
        return [json.loads(line[len(_DATA_LINE) :])["result"] for line in self._lines(_DATA_LINE)]

    def output_artifact(self) -> object:
        """The ``data`` part of the single ``output`` artifact update.

        Raises:
            LookupError: When no artifact update carries the output.
        """
        for result in self.rpc_results():
            artifact = result.get("artifact")
            if isinstance(artifact, dict) and artifact.get("artifactId") == "output":
                return artifact["parts"][0]["data"]
        raise LookupError("no output artifact-update in the stream")

    def _lines(self, prefix: str) -> list[str]:
        return [line for line in self.text.splitlines() if line.startswith(prefix)]
