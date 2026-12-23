"""What the A2A surface publishes about one agent, precomputed at mount.

The card paths are public; every invocation route locks itself unless its
agent allows anonymous callers.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Final

from starlette.responses import Response

from loom.ai.event import AiEvent, AiKey
from loom.core.log_names import LogField

_logger = logging.getLogger(__name__)

_MEDIA_TYPE_JSON: Final[str] = "application/json"


@dataclass(frozen=True, slots=True)
class PublishedAgent:
    """One agent published over A2A, with everything the routes need precomputed."""

    name: str
    card: bytes
    max_steps: int
    is_anonymous_allowed: bool
    conversational: bool

    def card_response(self) -> Response:
        """The agent's card, encoded once at mount: the handler of its card route."""
        return Response(content=self.card, media_type=_MEDIA_TYPE_JSON)

    def announce(self, *, prefix: str) -> None:
        """Emit the startup WARNING naming the route now reachable from outside.

        Its fields tell how callers are admitted: with a verified identity or
        anonymously; anonymous and conversational together make the
        ``contextId`` the only credential of a thread.
        """
        _logger.warning(
            AiEvent.A2A_AGENT_PUBLISHED,
            extra={
                AiKey.AGENT: self.name,
                LogField.HTTP_ROUTE: f"{prefix}/{self.name}",
                AiKey.ANONYMOUS: self.is_anonymous_allowed,
                AiKey.CONVERSATIONAL: self.conversational,
            },
        )
