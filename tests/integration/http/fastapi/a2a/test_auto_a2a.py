"""The composition root mounts the inbound A2A surface (T183, FR-041).

``mount_a2a_endpoints`` had no caller in ``src/``: the whole inbound transport
was implemented, tested in isolation, and unreachable in any application
``create_app`` builds. These tests drive the real ``create_app`` over a
temporary project and speak A2A to the app it returns, so the card, one
``message/send`` and one refused method are proven end to end rather than
against a hand-mounted ``FastAPI``.

The engine entry point is faked in-process: no provider SDK, no network, no
credential. The agent opts into anonymous callers so the assertions stay on the
wiring rather than on token minting, which
``tests/integration/http/fastapi/a2a/test_a2a.py`` already covers.
"""

from __future__ import annotations

from typing import Any

from fastapi.testclient import TestClient

from loom.ai.a2a.card import card_path
from loom.http.fastapi.app import create_app
from tests.helpers.agent_apps import A2AMessage
from tests.helpers.agent_entry_points import AiProjectWriter
from tests.helpers.ai import DEFAULT_OUTPUT

_AGENT = "published-agent"
_BASE_URL = "https://agents.example.com"
_A2A_PATH = f"/a2a/{_AGENT}"

_AGENT_SPEC: dict[str, Any] = {
    "spec_version": 1,
    "name": _AGENT,
    "description": "Answers plain product questions and returns a short summary.",
    "instructions": "Answer the user question using only the conversation.",
    "output": {
        "kind": "json_schema",
        "schema": {
            "type": "object",
            "additionalProperties": False,
            "required": ["answer"],
            "properties": {"answer": {"type": "string", "description": "Short answer."}},
        },
    },
}


_PUBLISHED: dict[str, Any] = {
    "a2a": {"base_url": _BASE_URL, "expose": [_AGENT]},
    "endpoints": {_AGENT: {"enabled": True, "auth": "identity", "allow_anonymous": True}},
}
"""Anonymity is a double opt-in: the HTTP stanza must itself be in force before
its ``allow_anonymous`` reaches the A2A surface."""


class TestA2ASurfaceMounted:
    """``create_app`` serves the card and the JSON-RPC endpoint of every exposure."""

    def test_serves_the_published_agents_card(self, ai_project: AiProjectWriter) -> None:
        """The card is reachable, anonymous, and advertises the configured base URL."""
        config_path = ai_project({_AGENT: _AGENT_SPEC}, **_PUBLISHED)

        with TestClient(create_app(config_path)) as client:
            response = client.get(card_path(_AGENT))

        assert response.status_code == 200
        assert response.json()["url"] == f"{_BASE_URL}/a2a/{_AGENT}"

    def test_responds_a_completed_task_to_message_send(self, ai_project: AiProjectWriter) -> None:
        """One ``message/send`` runs the agent and answers its terminal task."""
        config_path = ai_project({_AGENT: _AGENT_SPEC}, **_PUBLISHED)

        with TestClient(create_app(config_path)) as client:
            body = client.post(_A2A_PATH, json=A2AMessage("message/send").body()).json()

        task = body["result"]
        assert task["status"]["state"] == "completed"
        assert task["artifacts"][0]["parts"][0]["data"] == dict(DEFAULT_OUTPUT)

    def test_responds_a_json_rpc_error_to_an_unsupported_method(
        self, ai_project: AiProjectWriter
    ) -> None:
        """An advertised-absent method answers ``-32004``, never an HTTP 500."""
        config_path = ai_project({_AGENT: _AGENT_SPEC}, **_PUBLISHED)

        with TestClient(create_app(config_path)) as client:
            body = client.post(_A2A_PATH, json=A2AMessage("tasks/get").body()).json()

        assert body["error"]["code"] == -32004


class TestNoA2ASection:
    """No ``ai.a2a`` section publishes nothing at all (FR-041)."""

    def test_serves_no_card_when_there_is_no_a2a_section(self, ai_project: AiProjectWriter) -> None:
        """The agent still has its HTTP surface; the A2A one is simply absent."""
        config_path = ai_project({_AGENT: _AGENT_SPEC}, endpoints=_PUBLISHED["endpoints"])

        with TestClient(create_app(config_path)) as client:
            assert client.get(card_path(_AGENT)).status_code == 404
            assert client.post(_A2A_PATH, json={}).status_code == 404
