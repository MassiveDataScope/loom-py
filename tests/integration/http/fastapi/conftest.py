"""Fixtures of the FastAPI agent and A2A surface tests: the conversation doubles."""

from __future__ import annotations

import pytest

from loom.core.di import LoomContainer
from tests.helpers.agents import ConversationRecorder, LoadHistory, RecordingDepsFactory, RecordTurn


@pytest.fixture
def conversation_recorder(container: LoomContainer) -> ConversationRecorder:
    """Recorder the hook and loader use cases resolve from the container."""
    recorder = ConversationRecorder()
    container.register_instance(ConversationRecorder, recorder)
    return recorder


@pytest.fixture
def conversation_deps(container: LoomContainer) -> RecordingDepsFactory:
    """Deps factory serving the hook and the loader through a real executor."""
    return RecordingDepsFactory((RecordTurn, LoadHistory)).registered_in(container)
