"""Trace continuity on one worker, which Bytewax runs on the calling thread.

There the spans ``StreamingRunner.run`` holds open are current wherever the
dataflow opens one.
"""

from __future__ import annotations

import pytest

from tests.helpers.version_limited_extras import require_bytewax

require_bytewax()

from bytewax.testing import TestingSink, TestingSource  # noqa: E402

from loom.core.model import LoomStruct  # noqa: E402
from loom.streaming import (  # noqa: E402
    FromTopic,
    IntoTopic,
    Message,
    MessageMeta,
    Process,
    RecordStep,
    StreamFlow,
)
from loom.streaming.runtime import runner as runner_module  # noqa: E402
from tests.helpers.spans import SpanRecorder, build_recorder, hex_trace  # noqa: E402

pytestmark = pytest.mark.bytewax

_TRACES = ("a" * 31 + "1", "b" * 31 + "2")

_CONFIG: dict[str, object] = {
    "kafka": {
        "consumer": {
            "brokers": ["localhost:9092"],
            "group_id": "g",
            "delivery": "at_most_once",
            "topics": ["items"],
        },
        "producer": {"brokers": ["localhost:9092"], "topic": "items.out"},
    }
}


class _Item(LoomStruct):
    value: str


class _Upper(RecordStep[_Item, _Item]):
    def execute(self, message: Message[_Item], **kwargs: object) -> _Item:
        return _Item(value=message.payload.value.upper())


def _run(recorder: SpanRecorder, monkeypatch: pytest.MonkeyPatch) -> None:
    messages = [
        Message(payload=_Item(value="row"), meta=MessageMeta(message_id=trace, trace_id=trace))
        for trace in _TRACES
    ]
    monkeypatch.setattr(
        runner_module, "build_runtime_source", lambda *_args: TestingSource(messages)
    )
    monkeypatch.setattr(runner_module, "build_runtime_sink", lambda *_args: TestingSink([]))
    flow: StreamFlow[_Item, _Item] = StreamFlow(
        name="orders",
        source=FromTopic("items", payload=_Item),
        process=Process(_Upper()),
        output=IntoTopic("items.out", payload=_Item),
    )
    runner_module.StreamingRunner.from_dict(flow, _CONFIG, observability=recorder.runtime).run()


class TestRunnerTraceContinuity:
    def test_a_node_span_lands_in_its_messages_trace_not_in_the_flows(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        recorder = build_recorder()

        _run(recorder, monkeypatch)

        node_spans = [span for span in recorder.spans() if span.name.startswith("node:")]
        assert [hex_trace(span) for span in node_spans] == list(_TRACES)
        assert [span.parent for span in node_spans] == [None, None]
        flow_trace = recorder.trace_of("flow:orders")
        assert flow_trace not in _TRACES
        assert flow_trace == recorder.trace_of("poll_cycle:orders")
