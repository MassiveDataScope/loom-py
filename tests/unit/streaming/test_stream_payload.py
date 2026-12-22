"""StreamPayload is a native type alias."""

import typing

from loom.streaming.core import StreamPayload


def test_stream_payload_is_a_native_type_alias() -> None:
    assert type(StreamPayload) is typing.TypeAliasType
