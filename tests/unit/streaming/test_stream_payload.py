"""StreamPayload is a native type alias."""

import typing

from loom.streaming.core import StreamPayload


class TestStreamPayload:
    def test_is_a_native_type_alias(self) -> None:
        assert type(StreamPayload) is typing.TypeAliasType
