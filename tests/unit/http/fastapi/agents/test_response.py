"""The agent JSON response encodes exotic backend types like the SQL one."""

from __future__ import annotations

from decimal import Decimal
from ipaddress import IPv4Address, IPv6Address
from typing import Any

import pytest

from loom.http.fastapi.agents.response import AgentJSONResponse


class _ExoticPoint:
    def __str__(self) -> str:
        return "point(1,2)"


class TestAgentJSONResponseExoticValues:
    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            pytest.param(Decimal("123.45"), b'{"v":"123.45"}', id="decimal"),
            pytest.param(IPv4Address("10.0.0.1"), b'{"v":"10.0.0.1"}', id="ipv4"),
            pytest.param(IPv6Address("2001:db8::1"), b'{"v":"2001:db8::1"}', id="ipv6"),
            pytest.param(b"\x01\x02", b'{"v":"AQI="}', id="bytes-base64"),
            pytest.param(_ExoticPoint(), b'{"v":"point(1,2)"}', id="str-fallback"),
        ],
    )
    def test_body_encodes_the_value_as_text(self, value: Any, expected: bytes) -> None:
        """Each exotic value is written as the text the SQL surface writes."""
        assert AgentJSONResponse(content={"v": value}).body == expected
