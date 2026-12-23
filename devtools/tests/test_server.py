"""The MCP server: the eight tools through the real protocol, in memory and over stdio."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import jsonschema
import pytest
from mcp import Client, StdioServerParameters

from loom_devtools.index.reader import DevtoolsIndex
from loom_devtools.server import build_server
from tests.tool_builders import devtools_tools, small_index

pytestmark = pytest.mark.anyio

TOOL_NAMES = [
    "info",
    "check",
    "explain_check",
    "docs_search",
    "docs_get",
    "upgrade_notes",
    "api_search",
    "api_get",
]

CALLS: list[tuple[str, dict[str, Any]]] = [
    ("info", {}),
    ("check", {"config_paths": ["app.yaml"], "skip": ["app.rest"]}),
    ("check", {"config_paths": ["../elsewhere.yaml"]}),
    ("explain_check", {"check_id": "loom.rest.E001"}),
    ("explain_check", {"check_id": "loom.rest.E999"}),
    ("docs_search", {"query": "audiences"}),
    ("docs_get", {"slug": "migration/12.0.md#upgrade-to-120"}),
    ("docs_get", {"slug": "guides/rest.md#nothing"}),
    ("upgrade_notes", {"from_version": "11.1.0"}),
    ("upgrade_notes", {"from_version": "eleven"}),
    ("api_search", {"query": "IntoHistory"}),
    ("api_get", {"name": "loom.etl.IntoHistory"}),
    ("api_get", {"name": "loom.etl.Nothing"}),
]

_STDOUT_RECORDER = """\
import subprocess, sys
with open(sys.argv[1], "wb") as record:
    server = subprocess.Popen(
        [sys.executable, "-m", "loom.cli", "devtools", "mcp"], stdout=subprocess.PIPE
    )
    for line in server.stdout:
        record.write(line)
        sys.stdout.buffer.write(line)
        sys.stdout.buffer.flush()
    server.stdout.close()
    sys.exit(server.wait())
"""
"""Serves loom-devtools over stdio, writing a copy of everything it prints to argv[1]."""


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
def project(tmp_path: Path) -> Path:
    workdir = tmp_path / "project"
    workdir.mkdir()
    (workdir / "app.yaml").write_text("app:\n  name: demo\n", encoding="utf-8")
    return workdir


@pytest.fixture
def client(tmp_path: Path, project: Path) -> Client:
    index = DevtoolsIndex.open(small_index().write(tmp_path / "index.db"))
    return Client(build_server(devtools_tools(index, project)))


class TestInMemory:
    async def test_lists_the_eight_tools_each_with_an_output_schema(self, client: Client) -> None:
        async with client:
            tools = (await client.list_tools()).tools

        assert [tool.name for tool in tools] == TOOL_NAMES
        assert all(tool.output_schema for tool in tools)

    @pytest.mark.parametrize(("name", "arguments"), CALLS)
    async def test_a_call_returns_content_valid_against_its_schema(
        self, client: Client, name: str, arguments: dict[str, Any]
    ) -> None:
        async with client:
            schemas = {tool.name: tool.output_schema for tool in (await client.list_tools()).tools}
            result = await client.call_tool(name, arguments)

        assert not result.is_error, result.content
        assert result.structured_content is not None
        jsonschema.validate(result.structured_content, schemas[name])

    async def test_a_limit_out_of_range_is_refused_by_the_input_schema(
        self, client: Client
    ) -> None:
        async with client:
            result = await client.call_tool("api_search", {"query": "Target", "limit": 51})

        assert result.is_error


class TestStdio:
    async def test_a_client_lists_the_tools_and_calls_one_over_stdio(
        self, tmp_path: Path, project: Path
    ) -> None:
        record = tmp_path / "stdout.jsonl"
        server = StdioServerParameters(
            command=sys.executable, args=["-c", _STDOUT_RECORDER, str(record)], cwd=project
        )

        async with Client(server) as client:
            names = [tool.name for tool in (await client.list_tools()).tools]
            info = await client.call_tool("info", {})

        assert names == TOOL_NAMES
        assert info.structured_content is not None
        assert info.structured_content["index_loom_version"]
        lines = record.read_bytes().splitlines()
        assert lines
        assert all(json.loads(line)["jsonrpc"] == "2.0" for line in lines)
