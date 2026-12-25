"""The contract of the MCP tools: their names and their input and output JSON schemas.

The literal below is the contract published since loom-devtools 12.0.0. A
change that fails this test is a breaking change for every agent using the
tools: it needs a new major version, not an edit of the literal.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from mcp import Client

from loom_devtools.index.reader import DevtoolsIndex
from loom_devtools.server import build_server
from tests.tool_builders import devtools_tools, small_index

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


class TestToolContract:
    async def test_the_tools_keep_their_names_and_schemas(self, tmp_path: Path) -> None:
        index = DevtoolsIndex.open(small_index().write(tmp_path / "index.db"))

        async with Client(build_server(devtools_tools(index, tmp_path))) as client:
            tools = (await client.list_tools()).tools

        assert {
            tool.name: {"input": tool.input_schema, "output": tool.output_schema} for tool in tools
        } == TOOL_CONTRACT


TOOL_CONTRACT: dict[str, Any] = {
    "info": {
        "input": {"type": "object", "properties": {}, "title": "infoArguments"},
        "output": {
            "description": "The loom-kernel installation and the index the tools answer from.",
            "properties": {
                "loom_version": {"title": "Loom Version", "type": "string"},
                "devtools_version": {"title": "Devtools Version", "type": "string"},
                "index_loom_version": {"title": "Index Loom Version", "type": "string"},
                "version_mismatch": {"title": "Version Mismatch", "type": "boolean"},
                "python_version": {"title": "Python Version", "type": "string"},
                "installed_extras": {
                    "items": {"type": "string"},
                    "title": "Installed Extras",
                    "type": "array",
                },
                "missing_extras": {
                    "items": {"type": "string"},
                    "title": "Missing Extras",
                    "type": "array",
                },
                "has_fts5": {"title": "Has Fts5", "type": "boolean"},
            },
            "required": [
                "loom_version",
                "devtools_version",
                "index_loom_version",
                "version_mismatch",
                "python_version",
                "installed_extras",
                "missing_extras",
                "has_fts5",
            ],
            "title": "InstallationInfo",
            "type": "object",
        },
    },
    "check": {
        "input": {
            "type": "object",
            "properties": {
                "config_paths": {
                    "anyOf": [{"items": {"type": "string"}, "type": "array"}, {"type": "null"}],
                    "default": None,
                    "description": "Config files or directories inside the project; none: default.",
                    "title": "Config Paths",
                },
                "env": {
                    "anyOf": [{"type": "string"}, {"type": "null"}],
                    "default": None,
                    "description": "Environment picking the overlay.",
                    "title": "Env",
                },
                "skip": {
                    "anyOf": [{"items": {"type": "string"}, "type": "array"}, {"type": "null"}],
                    "default": None,
                    "description": "Config paths whose checks to leave out.",
                    "title": "Skip",
                },
            },
            "title": "checkArguments",
        },
        "output": {
            "$defs": {
                "CheckFinding": {
                    "description": "A finding of a deploy check.",
                    "properties": {
                        "id": {"title": "Id", "type": "string"},
                        "level": {"enum": ["error", "warning"], "title": "Level", "type": "string"},
                        "message": {"title": "Message", "type": "string"},
                        "hint": {"title": "Hint", "type": "string"},
                    },
                    "required": ["id", "level", "message", "hint"],
                    "title": "CheckFinding",
                    "type": "object",
                },
                "CheckReport": {
                    "description": "The JSON report of ``loom check --deploy``.",
                    "properties": {
                        "format_version": {"title": "Format Version", "type": "integer"},
                        "environment": {
                            "anyOf": [{"type": "string"}, {"type": "null"}],
                            "title": "Environment",
                        },
                        "checked": {
                            "items": {"type": "string"},
                            "title": "Checked",
                            "type": "array",
                        },
                        "skipped": {
                            "items": {"$ref": "#/$defs/CheckSkip"},
                            "title": "Skipped",
                            "type": "array",
                        },
                        "silenced": {
                            "items": {"type": "string"},
                            "title": "Silenced",
                            "type": "array",
                        },
                        "results": {
                            "items": {"$ref": "#/$defs/CheckFinding"},
                            "title": "Results",
                            "type": "array",
                        },
                        "jobs_without_service": {
                            "items": {"type": "string"},
                            "title": "Jobs Without Service",
                            "type": "array",
                        },
                        "errors": {"title": "Errors", "type": "integer"},
                        "warnings": {"title": "Warnings", "type": "integer"},
                        "config_error": {
                            "anyOf": [{"type": "string"}, {"type": "null"}],
                            "title": "Config Error",
                        },
                        "truncated": {"title": "Truncated", "type": "boolean"},
                    },
                    "required": [
                        "format_version",
                        "environment",
                        "checked",
                        "skipped",
                        "silenced",
                        "results",
                        "jobs_without_service",
                        "errors",
                        "warnings",
                        "config_error",
                        "truncated",
                    ],
                    "title": "CheckReport",
                    "type": "object",
                },
                "CheckSkip": {
                    "description": "A configuration path whose checks did not run, and why.",
                    "properties": {
                        "path": {"title": "Path", "type": "string"},
                        "reason": {"title": "Reason", "type": "string"},
                    },
                    "required": ["path", "reason"],
                    "title": "CheckSkip",
                    "type": "object",
                },
                "Failure": {
                    "description": "Why a tool has no answer, and what to do about it.",
                    "properties": {
                        "kind": {
                            "enum": [
                                "not_found",
                                "invalid_version",
                                "usage_error",
                                "unexpected_failure",
                                "timeout",
                            ],
                            "title": "Kind",
                            "type": "string",
                        },
                        "message": {"title": "Message", "type": "string"},
                    },
                    "required": ["kind", "message"],
                    "title": "Failure",
                    "type": "object",
                },
            },
            "description": "The report of the deploy checks, or why there is none.",
            "properties": {
                "report": {"anyOf": [{"$ref": "#/$defs/CheckReport"}, {"type": "null"}]},
                "error": {"anyOf": [{"$ref": "#/$defs/Failure"}, {"type": "null"}]},
            },
            "required": ["report", "error"],
            "title": "CheckOutcome",
            "type": "object",
        },
    },
    "explain_check": {
        "input": {
            "type": "object",
            "properties": {
                "check_id": {
                    "description": "A check id, e.g. loom.rest.E001.",
                    "title": "Check Id",
                    "type": "string",
                }
            },
            "required": ["check_id"],
            "title": "explain_checkArguments",
        },
        "output": {
            "$defs": {
                "CheckDescription": {
                    "description": "A deploy check of the catalogue.",
                    "properties": {
                        "id": {"title": "Id", "type": "string"},
                        "level": {"title": "Level", "type": "string"},
                        "area": {"title": "Area", "type": "string"},
                        "module": {"title": "Module", "type": "string"},
                        "summary": {
                            "anyOf": [{"type": "string"}, {"type": "null"}],
                            "title": "Summary",
                        },
                        "area_summary": {
                            "anyOf": [{"type": "string"}, {"type": "null"}],
                            "title": "Area Summary",
                        },
                        "docs": {
                            "anyOf": [{"$ref": "#/$defs/DocumentationSection"}, {"type": "null"}]
                        },
                    },
                    "required": [
                        "id",
                        "level",
                        "area",
                        "module",
                        "summary",
                        "area_summary",
                        "docs",
                    ],
                    "title": "CheckDescription",
                    "type": "object",
                },
                "DocumentationSection": {
                    "description": "A documentation section, whole, with links to the sections "
                    "right under it.",
                    "properties": {
                        "slug": {"title": "Slug", "type": "string"},
                        "page_title": {"title": "Page Title", "type": "string"},
                        "heading": {"title": "Heading", "type": "string"},
                        "body": {"title": "Body", "type": "string"},
                        "subsections": {
                            "items": {"$ref": "#/$defs/SectionLink"},
                            "title": "Subsections",
                            "type": "array",
                        },
                    },
                    "required": ["slug", "page_title", "heading", "body", "subsections"],
                    "title": "DocumentationSection",
                    "type": "object",
                },
                "Failure": {
                    "description": "Why a tool has no answer, and what to do about it.",
                    "properties": {
                        "kind": {
                            "enum": [
                                "not_found",
                                "invalid_version",
                                "usage_error",
                                "unexpected_failure",
                                "timeout",
                            ],
                            "title": "Kind",
                            "type": "string",
                        },
                        "message": {"title": "Message", "type": "string"},
                    },
                    "required": ["kind", "message"],
                    "title": "Failure",
                    "type": "object",
                },
                "SectionLink": {
                    "description": "A documentation section to read with ``docs_get``.",
                    "properties": {
                        "slug": {"title": "Slug", "type": "string"},
                        "heading": {"title": "Heading", "type": "string"},
                    },
                    "required": ["slug", "heading"],
                    "title": "SectionLink",
                    "type": "object",
                },
            },
            "description": "A deploy check, or not_found.",
            "properties": {
                "version_mismatch": {"title": "Version Mismatch", "type": "boolean"},
                "check": {"anyOf": [{"$ref": "#/$defs/CheckDescription"}, {"type": "null"}]},
                "error": {"anyOf": [{"$ref": "#/$defs/Failure"}, {"type": "null"}]},
            },
            "required": ["version_mismatch", "check", "error"],
            "title": "CheckExplanation",
            "type": "object",
        },
    },
    "docs_search": {
        "input": {
            "type": "object",
            "properties": {
                "query": {
                    "description": "Words to search for.",
                    "title": "Query",
                    "type": "string",
                },
                "limit": {
                    "default": 5,
                    "description": "Most matches.",
                    "maximum": 50,
                    "minimum": 1,
                    "title": "Limit",
                    "type": "integer",
                },
            },
            "required": ["query"],
            "title": "docs_searchArguments",
        },
        "output": {
            "$defs": {
                "DocumentationMatch": {
                    "description": "A documentation section a search found, with an excerpt around "
                    "the match.",
                    "properties": {
                        "slug": {"title": "Slug", "type": "string"},
                        "page_title": {"title": "Page Title", "type": "string"},
                        "heading": {"title": "Heading", "type": "string"},
                        "excerpt": {"title": "Excerpt", "type": "string"},
                    },
                    "required": ["slug", "page_title", "heading", "excerpt"],
                    "title": "DocumentationMatch",
                    "type": "object",
                }
            },
            "description": "Documentation sections matching a query, best first.",
            "properties": {
                "version_mismatch": {"title": "Version Mismatch", "type": "boolean"},
                "matches": {
                    "items": {"$ref": "#/$defs/DocumentationMatch"},
                    "title": "Matches",
                    "type": "array",
                },
            },
            "required": ["version_mismatch", "matches"],
            "title": "DocsSearchResult",
            "type": "object",
        },
    },
    "docs_get": {
        "input": {
            "type": "object",
            "properties": {
                "slug": {
                    "description": "A slug of docs_search, of guides or of subsections.",
                    "title": "Slug",
                    "type": "string",
                }
            },
            "required": ["slug"],
            "title": "docs_getArguments",
        },
        "output": {
            "$defs": {
                "DocumentationSection": {
                    "description": "A documentation section, whole, with links to the sections "
                    "right under it.",
                    "properties": {
                        "slug": {"title": "Slug", "type": "string"},
                        "page_title": {"title": "Page Title", "type": "string"},
                        "heading": {"title": "Heading", "type": "string"},
                        "body": {"title": "Body", "type": "string"},
                        "subsections": {
                            "items": {"$ref": "#/$defs/SectionLink"},
                            "title": "Subsections",
                            "type": "array",
                        },
                    },
                    "required": ["slug", "page_title", "heading", "body", "subsections"],
                    "title": "DocumentationSection",
                    "type": "object",
                },
                "Failure": {
                    "description": "Why a tool has no answer, and what to do about it.",
                    "properties": {
                        "kind": {
                            "enum": [
                                "not_found",
                                "invalid_version",
                                "usage_error",
                                "unexpected_failure",
                                "timeout",
                            ],
                            "title": "Kind",
                            "type": "string",
                        },
                        "message": {"title": "Message", "type": "string"},
                    },
                    "required": ["kind", "message"],
                    "title": "Failure",
                    "type": "object",
                },
                "SectionLink": {
                    "description": "A documentation section to read with ``docs_get``.",
                    "properties": {
                        "slug": {"title": "Slug", "type": "string"},
                        "heading": {"title": "Heading", "type": "string"},
                    },
                    "required": ["slug", "heading"],
                    "title": "SectionLink",
                    "type": "object",
                },
            },
            "description": "A documentation section, or not_found.",
            "properties": {
                "version_mismatch": {"title": "Version Mismatch", "type": "boolean"},
                "section": {"anyOf": [{"$ref": "#/$defs/DocumentationSection"}, {"type": "null"}]},
                "error": {"anyOf": [{"$ref": "#/$defs/Failure"}, {"type": "null"}]},
            },
            "required": ["version_mismatch", "section", "error"],
            "title": "DocsSectionResult",
            "type": "object",
        },
    },
    "upgrade_notes": {
        "input": {
            "type": "object",
            "properties": {
                "from_version": {
                    "description": "The version upgraded from, e.g. 11.1.0.",
                    "title": "From Version",
                    "type": "string",
                },
                "to_version": {
                    "anyOf": [{"type": "string"}, {"type": "null"}],
                    "default": None,
                    "description": "The version upgraded to; none: the indexed one.",
                    "title": "To Version",
                },
                "offset": {
                    "default": 0,
                    "description": "Changes to skip, from next_offset.",
                    "minimum": 0,
                    "title": "Offset",
                    "type": "integer",
                },
                "limit": {
                    "default": 20,
                    "description": "Most changes.",
                    "maximum": 50,
                    "minimum": 1,
                    "title": "Limit",
                    "type": "integer",
                },
            },
            "required": ["from_version"],
            "title": "upgrade_notesArguments",
        },
        "output": {
            "$defs": {
                "Failure": {
                    "description": "Why a tool has no answer, and what to do about it.",
                    "properties": {
                        "kind": {
                            "enum": [
                                "not_found",
                                "invalid_version",
                                "usage_error",
                                "unexpected_failure",
                                "timeout",
                            ],
                            "title": "Kind",
                            "type": "string",
                        },
                        "message": {"title": "Message", "type": "string"},
                    },
                    "required": ["kind", "message"],
                    "title": "Failure",
                    "type": "object",
                },
                "SectionLink": {
                    "description": "A documentation section to read with ``docs_get``.",
                    "properties": {
                        "slug": {"title": "Slug", "type": "string"},
                        "heading": {"title": "Heading", "type": "string"},
                    },
                    "required": ["slug", "heading"],
                    "title": "SectionLink",
                    "type": "object",
                },
                "UpgradeChange": {
                    "description": "A breaking change of one loom-kernel version.",
                    "properties": {
                        "version": {"title": "Version", "type": "string"},
                        "area": {"anyOf": [{"type": "string"}, {"type": "null"}], "title": "Area"},
                        "summary": {"title": "Summary", "type": "string"},
                    },
                    "required": ["version", "area", "summary"],
                    "title": "UpgradeChange",
                    "type": "object",
                },
            },
            "description": "One page of the breaking changes between two loom-kernel versions, "
            "oldest first.\n\n``guides`` are the migration guides of the "
            "upgrade, the same on every page.",
            "properties": {
                "version_mismatch": {"title": "Version Mismatch", "type": "boolean"},
                "from_version": {"title": "From Version", "type": "string"},
                "to_version": {"title": "To Version", "type": "string"},
                "guides": {
                    "items": {"$ref": "#/$defs/SectionLink"},
                    "title": "Guides",
                    "type": "array",
                },
                "changes": {
                    "items": {"$ref": "#/$defs/UpgradeChange"},
                    "title": "Changes",
                    "type": "array",
                },
                "total": {"title": "Total", "type": "integer"},
                "next_offset": {
                    "anyOf": [{"type": "integer"}, {"type": "null"}],
                    "title": "Next Offset",
                },
                "error": {"anyOf": [{"$ref": "#/$defs/Failure"}, {"type": "null"}]},
            },
            "required": [
                "version_mismatch",
                "from_version",
                "to_version",
                "guides",
                "changes",
                "total",
                "next_offset",
                "error",
            ],
            "title": "UpgradeNotes",
            "type": "object",
        },
    },
    "api_search": {
        "input": {
            "type": "object",
            "properties": {
                "query": {
                    "description": "A symbol name or words of its docstring.",
                    "title": "Query",
                    "type": "string",
                },
                "limit": {
                    "default": 10,
                    "description": "Most matches.",
                    "maximum": 50,
                    "minimum": 1,
                    "title": "Limit",
                    "type": "integer",
                },
            },
            "required": ["query"],
            "title": "api_searchArguments",
        },
        "output": {
            "$defs": {
                "ApiMatch": {
                    "description": "A public symbol a search found.",
                    "properties": {
                        "name": {"title": "Name", "type": "string"},
                        "kind": {"title": "Kind", "type": "string"},
                        "module": {"title": "Module", "type": "string"},
                        "signature": {"title": "Signature", "type": "string"},
                        "summary": {
                            "anyOf": [{"type": "string"}, {"type": "null"}],
                            "title": "Summary",
                        },
                        "requires_extra": {
                            "anyOf": [{"type": "string"}, {"type": "null"}],
                            "title": "Requires Extra",
                        },
                    },
                    "required": [
                        "name",
                        "kind",
                        "module",
                        "signature",
                        "summary",
                        "requires_extra",
                    ],
                    "title": "ApiMatch",
                    "type": "object",
                }
            },
            "description": "Public symbols matching a query, best first.",
            "properties": {
                "version_mismatch": {"title": "Version Mismatch", "type": "boolean"},
                "matches": {
                    "items": {"$ref": "#/$defs/ApiMatch"},
                    "title": "Matches",
                    "type": "array",
                },
            },
            "required": ["version_mismatch", "matches"],
            "title": "ApiSearchResult",
            "type": "object",
        },
    },
    "api_get": {
        "input": {
            "type": "object",
            "properties": {
                "name": {
                    "description": "A public qualified name, e.g. loom.core.use_case.UseCase.",
                    "title": "Name",
                    "type": "string",
                }
            },
            "required": ["name"],
            "title": "api_getArguments",
        },
        "output": {
            "$defs": {
                "ApiRelations": {
                    "description": "The symbols at the other end of one kind of relation.",
                    "properties": {
                        "kind": {"title": "Kind", "type": "string"},
                        "names": {"items": {"type": "string"}, "title": "Names", "type": "array"},
                        "total": {"title": "Total", "type": "integer"},
                    },
                    "required": ["kind", "names", "total"],
                    "title": "ApiRelations",
                    "type": "object",
                },
                "ApiMember": {
                    "description": "A public member a class defines itself; read it whole with "
                    "``api_get``.",
                    "properties": {
                        "name": {"title": "Name", "type": "string"},
                        "signature": {"title": "Signature", "type": "string"},
                        "summary": {
                            "anyOf": [{"type": "string"}, {"type": "null"}],
                            "title": "Summary",
                        },
                    },
                    "required": ["name", "signature", "summary"],
                    "title": "ApiMember",
                    "type": "object",
                },
                "ApiSymbol": {
                    "description": "A public symbol, whole, with what it extends, instantiates and "
                    "calls and the reverse.\n\n``members`` are those the class defines itself; "
                    "the inherited ones are in what it extends.\nRelations are read from the "
                    "source without running it, so some may be missing.",
                    "properties": {
                        "name": {"title": "Name", "type": "string"},
                        "names": {"items": {"type": "string"}, "title": "Names", "type": "array"},
                        "defined_in": {"title": "Defined In", "type": "string"},
                        "kind": {"title": "Kind", "type": "string"},
                        "module": {"title": "Module", "type": "string"},
                        "signature": {"title": "Signature", "type": "string"},
                        "docstring": {
                            "anyOf": [{"type": "string"}, {"type": "null"}],
                            "title": "Docstring",
                        },
                        "requires_extra": {
                            "anyOf": [{"type": "string"}, {"type": "null"}],
                            "title": "Requires Extra",
                        },
                        "members": {
                            "items": {"$ref": "#/$defs/ApiMember"},
                            "title": "Members",
                            "type": "array",
                        },
                        "outgoing": {
                            "items": {"$ref": "#/$defs/ApiRelations"},
                            "title": "Outgoing",
                            "type": "array",
                        },
                        "incoming": {
                            "items": {"$ref": "#/$defs/ApiRelations"},
                            "title": "Incoming",
                            "type": "array",
                        },
                    },
                    "required": [
                        "name",
                        "names",
                        "defined_in",
                        "kind",
                        "module",
                        "signature",
                        "docstring",
                        "requires_extra",
                        "members",
                        "outgoing",
                        "incoming",
                    ],
                    "title": "ApiSymbol",
                    "type": "object",
                },
                "Failure": {
                    "description": "Why a tool has no answer, and what to do about it.",
                    "properties": {
                        "kind": {
                            "enum": [
                                "not_found",
                                "invalid_version",
                                "usage_error",
                                "unexpected_failure",
                                "timeout",
                            ],
                            "title": "Kind",
                            "type": "string",
                        },
                        "message": {"title": "Message", "type": "string"},
                    },
                    "required": ["kind", "message"],
                    "title": "Failure",
                    "type": "object",
                },
            },
            "description": "A public symbol, or not_found.",
            "properties": {
                "version_mismatch": {"title": "Version Mismatch", "type": "boolean"},
                "symbol": {"anyOf": [{"$ref": "#/$defs/ApiSymbol"}, {"type": "null"}]},
                "error": {"anyOf": [{"$ref": "#/$defs/Failure"}, {"type": "null"}]},
            },
            "required": ["version_mismatch", "symbol", "error"],
            "title": "ApiSymbolResult",
            "type": "object",
        },
    },
}
