"""``AgentSetup``: the .mcp.json entry, the AGENTS.md block and the skill of a project."""

from __future__ import annotations

import errno
import json
import os
import stat
from collections.abc import Callable
from pathlib import Path

import pytest

from loom_devtools.agent_setup import AgentSetup, AgentSetupError, WrittenFile

SKILL_SOURCE = Path(__file__).resolve().parents[1] / "src" / "loom_devtools" / "skill"
BLOCK = "Use the loom-devtools MCP server.\n"
SKILL = b"---\nname: loom-kernel\n---\n"
AGENTS_BLOCK = (
    "<!-- loom-devtools:start -->\nUse the loom-devtools MCP server.\n<!-- loom-devtools:end -->\n"
)
LOOM_SERVER = {"command": "uv", "args": ["run", "loom", "devtools", "mcp"]}


@pytest.fixture
def setup(tmp_path: Path) -> AgentSetup:
    return AgentSetup(tmp_path, agents_block=BLOCK, skill=SKILL)


def _files(root: Path) -> dict[str, bytes]:
    return {
        path.relative_to(root).as_posix(): path.read_bytes()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


class TestFromPackage:
    def test_reads_the_packaged_block_and_skill(self, tmp_path: Path) -> None:
        setup = AgentSetup.from_package(tmp_path)

        assert (setup.agents_block, setup.skill) == (
            (SKILL_SOURCE / "agents_block.md").read_text(encoding="utf-8"),
            (SKILL_SOURCE / "SKILL.md").read_bytes(),
        )


class TestPreview:
    def test_shows_the_entry_the_block_and_the_skill_destination(
        self, setup: AgentSetup, tmp_path: Path
    ) -> None:
        preview = setup.preview(with_skill=True)

        assert preview == (
            f"{tmp_path / '.mcp.json'}, entry mcpServers.loom:\n"
            f"{json.dumps(LOOM_SERVER, indent=2)}\n"
            "\n"
            f"{tmp_path / 'AGENTS.md'}, block:\n"
            f"{AGENTS_BLOCK}"
            "\n"
            f"{tmp_path / '.claude/skills/loom-kernel/SKILL.md'}, the loom-kernel skill\n"
        )

    def test_leaves_out_the_skill_unless_asked(self, setup: AgentSetup) -> None:
        assert "SKILL.md" not in setup.preview(with_skill=False)


class TestWriteMcpJson:
    def test_creates_the_file_with_the_loom_entry(self, setup: AgentSetup, tmp_path: Path) -> None:
        setup.write(with_skill=False)

        assert (tmp_path / ".mcp.json").read_text(encoding="utf-8") == (
            json.dumps({"mcpServers": {"loom": LOOM_SERVER}}, indent=2) + "\n"
        )

    def test_keeps_the_other_servers_and_keys_in_their_order(
        self, setup: AgentSetup, tmp_path: Path
    ) -> None:
        mcp_json = tmp_path / ".mcp.json"
        mcp_json.write_text(
            '{"mcpServers": {"other": {"command": "café"}, "loom": {"command": "old"}},'
            ' "extra": [1]}',
            encoding="utf-8",
        )

        setup.write(with_skill=False)

        assert mcp_json.read_text(encoding="utf-8") == (
            "{\n"
            '  "mcpServers": {\n'
            '    "other": {\n'
            '      "command": "café"\n'
            "    },\n"
            '    "loom": {\n'
            '      "command": "uv",\n'
            '      "args": [\n'
            '        "run",\n'
            '        "loom",\n'
            '        "devtools",\n'
            '        "mcp"\n'
            "      ]\n"
            "    }\n"
            "  },\n"
            '  "extra": [\n'
            "    1\n"
            "  ]\n"
            "}\n"
        )

    def test_keeps_a_finite_number(self, setup: AgentSetup, tmp_path: Path) -> None:
        mcp_json = tmp_path / ".mcp.json"
        mcp_json.write_text('{"timeout": 2.5}', encoding="utf-8")

        setup.write(with_skill=False)

        assert json.loads(mcp_json.read_text(encoding="utf-8"))["timeout"] == 2.5

    @pytest.mark.parametrize(
        ("content", "reason"),
        [
            ("{not json", "is not valid JSON"),
            ("[]", "is not a JSON object"),
            ('{"mcpServers": []}', "mcpServers is not a JSON object"),
            ('{"timeout": 1e400}', "1e400 is not a finite number"),
            ('{"timeout": NaN}', "NaN is not a finite number"),
        ],
        ids=["invalid", "not-an-object", "servers-not-an-object", "overflow", "nan"],
    )
    def test_refuses_a_file_it_cannot_update_and_writes_nothing(
        self, setup: AgentSetup, tmp_path: Path, content: str, reason: str
    ) -> None:
        (tmp_path / ".mcp.json").write_text(content, encoding="utf-8")
        before = _files(tmp_path)

        with pytest.raises(AgentSetupError, match=reason):
            setup.write(with_skill=True)

        assert _files(tmp_path) == before

    def test_keeps_the_mode_of_an_existing_file(self, setup: AgentSetup, tmp_path: Path) -> None:
        mcp_json = tmp_path / ".mcp.json"
        mcp_json.write_text("{}", encoding="utf-8")
        mcp_json.chmod(0o640)

        setup.write(with_skill=False)

        assert stat.S_IMODE(mcp_json.stat().st_mode) == 0o640

    def test_gives_a_new_file_the_mode_of_any_new_file(
        self, setup: AgentSetup, tmp_path: Path
    ) -> None:
        umask = os.umask(0)
        os.umask(umask)

        setup.write(with_skill=False)

        assert stat.S_IMODE((tmp_path / ".mcp.json").stat().st_mode) == 0o666 & ~umask


class TestWriteUnreadableFile:
    @pytest.mark.parametrize("name", [".mcp.json", "AGENTS.md"])
    def test_refuses_a_file_that_is_not_utf8_and_writes_nothing(
        self, setup: AgentSetup, tmp_path: Path, name: str
    ) -> None:
        (tmp_path / name).write_bytes(b"\xff")
        before = _files(tmp_path)

        with pytest.raises(AgentSetupError, match="is not UTF-8"):
            setup.write(with_skill=True)

        assert _files(tmp_path) == before


class TestWriteUnusableFile:
    def test_refuses_a_directory_in_place_of_a_file_and_writes_nothing(
        self, setup: AgentSetup, tmp_path: Path
    ) -> None:
        (tmp_path / ".mcp.json").mkdir()

        with pytest.raises(AgentSetupError, match=rf"^{tmp_path / '.mcp.json'}: Is a directory"):
            setup.write(with_skill=True)

        assert _files(tmp_path) == {}


def _fail_on_call(number: int, real: Callable[[str, str], None]) -> Callable[[str, str], None]:
    calls = iter(range(1, 100))

    def replace(source: str, destination: str) -> None:
        if next(calls) == number:
            raise OSError(errno.EIO, "Input/output error")
        real(source, destination)

    return replace


class TestWriteInterrupted:
    """An input/output error half way leaves no temporary file and names what was written."""

    def test_a_failed_first_replace_leaves_every_file_as_it_was(
        self, setup: AgentSetup, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        (tmp_path / ".mcp.json").write_text("{}", encoding="utf-8")
        before = _files(tmp_path)
        monkeypatch.setattr(os, "replace", _fail_on_call(1, os.replace))

        with pytest.raises(AgentSetupError) as raised:
            setup.write(with_skill=True)

        assert (str(raised.value), _files(tmp_path)) == (
            f"{tmp_path / '.mcp.json'}: Input/output error",
            before,
        )

    def test_a_failed_second_replace_names_the_file_already_written(
        self, setup: AgentSetup, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(os, "replace", _fail_on_call(2, os.replace))

        with pytest.raises(AgentSetupError) as raised:
            setup.write(with_skill=True)

        assert (str(raised.value), sorted(_files(tmp_path))) == (
            f"{tmp_path / 'AGENTS.md'}: Input/output error"
            f" (already written: {tmp_path / '.mcp.json'})",
            [".mcp.json"],
        )

    def test_a_failed_write_leaves_no_temporary_file(
        self, setup: AgentSetup, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def full_disk(fd: int, *args: object, **kwargs: object) -> object:
            os.close(fd)
            raise OSError(errno.ENOSPC, "No space left on device")

        monkeypatch.setattr(os, "fdopen", full_disk)

        with pytest.raises(AgentSetupError, match="No space left on device"):
            setup.write(with_skill=True)

        assert list(tmp_path.iterdir()) == []


class TestWriteAgentsMd:
    def test_creates_the_file_with_the_block(self, setup: AgentSetup, tmp_path: Path) -> None:
        setup.write(with_skill=False)

        assert (tmp_path / "AGENTS.md").read_text(encoding="utf-8") == AGENTS_BLOCK

    @pytest.mark.parametrize(
        ("existing", "expected"),
        [
            (b"# Rules\n", b"# Rules\n\n" + AGENTS_BLOCK.encode()),
            (b"# Rules", b"# Rules\n\n" + AGENTS_BLOCK.encode()),
            (b"", AGENTS_BLOCK.encode()),
            (
                b"Ours sits in <!-- loom-devtools:start -->.\nKeep this.\n"
                b"It ends at <!-- loom-devtools:end -->.\n",
                b"Ours sits in <!-- loom-devtools:start -->.\nKeep this.\n"
                b"It ends at <!-- loom-devtools:end -->.\n\n" + AGENTS_BLOCK.encode(),
            ),
        ],
        ids=["trailing-newline", "no-trailing-newline", "empty", "markers-quoted-in-a-line"],
    )
    def test_appends_the_block_after_a_blank_line(
        self, setup: AgentSetup, tmp_path: Path, existing: bytes, expected: bytes
    ) -> None:
        agents_md = tmp_path / "AGENTS.md"
        agents_md.write_bytes(existing)

        setup.write(with_skill=False)

        assert agents_md.read_bytes() == expected

    def test_replaces_only_the_block_and_keeps_the_rest_byte_for_byte(
        self, setup: AgentSetup, tmp_path: Path
    ) -> None:
        agents_md = tmp_path / "AGENTS.md"
        agents_md.write_bytes(
            b"# Rules\nKeep this.\n<!-- loom-devtools:start -->\nold\n"
            b"<!-- loom-devtools:end -->\nAnd this, without a newline"
        )

        setup.write(with_skill=False)

        assert agents_md.read_bytes() == (
            b"# Rules\nKeep this.\n"
            + AGENTS_BLOCK.rstrip("\n").encode()
            + b"\nAnd this, without a newline"
        )

    @pytest.mark.parametrize(
        "existing",
        [
            b"# Rules\r\nKeep this.\r\n",
            b"# Rules\r\n<!-- loom-devtools:start -->\nold\n<!-- loom-devtools:end -->\r\n",
        ],
        ids=["appended", "replaced"],
    )
    def test_writes_the_block_with_the_line_ending_the_file_uses_and_keeps_it(
        self, setup: AgentSetup, tmp_path: Path, existing: bytes
    ) -> None:
        agents_md = tmp_path / "AGENTS.md"
        agents_md.write_bytes(existing)
        setup.write(with_skill=False)
        first = agents_md.read_bytes()

        setup.write(with_skill=False)

        assert (agents_md.read_bytes(), first.count(b"\n"), first.count(b"\r\n")) == (
            first,
            first.count(b"\r\n"),
            first.count(b"\r\n"),
        )

    @pytest.mark.parametrize(
        "content",
        [
            "<!-- loom-devtools:start -->\nno end\n",
            "<!-- loom-devtools:end -->\n<!-- loom-devtools:start -->\n",
            AGENTS_BLOCK + AGENTS_BLOCK,
        ],
        ids=["start-without-end", "end-before-start", "two-blocks"],
    )
    def test_refuses_markers_it_cannot_pair_and_writes_nothing(
        self, setup: AgentSetup, tmp_path: Path, content: str
    ) -> None:
        (tmp_path / "AGENTS.md").write_text(content, encoding="utf-8")
        before = _files(tmp_path)

        with pytest.raises(AgentSetupError, match="one <!-- loom-devtools:start --> line"):
            setup.write(with_skill=True)

        assert _files(tmp_path) == before


class TestWriteSkill:
    def test_copies_the_skill_only_when_asked(self, setup: AgentSetup, tmp_path: Path) -> None:
        setup.write(with_skill=False)
        without = (tmp_path / ".claude").exists()

        setup.write(with_skill=True)

        assert (without, (tmp_path / ".claude/skills/loom-kernel/SKILL.md").read_bytes()) == (
            False,
            SKILL,
        )

    def test_overwrites_only_its_own_file(self, setup: AgentSetup, tmp_path: Path) -> None:
        skills = tmp_path / ".claude/skills"
        (skills / "loom-kernel").mkdir(parents=True)
        (skills / "loom-kernel/SKILL.md").write_text("old", encoding="utf-8")
        (skills / "loom-kernel/notes.md").write_text("mine", encoding="utf-8")
        (skills / "other").mkdir()
        (skills / "other/SKILL.md").write_text("theirs", encoding="utf-8")

        setup.write(with_skill=True)

        assert _files(skills) == {
            "loom-kernel/SKILL.md": SKILL,
            "loom-kernel/notes.md": b"mine",
            "other/SKILL.md": b"theirs",
        }


class TestWriteThroughSymlinks:
    def test_writes_the_target_and_keeps_the_link(self, setup: AgentSetup, tmp_path: Path) -> None:
        (tmp_path / "CLAUDE.md").write_text("# Rules\n", encoding="utf-8")
        (tmp_path / "AGENTS.md").symlink_to("CLAUDE.md")

        setup.write(with_skill=False)

        assert (
            (tmp_path / "AGENTS.md").readlink(),
            (tmp_path / "CLAUDE.md").read_text(encoding="utf-8"),
        ) == (Path("CLAUDE.md"), "# Rules\n\n" + AGENTS_BLOCK)

    def test_reports_the_target_it_wrote(self, setup: AgentSetup, tmp_path: Path) -> None:
        (tmp_path / "config").mkdir()
        (tmp_path / "config/mcp.json").write_text("{}", encoding="utf-8")
        (tmp_path / ".mcp.json").symlink_to("config/mcp.json")

        written = setup.write(with_skill=False)

        assert written[0] == WrittenFile(tmp_path / ".mcp.json", tmp_path / "config/mcp.json")

    def test_the_preview_shows_the_target_of_a_link(
        self, setup: AgentSetup, tmp_path: Path
    ) -> None:
        (tmp_path / "CLAUDE.md").write_text("", encoding="utf-8")
        (tmp_path / "AGENTS.md").symlink_to("CLAUDE.md")

        preview = setup.preview(with_skill=False)

        assert f"{tmp_path / 'AGENTS.md'} -> {tmp_path / 'CLAUDE.md'}, block:\n" in preview

    def test_a_second_run_leaves_the_link_and_its_target_identical(
        self, setup: AgentSetup, tmp_path: Path
    ) -> None:
        (tmp_path / "CLAUDE.md").write_text("# Rules\n", encoding="utf-8")
        (tmp_path / "AGENTS.md").symlink_to("CLAUDE.md")
        setup.write(with_skill=True)
        first = (_files(tmp_path), (tmp_path / "AGENTS.md").readlink())

        setup.write(with_skill=True)

        assert (_files(tmp_path), (tmp_path / "AGENTS.md").readlink()) == first

    def test_refuses_a_link_loop_and_writes_nothing(
        self, setup: AgentSetup, tmp_path: Path
    ) -> None:
        (tmp_path / "AGENTS.md").symlink_to("AGENTS.md")

        with pytest.raises(AgentSetupError, match="points to a file that does not exist"):
            setup.write(with_skill=True)

        assert sorted(path.name for path in tmp_path.iterdir()) == ["AGENTS.md"]

    def test_refuses_a_dangling_link_and_writes_nothing(
        self, setup: AgentSetup, tmp_path: Path
    ) -> None:
        (tmp_path / "AGENTS.md").symlink_to("missing.md")

        with pytest.raises(AgentSetupError, match="points to a file that does not exist"):
            setup.write(with_skill=True)

        assert sorted(path.name for path in tmp_path.iterdir()) == ["AGENTS.md"]


def _tree(root: Path) -> dict[str, str | bytes]:
    """Every file and link under *root*, without following links: a link maps to its target."""
    tree: dict[str, str | bytes] = {}
    for directory, names, file_names in os.walk(root):
        for name in [*names, *file_names]:
            path = Path(directory) / name
            key = path.relative_to(root).as_posix()
            if path.is_symlink():
                tree[key] = str(path.readlink())
            elif path.is_file():
                tree[key] = path.read_bytes()
    return tree


class TestWriteOutsideTheProject:
    """A link that leads out of the project is refused before anything is written."""

    @pytest.fixture
    def home(self, tmp_path: Path) -> Path:
        home = tmp_path / "home"
        (home / ".claude/skills").mkdir(parents=True)
        (home / ".claude/CLAUDE.md").write_text("# Mine\n", encoding="utf-8")
        (home / ".bashrc").write_text("export A=1\n", encoding="utf-8")
        (home / "project").mkdir()
        return home

    @pytest.fixture
    def project(self, home: Path) -> AgentSetup:
        return AgentSetup(home / "project", agents_block=BLOCK, skill=SKILL)

    @pytest.mark.parametrize(
        ("link", "points_to"),
        [
            (".claude", "{home}/.claude"),
            (".claude/skills", "{home}/.claude/skills"),
            (".claude/skills/loom-kernel/SKILL.md", "../../../../.bashrc"),
            ("AGENTS.md", "{home}/.claude/CLAUDE.md"),
            (".mcp.json", "../.bashrc"),
        ],
        ids=["claude-dir", "parent-dir", "skill-to-bashrc", "agents-to-home", "mcp-json"],
    )
    def test_refuses_it_and_leaves_every_file_as_it_was(
        self, project: AgentSetup, home: Path, link: str, points_to: str
    ) -> None:
        path = project.project_dir / link
        path.parent.mkdir(parents=True, exist_ok=True)
        path.symlink_to(points_to.format(home=home))
        before = _tree(home)

        with pytest.raises(AgentSetupError, match="outside the project"):
            project.write(with_skill=True)

        assert _tree(home) == before

    def test_the_preview_refuses_it_too(self, project: AgentSetup, home: Path) -> None:
        (project.project_dir / "AGENTS.md").symlink_to(home / ".claude/CLAUDE.md")

        with pytest.raises(AgentSetupError, match="outside the project"):
            project.preview(with_skill=False)


class TestWrittenFile:
    def test_is_a_link_when_its_target_is_another_file(self, tmp_path: Path) -> None:
        assert [
            WrittenFile(tmp_path / "a", tmp_path / "a").is_link,
            WrittenFile(tmp_path / "a", tmp_path / "b").is_link,
        ] == [False, True]


class TestWrite:
    def test_returns_each_file_it_wrote_with_its_target(
        self, setup: AgentSetup, tmp_path: Path
    ) -> None:
        written = setup.write(with_skill=True)

        assert written == tuple(
            WrittenFile(path, path)
            for path in (
                tmp_path / ".mcp.json",
                tmp_path / "AGENTS.md",
                tmp_path / ".claude/skills/loom-kernel/SKILL.md",
            )
        )

    def test_a_second_run_leaves_every_file_identical(
        self, setup: AgentSetup, tmp_path: Path
    ) -> None:
        (tmp_path / ".mcp.json").write_text('{"mcpServers": {"other": {}}}\n', encoding="utf-8")
        (tmp_path / "AGENTS.md").write_text("# Rules\n", encoding="utf-8")
        setup.write(with_skill=True)
        first = _files(tmp_path)

        setup.write(with_skill=True)

        assert _files(tmp_path) == first

    def test_leaves_no_temporary_file(self, setup: AgentSetup, tmp_path: Path) -> None:
        setup.write(with_skill=True)

        assert sorted(_files(tmp_path)) == [
            ".claude/skills/loom-kernel/SKILL.md",
            ".mcp.json",
            "AGENTS.md",
        ]
