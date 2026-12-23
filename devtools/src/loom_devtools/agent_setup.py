"""What ``loom devtools install`` shows and writes in a project for its coding agents."""

from __future__ import annotations

import json
import math
import os
import re
import shutil
import tempfile
from dataclasses import dataclass
from importlib.resources import files
from pathlib import Path
from typing import Any, Final

BLOCK_START: Final = "<!-- loom-devtools:start -->"
BLOCK_END: Final = "<!-- loom-devtools:end -->"
_BLOCK_START_LINE: Final = re.compile(rf"^{re.escape(BLOCK_START)}(?=\r?$)", re.MULTILINE)
_BLOCK_END_LINE: Final = re.compile(rf"^{re.escape(BLOCK_END)}(?=\r?$)", re.MULTILINE)
"""The markers count only when alone on their line: elsewhere they are the project's text."""

LOOM_SERVER: Final = {"command": "uv", "args": ["run", "loom", "devtools", "mcp"]}


class AgentSetupError(Exception):
    """A file of the project that ``AgentSetup`` cannot read or write as it should."""


@dataclass(frozen=True, slots=True)
class WrittenFile:
    """A file ``AgentSetup.write`` wrote.

    Args:
        path: The file in the project.
        target: The file whose bytes changed: *path*, or the one the link at *path* points to.
    """

    path: Path
    target: Path

    @property
    def is_link(self) -> bool:
        return self.target != self.path


@dataclass(frozen=True, slots=True)
class AgentSetup:
    """The loom-devtools setup of one project: its .mcp.json, its AGENTS.md and the skill.

    Args:
        project_dir: Directory holding the project's .mcp.json and AGENTS.md.
        agents_block: Text that goes between the markers of AGENTS.md.
        skill: Bytes of the loom-kernel skill.
    """

    project_dir: Path
    agents_block: str
    skill: bytes

    @classmethod
    def from_package(cls, project_dir: Path) -> AgentSetup:
        """The setup with the block and the skill that ship in loom-devtools."""
        packaged = files("loom_devtools") / "skill"
        return cls(
            project_dir,
            agents_block=(packaged / "agents_block.md").read_text(encoding="utf-8"),
            skill=(packaged / "SKILL.md").read_bytes(),
        )

    @property
    def mcp_json(self) -> Path:
        return self.project_dir / ".mcp.json"

    @property
    def agents_md(self) -> Path:
        return self.project_dir / "AGENTS.md"

    @property
    def skill_file(self) -> Path:
        return self.project_dir / ".claude" / "skills" / "loom-kernel" / "SKILL.md"

    def preview(self, *, with_skill: bool) -> str:
        """What :meth:`write` writes, and where, without reading or writing any file.

        Raises:
            AgentSetupError: a file is a link to nothing or leads out of the project.
        """
        sections = [
            f"{self._file(self.mcp_json)}, entry mcpServers.loom:\n"
            f"{json.dumps(LOOM_SERVER, indent=2)}\n",
            f"{self._file(self.agents_md)}, block:\n{self._marked_block()}\n",
        ]
        if with_skill:
            sections.append(f"{self._file(self.skill_file)}, the loom-kernel skill\n")
        return "\n".join(sections)

    def write(self, *, with_skill: bool) -> tuple[WrittenFile, ...]:
        """Write the loom entry, the AGENTS.md block and, if asked, the skill.

        Everything else in .mcp.json and AGENTS.md stays; running it twice
        leaves the same bytes. A file that is a symbolic link, or sits in a
        linked directory, stays so: the file it leads to is written, as long
        as it is inside the project. Every file is read and checked before
        the first one is written. Each file is then replaced in one step,
        through a temporary file that never stays behind; an input/output
        error half way leaves the files written before it updated, and the
        error names them.

        Returns:
            The files written, in the order they were written.

        Raises:
            AgentSetupError: .mcp.json is not a JSON object with an object
                ``mcpServers``, AGENTS.md has markers that are not one pair,
                a file is not UTF-8, is a link to nothing or leads out of the
                project, or reading or writing a file failed.
        """
        mcp_json = self._file(self.mcp_json)
        agents_md = self._file(self.agents_md)
        planned = [
            (mcp_json, self._updated_mcp_json(mcp_json.read()).encode("utf-8")),
            (agents_md, self._updated_agents_md(agents_md.read()).encode("utf-8")),
        ]
        if with_skill:
            planned.append((self._file(self.skill_file), self.skill))
        written: list[WrittenFile] = []
        for file, content in planned:
            try:
                written.append(file.replace(content))
            except OSError as exc:
                already = f" (already written: {', '.join(str(w.path) for w in written)})"
                raise AgentSetupError(
                    f"{file.path}: {exc.strerror or exc}{already if written else ''}"
                ) from exc
        return tuple(written)

    def _file(self, path: Path) -> _ProjectFile:
        return _ProjectFile.at(path, self.project_dir)

    def _updated_mcp_json(self, text: str) -> str:
        config = _json_object(text or "{}", self.mcp_json)
        servers = config.setdefault("mcpServers", {})
        if not isinstance(servers, dict):
            raise AgentSetupError(f"{self.mcp_json}: mcpServers is not a JSON object")
        servers["loom"] = LOOM_SERVER
        return json.dumps(config, indent=2, ensure_ascii=False, allow_nan=False) + "\n"

    def _updated_agents_md(self, text: str) -> str:
        starts = list(_BLOCK_START_LINE.finditer(text))
        ends = list(_BLOCK_END_LINE.finditer(text))
        if not starts and not ends:
            return self._with_block_appended(text)
        if not (len(starts) == len(ends) == 1 and starts[0].start() < ends[0].start()):
            raise AgentSetupError(
                f"{self.agents_md} must hold one {BLOCK_START} line followed by one"
                f" {BLOCK_END} line"
            )
        before, after = text[: starts[0].start()], text[ends[0].end() :]
        return before + self._marked_block(_line_ending_of(before + after)) + after

    def _with_block_appended(self, text: str) -> str:
        newline = _line_ending_of(text)
        block = self._marked_block(newline) + newline
        if not text:
            return block
        separator = newline if text.endswith("\n") else newline * 2
        return text + separator + block

    def _marked_block(self, newline: str = "\n") -> str:
        return newline.join([BLOCK_START, *self.agents_block.rstrip().splitlines(), BLOCK_END])


@dataclass(frozen=True, slots=True)
class _ProjectFile:
    """A file of the project and the file it leads to, which is the one read and replaced."""

    path: Path
    target: Path

    @classmethod
    def at(cls, path: Path, project_dir: Path) -> _ProjectFile:
        """The file at *path*, in *project_dir*, following every link on the way.

        Its target is *path* itself when no link below *project_dir* leads
        elsewhere.

        Raises:
            AgentSetupError: *path* leads out of *project_dir*, or is a link
                to nothing or to itself.
        """
        root, target = Path(os.path.realpath(project_dir)), Path(os.path.realpath(path))
        if not target.is_relative_to(root):
            raise AgentSetupError(f"{path} leads to {target}, outside the project {root}")
        if path.is_symlink() and not path.exists():
            raise AgentSetupError(f"{path} points to a file that does not exist")
        unlinked = root / path.relative_to(project_dir)
        return cls(path, path if target == unlinked else target)

    def __str__(self) -> str:
        return str(self.path) if self.target == self.path else f"{self.path} -> {self.target}"

    def read(self) -> str:
        """The text of the file with its line endings as they are, or ``""`` when it is missing.

        Raises:
            AgentSetupError: the file is not UTF-8 or cannot be read.
        """
        try:
            return self.target.read_bytes().decode("utf-8")
        except FileNotFoundError:
            return ""
        except UnicodeDecodeError as exc:
            raise AgentSetupError(f"{self.path} is not UTF-8: {exc}") from exc
        except OSError as exc:
            raise AgentSetupError(f"{self.path}: {exc.strerror or exc}") from exc

    def replace(self, content: bytes) -> WrittenFile:
        """Write *content* to a temporary file next to the target, then move it over the target.

        The new file keeps the mode of the one it replaces, or takes the mode
        of any new file. The temporary file is removed on any failure.

        Raises:
            OSError: writing or moving the file failed.
        """
        self.target.parent.mkdir(parents=True, exist_ok=True)
        descriptor, name = tempfile.mkstemp(
            dir=self.target.parent, prefix=f".{self.target.name}.", suffix=".partial"
        )
        partial = Path(name)
        try:
            with os.fdopen(descriptor, "wb") as temporary:
                temporary.write(content)
            if self.target.exists():
                shutil.copymode(self.target, partial)
            else:
                partial.chmod(0o666 & ~_umask())
            os.replace(partial, self.target)
        except BaseException:
            partial.unlink(missing_ok=True)
            raise
        return WrittenFile(self.path, self.target)


def _json_object(text: str, path: Path) -> dict[str, Any]:
    try:
        parsed = json.loads(text, parse_float=_finite_number, parse_constant=_finite_number)
    except ValueError as exc:
        raise AgentSetupError(f"{path} is not valid JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise AgentSetupError(f"{path} is not a JSON object")
    return parsed


def _finite_number(text: str) -> float:
    number = float(text)
    if not math.isfinite(number):
        raise ValueError(f"{text} is not a finite number")
    return number


def _line_ending_of(text: str) -> str:
    """``"\\r\\n"`` when most lines of *text* end with it, ``"\\n"`` otherwise."""
    crlf = text.count("\r\n")
    return "\r\n" if crlf > text.count("\n") - crlf else "\n"


def _umask() -> int:
    mask = os.umask(0)
    os.umask(mask)
    return mask
