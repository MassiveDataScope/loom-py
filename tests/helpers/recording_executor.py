"""The one double of `SyncExecutor`: it records each statement and answers scripted rows."""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from types import SimpleNamespace
from typing import Any


class RecordedRows:
    """The rows one statement answered."""

    def __init__(self, rows: Sequence[tuple[Any, ...]]) -> None:
        self._rows = rows

    def __iter__(self) -> Iterator[tuple[Any, ...]]:
        return iter(self._rows)

    def scalar(self) -> Any:
        return self._rows[0][0] if self._rows else None


class RecordingExecutor:
    """A Postgres connection that records `(statement text, parameters)` in order.

    `answers` maps a statement's text to what its successive executions answer:
    rows, or an exception to raise. A statement with no answer left answers no rows.
    `info` is the connection's info mapping, as DDL listeners read it.
    """

    def __init__(
        self,
        answers: Mapping[str, Sequence[Sequence[tuple[Any, ...]] | Exception]] | None = None,
        *,
        info: dict[str, Any] | None = None,
    ) -> None:
        self.calls: list[tuple[str, Any]] = []
        self.info = info or {}
        self.dialect = SimpleNamespace(name="postgresql")
        self._answers = {statement: list(queue) for statement, queue in (answers or {}).items()}

    @property
    def statements(self) -> list[str]:
        return [statement for statement, _ in self.calls]

    def execute(self, statement: Any, parameters: Any = None, /) -> RecordedRows:
        text = str(statement)
        self.calls.append((text, parameters))
        queue = self._answers.get(text, [])
        answer = queue.pop(0) if queue else ()
        if isinstance(answer, Exception):
            raise answer
        return RecordedRows(answer)
