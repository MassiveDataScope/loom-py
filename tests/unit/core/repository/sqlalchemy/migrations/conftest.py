from __future__ import annotations

import pytest


class StatementRecorder:
    """A connection that records each statement's text and answers every query with ``row``."""

    def __init__(self) -> None:
        self.statements: list[str] = []
        self.row: tuple[str, str] = ("owner", "app")
        self.invalidated = False

    def execute(self, statement: object, parameters: object = None) -> StatementRecorder:
        del parameters
        self.statements.append(str(statement))
        return self

    def one(self) -> tuple[str, str]:
        return self.row

    def rollback(self) -> None:
        pass

    def commit(self) -> None:
        pass


@pytest.fixture
def connection() -> StatementRecorder:
    return StatementRecorder()
