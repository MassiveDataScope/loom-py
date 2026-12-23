"""A FromConfig value never leaves the step: no log, repr, plan, event or error carries it."""

from __future__ import annotations

import logging
import traceback
from datetime import date
from typing import Any, Literal

import msgspec
import pytest

from loom.core.config import ConfigContext
from loom.core.observability.observability import Observability
from loom.etl.compiler import ConfigValueError, ETLCompilationError, ETLCompiler
from loom.etl.declarative.source import FromConfig
from loom.etl.declarative.target import IntoTable
from loom.etl.executor import ETLExecutor
from loom.etl.pipeline import ETLPipeline, ETLProcess, ETLStep
from loom.etl.runner import ETLRunner
from loom.etl.testing import InMemorySourceReader, InMemoryTargetWriter, RecordingRunObserver
from tests.unit.etl.doubles import RunDateIgnoredParams

SECRET = "s3cr3t-respondio-token-value"


class TokenStep(ETLStep[RunDateIgnoredParams]):
    api_token = FromConfig("respondio.api_token")
    target = IntoTable("raw.token").replace()

    def execute(self, params: RunDateIgnoredParams, *, api_token: str) -> Any:  # type: ignore[override]
        return {"token_length": len(api_token)}


class ModeStep(ETLStep[RunDateIgnoredParams]):
    # msgspec names the rejected value for a Literal: the case most likely to leak.
    mode = FromConfig("respondio.api_token", value_type=Literal["read", "write"])
    target = IntoTable("raw.mode").replace()

    def execute(self, params: RunDateIgnoredParams, *, mode: str) -> Any:  # type: ignore[override]
        return mode


class _HookSettings(msgspec.Struct):
    api_token: str

    def __post_init__(self) -> None:
        raise RuntimeError(f"rejected {self.api_token}")


class HookStep(ETLStep[RunDateIgnoredParams]):
    settings = FromConfig("respondio", value_type=_HookSettings)
    target = IntoTable("raw.hook").replace()

    def execute(self, params: RunDateIgnoredParams, *, settings: _HookSettings) -> Any:  # type: ignore[override]
        return settings


class _Proc(ETLProcess[RunDateIgnoredParams]):
    steps = [TokenStep]


class _Pipeline(ETLPipeline[RunDateIgnoredParams]):
    processes = [_Proc]


_PARAMS = RunDateIgnoredParams(run_date=date(2026, 9, 25))


def _context() -> ConfigContext:
    return ConfigContext.from_dict({"respondio": {"api_token": SECRET}})


def _chain(exc: BaseException) -> list[BaseException]:
    """Every exception reachable through ``__cause__`` and ``__context__``."""
    found: list[BaseException] = []
    pending: list[BaseException | None] = [exc]
    while pending:
        current = pending.pop()
        if current is None or any(current is seen for seen in found):
            continue
        found.append(current)
        pending.extend([current.__cause__, current.__context__])
    return found


def _frame_locals(exc: BaseException) -> list[str]:
    """Repr of every local in every frame of *exc*'s traceback."""
    rendered: list[str] = []
    tb = exc.__traceback__
    while tb is not None:
        rendered.extend(repr(value) for value in tb.tb_frame.f_locals.values())
        tb = tb.tb_next
    return rendered


def _assert_contained(exc: BaseException) -> None:
    assert SECRET not in "".join(traceback.format_exception(exc))
    for linked in _chain(exc):
        assert SECRET not in str(linked)
        assert SECRET not in repr(linked.args)
    assert all(SECRET not in value for value in _frame_locals(exc))


class TestConfigValueContainment:
    def test_successful_run_leaks_nothing(self, caplog: pytest.LogCaptureFixture) -> None:
        observer = RecordingRunObserver()
        writer = InMemoryTargetWriter()
        runner = ETLRunner(
            InMemorySourceReader({}),
            writer,
            observability=Observability([observer]),
            config_context=_context(),
        )

        with caplog.at_level(logging.DEBUG):
            runner.run(_Pipeline, _PARAMS)

        assert writer.written[0][0] == {"token_length": len(SECRET)}
        assert SECRET not in caplog.text
        assert all(SECRET not in repr(data) for _, data in observer.events)
        assert SECRET not in repr(ETLCompiler(config_context=_context()).compile(_Pipeline))
        assert SECRET not in repr(writer.written[0][1])
        assert SECRET not in repr(TokenStep.api_token)
        assert SECRET not in repr(runner)

    @pytest.mark.parametrize("step", [ModeStep, HookStep])
    def test_compile_error_does_not_carry_the_value(self, step: type[ETLStep[Any]]) -> None:
        with pytest.raises(ETLCompilationError) as exc_info:
            ETLCompiler(config_context=_context()).compile_step(step)

        assert "does not validate" in str(exc_info.value)
        assert exc_info.value.__context__ is None
        _assert_contained(exc_info.value)

    @pytest.mark.parametrize("step", [ModeStep, HookStep])
    def test_runtime_error_and_error_event_do_not_carry_the_value(
        self, step: type[ETLStep[Any]], caplog: pytest.LogCaptureFixture
    ) -> None:
        observer = RecordingRunObserver()
        executor = ETLExecutor(
            InMemorySourceReader({}),
            InMemoryTargetWriter(),
            observability=Observability([observer]),
            config_context=_context(),
        )

        with caplog.at_level(logging.DEBUG), pytest.raises(ConfigValueError) as exc_info:
            executor.run_step(ETLCompiler().compile_step(step), _PARAMS)

        assert exc_info.value.__cause__ is None
        assert exc_info.value.__context__ is None
        _assert_contained(exc_info.value)
        assert SECRET not in caplog.text
        assert all(SECRET not in repr(data) for _, data in observer.events)
