"""``agent_runner``: the runner a pipeline root builds resolves its engine among that root's."""

from __future__ import annotations

import pickle
import threading
from importlib.metadata import EntryPoint
from pathlib import Path

from loom.ai.etl import agent_runner
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.etl.ports import AgentIssue, AgentIssueKind
from tests.helpers.agent_entry_points import ENGINE_GROUP, ENGINE_NAME, FAKE_ENGINE, PipelineConfig
from tests.helpers.installed import LoadedEntryPoint
from tests.unit.ai.etl._types import Reply


class TestEngineOfTheRoot:
    def test_an_engine_only_the_root_holds_serves_the_agent(
        self, tmp_path: Path, pipeline_config: PipelineConfig
    ) -> None:
        only_the_fake = InstalledEntryPoints([FAKE_ENGINE])
        runner = agent_runner(pipeline_config(ENGINE_NAME), root=tmp_path, installed=only_the_fake)

        issues = runner.validate("typed", Reply, max_usd=None)

        assert issues == ()

    def test_an_engine_the_root_does_not_hold_is_an_issue_naming_the_engines_it_holds(
        self, tmp_path: Path, pipeline_config: PipelineConfig
    ) -> None:
        only_the_fake = InstalledEntryPoints([FAKE_ENGINE])
        runner = agent_runner(
            pipeline_config("pydantic-ai"), root=tmp_path, installed=only_the_fake
        )

        issues = runner.validate("typed", Reply, max_usd=None)

        assert issues == (
            AgentIssue(
                kind=AgentIssueKind.COMPILATION_FAILED,
                message=(
                    "ENGINE_NOT_FOUND: engine 'pydantic-ai' is not installed; "
                    "available engines: aigate-fake"
                ),
            ),
        )

    def test_an_engine_two_distributions_register_is_an_issue_naming_both(
        self,
        tmp_path: Path,
        pipeline_config: PipelineConfig,
        engine_claimed_twice: tuple[EntryPoint, ...],
    ) -> None:
        claimed_twice = InstalledEntryPoints(engine_claimed_twice)
        runner = agent_runner(
            pipeline_config("pydantic-ai"), root=tmp_path, installed=claimed_twice
        )

        issues = runner.validate("typed", Reply, max_usd=None)

        assert issues == (
            AgentIssue(
                kind=AgentIssueKind.COMPILATION_FAILED,
                message=(
                    "ENGINE_DUPLICATE: engine 'pydantic-ai' is provided by more than one "
                    "distribution: loom-engine-alpha, loom-engine-beta"
                ),
            ),
        )

    def test_the_runner_pickles_whatever_else_the_root_holds(
        self, tmp_path: Path, pipeline_config: PipelineConfig
    ) -> None:
        unpicklable = LoadedEntryPoint("other-engine", ENGINE_GROUP, threading.Lock())
        with_another_engine = InstalledEntryPoints([FAKE_ENGINE, unpicklable])
        runner = agent_runner(
            pipeline_config(ENGINE_NAME), root=tmp_path, installed=with_another_engine
        )

        restored = pickle.loads(pickle.dumps(runner))  # noqa: S301

        assert restored.validate("typed", Reply, max_usd=None) == ()
