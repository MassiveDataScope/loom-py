"""Tests for ``resolvers=`` and the built-in resolver defaults in ``StreamingRunner``."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from tests.helpers.version_limited_extras import require_bytewax

require_bytewax()

from bytewax.dataflow import Dataflow  # noqa: E402

from loom.core.config import ConfigContext, ConfigError  # noqa: E402
from loom.streaming.bytewax.runner import StreamingRunner  # noqa: E402
from loom.streaming.graph._flow import StreamFlow  # noqa: E402
from tests.helpers.aws_island import FakeAwsIsland  # noqa: E402
from tests.unit._resolver_stubs import MappingResolver  # noqa: E402
from tests.unit.streaming.bytewax.cases import AcmeOrder, AcmeResult  # noqa: E402

pytestmark = pytest.mark.usefixtures("clear_builtin_resolvers")


def _write_streaming_yaml(tmp_path: Path, workers: str, sasl_password: str | None = None) -> str:
    security = (
        ""
        if sasl_password is None
        else f"    security:\n      protocol: SASL_SSL\n      sasl_password: {sasl_password}\n"
    )
    path = tmp_path / "streaming.yaml"
    path.write_text(
        "secrets:\n"
        "  kafka_password: {secretsmanager: /stream/kafka}\n"
        "kafka:\n"
        "  consumer:\n"
        '    brokers: ["localhost:9092"]\n'
        '    group_id: "test"\n'
        "    delivery: at_most_once\n"
        '    topics: ["orders.in"]\n'
        f"{security}"
        "  producer:\n"
        '    brokers: ["localhost:9092"]\n'
        '    client_id: "test-producer"\n'
        '    topic: "orders.out"\n'
        "streaming:\n"
        "  runtime:\n"
        f"    workers_per_process: {workers}\n",
        encoding="utf-8",
    )
    return str(path)


def _stub_execution(monkeypatch: pytest.MonkeyPatch) -> None:
    def _fake_prepare_run(plan: object, **kwargs: Any) -> object:
        del plan, kwargs
        return SimpleNamespace(dataflow=Dataflow("test"), shutdown=lambda: None)

    monkeypatch.setattr("loom.streaming.bytewax.runner._prepare_run", _fake_prepare_run)
    monkeypatch.setattr("loom.streaming.bytewax.runner.cli_main", lambda *_a, **_kw: None)


class TestFromYaml:
    def test_user_resolver_reaches_the_runtime(
        self, bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult], tmp_path: Path
    ) -> None:
        config_path = _write_streaming_yaml(tmp_path, "${stub:workers}")

        runner = StreamingRunner.from_yaml(
            bytewax_stream_flow, config_path, resolvers=[MappingResolver("stub", {"workers": 3})]
        )

        assert runner._runtime.workers_per_process == 3

    def test_a_secret_placeholder_loads_without_an_aws_client(
        self,
        bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult],
        tmp_path: Path,
        island: FakeAwsIsland,
    ) -> None:
        config_path = _write_streaming_yaml(tmp_path, "2", "${secrets:kafka_password}")

        StreamingRunner.from_yaml(bytewax_stream_flow, config_path)

        assert island.sessions == []

    def test_no_aws_client_without_placeholders(
        self,
        bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult],
        tmp_path: Path,
        island: FakeAwsIsland,
    ) -> None:
        config_path = _write_streaming_yaml(tmp_path, "2")

        runner = StreamingRunner.from_yaml(bytewax_stream_flow, config_path)

        assert runner._runtime.workers_per_process == 2
        assert island.sessions == []

    def test_a_user_resolver_named_secrets_is_refused(
        self, bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult], tmp_path: Path
    ) -> None:
        config_path = _write_streaming_yaml(tmp_path, "2")
        vault = MappingResolver("secrets", {"workers": 4})

        with pytest.raises(ConfigError, match="a resolver may not be named 'secrets'"):
            StreamingRunner.from_yaml(bytewax_stream_flow, config_path, resolvers=[vault])


class TestRunResolversRequireConfigPath:
    def test_resolvers_with_config_instead_of_config_path_is_rejected(
        self, bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult]
    ) -> None:
        config = ConfigContext.from_dict({})
        runner = StreamingRunner()
        resolvers = [MappingResolver("stub", {"workers": 3})]

        with pytest.raises(ValueError, match="resolvers apply only with config_path"):
            runner.run(flow=bytewax_stream_flow, config=config, resolvers=resolvers)

    def test_config_without_resolvers_still_runs(
        self,
        bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        _stub_execution(monkeypatch)
        config = ConfigContext.from_dict(
            {
                "kafka": {
                    "consumer": {
                        "brokers": ["localhost:9092"],
                        "group_id": "test",
                        "delivery": "at_most_once",
                        "topics": ["orders.in"],
                    },
                    "producer": {
                        "brokers": ["localhost:9092"],
                        "client_id": "test-producer",
                        "topic": "orders.out",
                    },
                },
                "streaming": {"runtime": {"workers_per_process": 2}},
            }
        )
        runner = StreamingRunner()

        runner.run(flow=bytewax_stream_flow, config=config)

        assert runner._runtime.workers_per_process == 2


class TestRunWithConfigPath:
    def test_user_resolver_reaches_the_runtime(
        self,
        bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        _stub_execution(monkeypatch)
        config_path = _write_streaming_yaml(tmp_path, "${stub:workers}")
        runner = StreamingRunner()

        runner.run(
            flow=bytewax_stream_flow,
            config_path=config_path,
            resolvers=[MappingResolver("stub", {"workers": 3})],
        )

        assert runner._runtime.workers_per_process == 3

    def test_a_secret_placeholder_loads_without_an_aws_client(
        self,
        bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        island: FakeAwsIsland,
    ) -> None:
        _stub_execution(monkeypatch)
        config_path = _write_streaming_yaml(tmp_path, "2", "${secrets:kafka_password}")
        runner = StreamingRunner()

        runner.run(flow=bytewax_stream_flow, config_path=config_path)

        assert island.sessions == []

    def test_no_aws_client_without_placeholders(
        self,
        bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        island: FakeAwsIsland,
    ) -> None:
        _stub_execution(monkeypatch)
        config_path = _write_streaming_yaml(tmp_path, "2")
        runner = StreamingRunner()

        runner.run(flow=bytewax_stream_flow, config_path=config_path)

        assert runner._runtime.workers_per_process == 2
        assert island.sessions == []

    def test_a_user_resolver_named_secrets_is_refused(
        self,
        bytewax_stream_flow: StreamFlow[AcmeOrder, AcmeResult],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        _stub_execution(monkeypatch)
        config_path = _write_streaming_yaml(tmp_path, "2")
        runner = StreamingRunner()

        resolvers = [MappingResolver("secrets", {"workers": 4})]

        with pytest.raises(ConfigError, match="a resolver may not be named 'secrets'"):
            runner.run(
                flow=bytewax_stream_flow,
                config_path=config_path,
                resolvers=resolvers,
            )
