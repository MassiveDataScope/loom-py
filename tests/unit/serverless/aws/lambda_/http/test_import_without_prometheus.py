"""Import isolation for the Lambda HTTP runtime."""

import subprocess
import sys


class TestLambdaHTTPHandlerImport:
    def test_imports_without_prometheus_client(self) -> None:
        script = """
import sys
sys.modules["prometheus_client"] = None
from pytest import raises

from loom.core.observability import Observability, PrometheusConfig, PrometheusObservabilityConfig
from loom.core.plugins.optional import MissingExtraError
from loom.serverless.aws.lambda_.triggers.http import LambdaHTTPHandler
from loom.testing import make

config = make(PrometheusObservabilityConfig, enabled=True, config=make(PrometheusConfig, port=9090))
with raises(MissingExtraError, match="needs the 'prometheus' extra"):
    Observability([], _scrape_port=config.scrape_port).start_scrape_server()
"""
        subprocess.run([sys.executable, "-I", "-c", script], check=True, timeout=30)

    def test_composes_with_sqlalchemy_without_loading_alembic(self, contract_config: str) -> None:
        script = """
import sys
from loom.composition import create_app
from loom.serverless.aws.lambda_ import LambdaRuntime

create_app(sys.argv[1], runtime=LambdaRuntime(), environment="test").close()
assert "alembic" not in sys.modules
"""
        subprocess.run(
            [sys.executable, "-I", "-c", script, contract_config], check=True, timeout=30
        )
