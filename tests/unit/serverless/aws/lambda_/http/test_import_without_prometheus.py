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
