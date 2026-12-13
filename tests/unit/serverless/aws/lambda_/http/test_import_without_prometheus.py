"""Import isolation for the Lambda HTTP runtime."""

import subprocess
import sys


class TestLambdaHTTPHandlerImport:
    def test_imports_without_prometheus_client(self) -> None:
        script = """
import sys
sys.modules["prometheus_client"] = None
from loom.serverless.aws.lambda_.triggers.http import LambdaHTTPHandler
"""
        subprocess.run([sys.executable, "-I", "-c", script], check=True, timeout=30)
