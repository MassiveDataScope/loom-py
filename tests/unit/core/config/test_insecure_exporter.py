"""``loom.config.W002``: an OTLP exporter set insecure for an endpoint that is not local."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.checks import CheckResult
from loom.core.config import ConfigContext
from loom.core.config.observability import OtelConfig
from loom.core.model.redaction import Dsn
from loom.testing import make
from tests.helpers.deploy_checks import DeployReportFactory

_REMOTE = "http://collector.example.com:4317"


class TestInsecureExporter:
    @pytest.mark.parametrize(
        "otel",
        [
            pytest.param(
                {"enabled": True, "config": {"insecure": True, "endpoint": _REMOTE}},
                id="a_remote_endpoint",
            ),
            pytest.param(
                {"enabled": True, "config": {"insecure": True, "endpoint": "${oc.env:OTLP}"}},
                id="a_placeholder_endpoint",
            ),
            pytest.param(
                {"enabled": True, "config": {"insecure": True, "endpoint": "http://[invalid"}},
                id="an_endpoint_that_does_not_parse",
            ),
            pytest.param(
                {
                    "enabled": True,
                    "config": {"insecure": "${oc.env:INSECURE}", "endpoint": _REMOTE},
                },
                id="a_placeholder_insecure",
            ),
        ],
    )
    def test_an_insecure_exporter_to_an_endpoint_not_local_is_reported(
        self,
        deploy_report: DeployReportFactory,
        insecure_exporter_warning: CheckResult,
        otel: dict[str, Any],
    ) -> None:
        report = deploy_report(ConfigContext.from_dict({"observability": {"otel": otel}}))

        assert report.results == (insecure_exporter_warning,)

    @pytest.mark.parametrize(
        "otel",
        [
            pytest.param(
                {
                    "enabled": True,
                    "config": {"insecure": True, "endpoint": "http://localhost:4317"},
                },
                id="a_local_endpoint",
            ),
            pytest.param({"enabled": True, "config": {"endpoint": _REMOTE}}, id="insecure_absent"),
            pytest.param({"enabled": True, "config": {"insecure": True}}, id="no_endpoint"),
            pytest.param(
                {"enabled": True, "config": {"insecure": True, "endpoint": None}},
                id="a_null_endpoint",
            ),
            pytest.param(
                {"enabled": False, "config": {"insecure": True, "endpoint": _REMOTE}},
                id="otel_disabled",
            ),
        ],
    )
    def test_no_insecure_export_to_a_remote_endpoint_passes(
        self, deploy_report: DeployReportFactory, otel: dict[str, Any]
    ) -> None:
        report = deploy_report(ConfigContext.from_dict({"observability": {"otel": otel}}))

        assert report.results == ()

    def test_validating_an_insecure_remote_exporter_emits_no_warning(
        self, recwarn: pytest.WarningsRecorder
    ) -> None:
        make(OtelConfig, insecure=True, endpoint=Dsn(_REMOTE)).validate()

        assert recwarn.list == []
