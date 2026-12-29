"""A deployment where one service signs people in and the others know nothing about it."""

from __future__ import annotations

from typing import cast

import pytest

from loom.core.config import ConfigError
from loom.serverless.aws.lambda_.triggers.http import LambdaHTTPHandler
from tests.helpers.lambda_services import lambda_service
from tests.unit.serverless.aws.lambda_.http._clients import lambda_client
from tests.unit.serverless.aws.lambda_.http.doubles import NamedProject, OpenNamedProject, Serve

_SERVICES = {
    "public_api": NamedProject.http("ItemInterface"),
    "login": lambda_service({"source": "http", "login": True}, secrets=["login", "jwt"]),
}


def _declared(project: OpenNamedProject, served: str) -> NamedProject:
    named = project(served, _SERVICES)
    named.config["secrets"]["login"] = {"value": "1f0qk4n3v7client8secret2m5p9"}
    named.config["app"]["rest"]["login"] = {
        "issuer": "https://idp.example.com",
        "client": {"id": "shop-web", "secret": "${secrets:login}"},
        "url": "https://shop.example.com",
    }
    return named


@pytest.mark.parametrize(("served", "status"), [("login", 400), ("public_api", 404)])
def test_only_the_service_that_declares_the_login_serves_it(
    served: str, status: int, project: OpenNamedProject, serve: Serve
) -> None:
    call = lambda_client(cast(LambdaHTTPHandler, serve(_declared(project, served).save())))

    assert call("GET", "/auth/login?back=//evil.example.com").status == status


def test_the_login_service_serves_no_interface(project: OpenNamedProject, serve: Serve) -> None:
    call = lambda_client(cast(LambdaHTTPHandler, serve(_declared(project, "login").save())))

    assert call("GET", "/items/12").status == 404


def test_a_login_service_needs_the_login_section(project: OpenNamedProject, serve: Serve) -> None:
    named = _declared(project, "login")
    del named.config["app"]["rest"]["login"]
    config = named.save()

    with pytest.raises(ConfigError, match=r"services\.login\.trigger\.login needs the app\.rest"):
        serve(config)
