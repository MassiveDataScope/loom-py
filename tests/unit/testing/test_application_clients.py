"""What ``ApiTestClient`` and ``LambdaTestClient`` promise alike, over one configuration."""

from __future__ import annotations

import importlib
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from prometheus_client import CollectorRegistry

from loom.connections.aws import AwsClients
from loom.core.errors import InvalidUse, InvalidValue
from loom.http.fastapi.app import create_app
from loom.testing import ApiTestClient, LambdaTestClient, Override
from tests.unit.serverless.aws.lambda_.http._contract_app import (
    bearer,
    seen_by,
    write_contract_project,
)

pytestmark = pytest.mark.timeout(60)

type ClientOfTheApplication = ApiTestClient | LambdaTestClient


@pytest.fixture(scope="module")
def config(tmp_path_factory: pytest.TempPathFactory) -> str:
    return write_contract_project(tmp_path_factory.mktemp("application-clients"))


@pytest.fixture(scope="module", params=[ApiTestClient, LambdaTestClient], ids=["server", "lambda"])
def client(request: pytest.FixtureRequest, config: str) -> Iterator[ClientOfTheApplication]:
    with request.param(config, environment="test") as opened:
        yield opened


@pytest.fixture
def items(config: str) -> Override:
    """A repository of the contract's model whose session is the text ``double``."""
    module = importlib.import_module(f"loom_contract_app_{Path(config).parent.name}")
    double = SimpleNamespace(session_manager=SimpleNamespace(active_session="double"))
    return Override.repository(module.Item, double)


class TestCredentials:
    def test_a_request_without_a_token_answers_401(self, client: ClientOfTheApplication) -> None:
        assert client.get("/items/7").status_code == 401

    def test_a_real_token_is_verified(self, client: ClientOfTheApplication) -> None:
        assert client.get("/items/7", headers=bearer("ada")).status_code == 200


class TestAsCaller:
    @pytest.mark.parametrize(
        ("roles", "status"), [(["admin"], 200), ([], 403)], ids=["holds-role", "lacks-role"]
    )
    def test_the_caller_needs_no_token_but_still_needs_the_role(
        self, client: ClientOfTheApplication, roles: list[str], status: int
    ) -> None:
        assert client.as_caller("ada", roles=roles).get("/ops/admin").status_code == status

    def test_the_use_case_sees_the_caller(self, client: ClientOfTheApplication) -> None:
        assert client.as_caller("ada").post("/ops/whoami").json() == {"subject": "ada"}

    def test_a_public_route_runs_anonymous(self, client: ClientOfTheApplication) -> None:
        assert client.as_caller("ada").post("/public/whoami").json() == {"subject": ""}

    def test_the_first_client_still_verifies_after_it(self, client: ClientOfTheApplication) -> None:
        with client.as_caller("ada") as ada:
            stated = ada.get("/items/7").status_code

        assert (stated, client.get("/items/7").status_code) == (200, 401)

    def test_an_attribute_only_loom_sets_is_refused(self, client: ClientOfTheApplication) -> None:
        with pytest.raises(InvalidValue, match="loom:on_behalf_of"):
            client.as_caller("ada", attributes={"loom:on_behalf_of": "bob"})


class TestSubstitution:
    @pytest.mark.parametrize("kind", [ApiTestClient, LambdaTestClient], ids=["server", "lambda"])
    def test_a_repository_is_substituted_while_composing(
        self, kind: type[ClientOfTheApplication], config: str, items: Override
    ) -> None:
        before = len(seen_by(config))
        with kind(config, environment="test", overrides=[items]) as client:
            client.as_caller("ada").post("/ops/whoami")

        assert [session for _, session in seen_by(config)[before:]] == ["double"]

    def test_a_repository_is_substituted_in_an_open_application(
        self, client: ClientOfTheApplication, config: str, items: Override
    ) -> None:
        before = len(seen_by(config))
        with client.overriding(items):
            client.as_caller("ada").post("/ops/whoami")
        client.as_caller("ada").post("/ops/whoami")

        (_, during), (_, after) = seen_by(config)[before:]
        assert (during, after == "double") == ("double", False)


class TestApiTestClient:
    def test_an_unhandled_error_answers_500_as_deployed(self, config: str) -> None:
        with ApiTestClient(config, environment="test") as client:
            reply = client.as_caller("ada").get("/ops/explode")

        assert (reply.status_code, reply.json()["code"]) == (500, "internal_error")

    def test_it_calls_an_application_built_elsewhere(self, config: str) -> None:
        with ApiTestClient(create_app(config, environment="test")) as client:
            assert client.as_caller("ada").get("/items/7").status_code == 200

    @pytest.mark.parametrize(
        "option",
        [
            {"environment": "test"},
            {"overrides": [Override.instance(str, "double")]},
            {"aws": AwsClients()},
            {"metrics_registry": CollectorRegistry()},
        ],
        ids=lambda option: next(iter(option)),
    )
    def test_a_built_application_takes_no_composition_argument(
        self, config: str, option: dict[str, Any]
    ) -> None:
        with pytest.raises(InvalidValue, match="need a configuration path"):
            ApiTestClient(create_app(config, environment="test"), **option)

    def test_each_application_has_its_own_metrics_registry_or_the_one_given(
        self, tmp_path: Path
    ) -> None:
        registry = CollectorRegistry()
        metered = write_contract_project(tmp_path, observability={"prometheus": {"enabled": True}})
        ApiTestClient(metered, environment="test")
        ApiTestClient(metered, environment="test")

        with ApiTestClient(metered, environment="test", metrics_registry=registry) as client:
            client.get("/items/7")

        assert list(registry.collect())


class TestLifecycle:
    @pytest.fixture
    def unopened(self, config: str) -> ApiTestClient:
        return ApiTestClient(config, environment="test")

    @pytest.mark.parametrize("moment", ["before", "after"])
    @pytest.mark.parametrize("stated", [False, True], ids=["first-client", "caller"])
    def test_a_request_while_the_application_is_closed_is_refused(
        self, unopened: ApiTestClient, moment: str, stated: bool
    ) -> None:
        client = unopened.as_caller("ada") if stated else unopened
        if moment == "after":
            with unopened:
                client.get("/items/7")

        with pytest.raises(InvalidUse, match="not open"):
            client.get("/items/7")

    def test_a_caller_follows_the_application_each_time_it_opens(
        self, unopened: ApiTestClient, config: str
    ) -> None:
        ada = unopened.as_caller("ada")
        before = len(seen_by(config))

        for _ in range(2):
            with unopened:
                ada.post("/ops/whoami")
                unopened.post("/public/whoami")

        stated, first, stated_again, first_again = (loop for loop, _ in seen_by(config)[before:])
        assert (stated is first, stated_again is first_again) == (True, True)
        assert stated is not stated_again
