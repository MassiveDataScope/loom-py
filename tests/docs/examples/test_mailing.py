"""Check the settings, the request and the closing, with no network."""

import httpx
import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.di.container import LoomContainer
from tests.docs.examples.mailing import HttpMailer, Mailer, MailerInstaller


class TestMailerInstaller:
    async def test_binds_the_mailer_and_closes_its_client(self) -> None:
        config = ConfigContext.from_dict(
            {"mailer": {"url": "https://mail.example.com", "token": "secret"}}
        )
        installer = MailerInstaller.from_config(config)
        container = LoomContainer()
        installer.install(container)
        (resource,) = installer.resources(container)

        client = container.resolve(httpx.AsyncClient)

        async with resource.manager():
            assert isinstance(container.resolve(Mailer), HttpMailer)
            assert client.headers["Authorization"] == "Bearer secret"

        assert client.is_closed

    def test_a_missing_setting_is_refused_by_name(self) -> None:
        config = ConfigContext.from_dict({"mailer": {"url": "https://mail.example.com"}})

        with pytest.raises(ConfigError, match=r"'mailer'.*token"):
            MailerInstaller.from_config(config)


class TestHttpMailer:
    async def test_the_key_travels_with_the_email(self) -> None:
        requests: list[httpx.Request] = []

        def accept(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            return httpx.Response(202)

        async with httpx.AsyncClient(
            base_url="https://mail.example.com", transport=httpx.MockTransport(accept)
        ) as client:
            await HttpMailer(client).send("ana@example.com", "Receipt", key="o-1")

        assert [request.headers["Idempotency-Key"] for request in requests] == ["o-1"]
