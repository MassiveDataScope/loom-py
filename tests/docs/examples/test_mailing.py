"""Check the settings, the request and the closing, with no network."""

import json

import httpx
import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.di.container import LoomContainer
from tests.docs.examples.mailing import HttpMailer, Mailer, MailerInstaller

URL = "https://mail.example.com"


class TestMailerInstaller:
    async def test_binds_a_mailer_that_closes_with_the_application(self) -> None:
        installer = MailerInstaller.from_config(
            ConfigContext.from_dict({"mailer": {"url": URL, "token": "secret"}})
        )
        container = LoomContainer()
        installer.install(container)
        (resource,) = installer.resources(container)

        async with resource.manager():
            mailer = container.resolve(Mailer)

        with pytest.raises(RuntimeError, match="client has been closed"):
            await mailer.send("ana@example.com", "Receipt", key="o-1")

    def test_a_missing_setting_is_refused_by_name(self) -> None:
        with pytest.raises(ConfigError, match="'mailer'.*token"):
            MailerInstaller.from_config(ConfigContext.from_dict({"mailer": {"url": URL}}))


class TestHttpMailer:
    async def test_posts_the_email_with_its_key(self) -> None:
        requests: list[httpx.Request] = []

        def accept(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            return httpx.Response(202)

        async with httpx.AsyncClient(base_url=URL, transport=httpx.MockTransport(accept)) as client:
            await HttpMailer(client).send("ana@example.com", "Receipt", key="o-1")

        (request,) = requests
        assert (request.method, str(request.url)) == ("POST", f"{URL}/emails")
        assert json.loads(request.content) == {"to": "ana@example.com", "subject": "Receipt"}
        assert request.headers["Idempotency-Key"] == "o-1"

    async def test_a_refusal_of_the_provider_is_an_error(self) -> None:
        transport = httpx.MockTransport(lambda _: httpx.Response(503))

        async with httpx.AsyncClient(base_url=URL, transport=transport) as client:
            with pytest.raises(httpx.HTTPStatusError, match="503"):
                await HttpMailer(client).send("ana@example.com", "Receipt", key="o-1")
