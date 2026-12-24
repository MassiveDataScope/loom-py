"""Send emails through an HTTP API."""

from typing import Protocol

import httpx

from loom.core.di.container import LoomContainer
from loom.core.di.installer import ConfiguredInstaller
from loom.core.model import StrictStruct
from loom.core.model.redaction import Secret
from loom.core.resources import Resource, closing


class Mailer(Protocol):
    """Sends emails."""

    async def send(self, to: str, subject: str, *, key: str) -> None:
        """Send one email; a second call with the same *key* sends nothing."""
        ...


class MailerSettings(StrictStruct):
    """The ``mailer`` section of the configuration."""

    url: str
    token: Secret[str]
    timeout_s: float = 10.0


class HttpMailer:
    """The ``Mailer`` of an email provider that takes an idempotency key."""

    def __init__(self, client: httpx.AsyncClient) -> None:
        self._client = client

    async def send(self, to: str, subject: str, *, key: str) -> None:
        response = await self._client.post(
            "/emails", json={"to": to, "subject": subject}, headers={"Idempotency-Key": key}
        )
        response.raise_for_status()


class MailerInstaller(ConfiguredInstaller[MailerSettings]):
    """Binds ``Mailer`` and closes its client when the application stops."""

    section = "mailer"
    settings_type = MailerSettings

    def install(self, container: LoomContainer) -> None:
        client = httpx.AsyncClient(
            base_url=self.settings.url,
            headers={"Authorization": f"Bearer {self.settings.token.reveal()}"},
            timeout=self.settings.timeout_s,
        )
        container.register_instance(httpx.AsyncClient, client)
        container.register_instance(Mailer, HttpMailer(client))

    def resources(self, container: LoomContainer) -> tuple[Resource, ...]:
        client = container.resolve(httpx.AsyncClient)
        return (Resource(name="mailer", manager=closing(client.aclose)),)
