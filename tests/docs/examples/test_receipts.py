"""Run the jobs in process, on a real database and with no email provider."""

from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from loom.composition import Application
from loom.core.di.container import LoomContainer
from loom.core.di.installer import Installer
from loom.core.stores.repository import PageParams
from loom.testing import TestApp
from tests.docs.examples.mailing import Mailer
from tests.docs.examples.receipts import ArchiveReceipt, Receipt, SendReceipt

ORDER = {"order_id": "o-1", "email": "ana@example.com"}


class RecordingMailer:
    """A ``Mailer`` that keeps one email per key, as the provider does."""

    def __init__(self) -> None:
        self.sent: dict[str, tuple[str, str]] = {}

    async def send(self, to: str, subject: str, *, key: str) -> None:
        self.sent.setdefault(key, (to, subject))


class RecordingMailerInstaller(Installer):
    """Takes the place of ``MailerInstaller``."""

    def install(self, container: LoomContainer) -> None:
        container.register_instance(Mailer, RecordingMailer())


RECEIPTS = TestApp(Receipt, SendReceipt, ArchiveReceipt, RecordingMailerInstaller)


@pytest.fixture
async def app(tmp_path: Path) -> AsyncIterator[Application]:
    async with RECEIPTS.running(tmp_path) as app:
        yield app


class TestSendReceipt:
    async def test_emails_the_receipt_and_archives_it(self, app: Application) -> None:
        await app.jobs.dispatch_now(SendReceipt, payload=ORDER)
        await app.jobs.wait_until_idle()

        mailer = app.kernel.container.resolve(Mailer)
        assert mailer.sent == {"o-1": ("ana@example.com", "Receipt of order o-1")}
        receipt = await app.repositories[Receipt].get_by_id("o-1")
        assert receipt is not None
        assert receipt.email == "ana@example.com"

    async def test_a_repeated_message_sends_one_email(self, app: Application) -> None:
        for _ in range(2):
            await app.jobs.dispatch_now(SendReceipt, payload=ORDER)
            await app.jobs.wait_until_idle()

        assert len(app.kernel.container.resolve(Mailer).sent) == 1


class TestArchiveReceipt:
    async def test_a_repeated_message_is_not_an_error(self, app: Application) -> None:
        for _ in range(2):
            await app.jobs.run(ArchiveReceipt, payload=ORDER)

        page = await app.repositories[Receipt].list_paginated(PageParams())
        assert [row.order_id for row in page.items] == ["o-1"]
