"""The ClickHouse startup probe is a check: it runs before forking, not in every child.

:meth:`Application.check` opens temporary clients, runs the driver checks
and the fail-closed sentinel-role probe, and closes them, so a prefork
parent's ``worker_init`` fails before forking. A child opening with
``check=False`` creates its clients without probing again.
"""

from __future__ import annotations

import pytest

from loom.core.config.errors import ConfigError
from tests.helpers.sql import FakeClickHouseClient
from tests.unit.composition.conftest import ClickHouseProbeFactory


class TestClickHouseStartupProbe:
    async def test_a_failing_role_probe_fails_the_check(
        self, probe_application: ClickHouseProbeFactory
    ) -> None:
        application, driver = probe_application(FakeClickHouseClient(ignore_role=True))

        with pytest.raises(ConfigError, match="sentinel role"):
            await application.check()

        assert [client.closed for client in driver.created] == [True]

    async def test_the_check_probes_and_leaves_no_client_open(
        self, probe_application: ClickHouseProbeFactory
    ) -> None:
        application, driver = probe_application()

        await application.check()

        assert driver.role_probes == 1
        assert [client.closed for client in driver.created] == [True]

    async def test_opening_without_check_after_a_check_does_not_probe_again(
        self, probe_application: ClickHouseProbeFactory
    ) -> None:
        application, driver = probe_application()
        await application.check()

        async with application.running(check=False):
            assert application.sql.registry is not None
            assert application.sql.registry.executor("analytics") is not None

        assert (driver.role_probes, len(driver.created)) == (1, 2)

    async def test_opening_with_check_probes_once(
        self, probe_application: ClickHouseProbeFactory
    ) -> None:
        application, driver = probe_application()

        async with application.running():
            pass

        assert driver.role_probes == 1

    async def test_opening_unchecked_still_probes_fail_closed(
        self, probe_application: ClickHouseProbeFactory
    ) -> None:
        application, _ = probe_application(FakeClickHouseClient(ignore_role=True))

        with pytest.raises(ConfigError, match="sentinel role"):
            async with application.running(check=False):
                pass
