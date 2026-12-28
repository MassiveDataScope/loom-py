"""``loom.schema.E003``: the services opening a store and those its users name are the same."""

from __future__ import annotations

import pytest

from loom.core.checks import Finding
from loom.core.stores.checks import SERVICE_LOGINS_CHECK
from tests.unit.conftest import ShopStores
from tests.unit.core.persistence.conftest import RunCheck

_USERS = "stores.default.schema.database_users"


class TestServiceLoginsCheck:
    @pytest.mark.parametrize(
        ("opening", "message"),
        [
            (("worker", "api", "batch"), f"{_USERS} declares no user for these services: batch."),
            (("worker",), f"{_USERS} names services that do not open the store: api."),
        ],
        ids=["service-without-a-user", "user-of-no-opening-service"],
    )
    def test_a_difference_is_reported(
        self,
        run_check: RunCheck,
        shop_stores: ShopStores,
        opening: tuple[str, ...],
        message: str,
    ) -> None:
        document = shop_stores(opening=opening)

        finding = run_check(SERVICE_LOGINS_CHECK, **document)

        assert finding == Finding(
            message=message,
            hint="give each service that lists the store one user with its name in service.",
        )

    @pytest.mark.parametrize(
        ("users", "opening"),
        [(None, ("worker", "api")), ({"shop_rw": {"login": True, "access": "write"}}, ("batch",))],
        ids=["same-services", "nobody-declares-a-service"],
    )
    def test_nothing_is_reported(
        self,
        run_check: RunCheck,
        shop_stores: ShopStores,
        users: dict[str, object] | None,
        opening: tuple[str, ...],
    ) -> None:
        document = shop_stores(users=users, opening=opening)

        assert run_check(SERVICE_LOGINS_CHECK, **document) is None
