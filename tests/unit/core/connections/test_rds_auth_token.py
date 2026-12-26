"""``RdsAuthToken``: one signature per 10 minutes, shared by whoever asks."""

from __future__ import annotations

from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from loom.connections.aws import RdsAuthToken
from loom.core.connections import AwsClientConfig
from loom.core.errors import InvalidValue
from loom.testing import make
from tests.helpers.rds import FakeRdsSigner

_THREADS = 8


class TestRdsAuthToken:
    @pytest.mark.parametrize(
        ("minutes", "expected"), [(9, "token-1"), (10, "token-2")], ids=["reused", "renewed"]
    )
    def test_a_token_is_reused_while_under_ten_minutes_old(
        self,
        rds_token: RdsAuthToken,
        minutes_pass: Callable[[int], None],
        minutes: int,
        expected: str,
    ) -> None:
        rds_token.current()

        minutes_pass(minutes)

        assert rds_token.current() == expected

    def test_it_signs_for_its_login(
        self, rds_token: RdsAuthToken, rds_signer: FakeRdsSigner
    ) -> None:
        rds_token.current()

        assert rds_signer.requests == [
            {"DBHostname": "db.invalid", "Port": 6543, "DBUsername": "app"}
        ]

    def test_a_login_without_a_host_is_refused(self) -> None:
        with pytest.raises(InvalidValue, match="needs the database host"):
            RdsAuthToken(make(AwsClientConfig), host=None, port=None, username="app")

    def test_callers_at_once_get_one_new_token(
        self, rds_token: RdsAuthToken, rds_signer: FakeRdsSigner
    ) -> None:
        rds_signer.seconds = 0.05
        start = Barrier(_THREADS)

        def ask(_: int) -> str:
            start.wait()
            return rds_token.current()

        with ThreadPoolExecutor(_THREADS) as pool:
            answers = set(pool.map(ask, range(_THREADS)))

        assert answers == {"token-1"}
