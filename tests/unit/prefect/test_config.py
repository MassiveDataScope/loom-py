"""The ``retry`` block of a deployment counts attempts."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.config.errors import ConfigError
from loom.prefect._config import RetryPolicy


class TestRetryPolicy:
    @pytest.mark.parametrize("section", [None, {}], ids=["absent", "empty"])
    def test_a_deployment_without_a_policy_gets_three_attempts(self, section: Any) -> None:
        policy = RetryPolicy.from_mapping(section)

        assert (policy.max_attempts, policy.delay_seconds) == (3, 60)

    @pytest.mark.parametrize(("max_attempts", "retries"), [(1, 0), (3, 2), ("4", 3)])
    def test_the_first_attempt_is_not_a_retry(self, max_attempts: Any, retries: int) -> None:
        assert RetryPolicy.from_mapping({"max_attempts": max_attempts}).retries == retries

    @pytest.mark.parametrize(
        "section",
        [
            {"flow_retries": 2},
            {"max_attempts": 0},
            {"delay_seconds": -1},
            {"delay_seconds": [5400, 12600]},
            [3, 60],
        ],
        ids=["old key", "no attempt", "negative delay", "staggered delays", "not a mapping"],
    )
    def test_a_block_it_cannot_honour_is_refused_naming_its_keys(self, section: Any) -> None:
        with pytest.raises(ConfigError, match="its keys are max_attempts and delay_seconds"):
            RetryPolicy.from_mapping(section)
