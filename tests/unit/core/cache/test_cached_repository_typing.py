"""A type checker keeps ``CachedRepository`` invariant and its protocol variant."""

from __future__ import annotations

import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

_FIXTURE = textwrap.dedent("""
    from loom.core.cache.repository import CachedRepository
    from loom.core.model import LoomStruct
    from loom.core.stores.repository import Repository

    class Product(LoomStruct):
        name: str

    class PricedProduct(Product):
        price: int

    def wrapped(
        cached: CachedRepository[PricedProduct, Product, Product, int],
    ) -> None:
        protocol: Repository[Product, PricedProduct, PricedProduct, bool] = cached
        output: CachedRepository[Product, Product, Product, int] = cached  # EXPECT
        create: CachedRepository[PricedProduct, PricedProduct, Product, int] = cached  # EXPECT
        update: CachedRepository[PricedProduct, Product, PricedProduct, int] = cached  # EXPECT
        identifier: CachedRepository[PricedProduct, Product, Product, bool] = cached  # EXPECT
""")

_EXPECTED_LINES = [
    number
    for number, line in enumerate(_FIXTURE.splitlines(), start=1)
    if line.endswith("# EXPECT")
]


class TestCachedRepositoryTyping:
    @pytest.mark.slow
    def test_each_type_parameter_is_invariant(self, tmp_path: Path) -> None:
        pytest.importorskip("mypy")
        module = tmp_path / "wrapped.py"
        module.write_text(_FIXTURE, encoding="utf-8")

        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "mypy",
                "--cache-dir",
                str(tmp_path / ".mypy"),
                "--no-error-summary",
                "--hide-error-context",
                str(module),
            ],
            capture_output=True,
            text=True,
            check=False,
        )

        errors = [
            int(line.split(":")[1]) for line in result.stdout.splitlines() if ": error:" in line
        ]
        assert errors == _EXPECTED_LINES, result.stdout + result.stderr
