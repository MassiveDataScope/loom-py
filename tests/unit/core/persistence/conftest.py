"""Deploy checks of ``stores``, run over a written configuration and models."""

from __future__ import annotations

from typing import Protocol

import pytest

from loom.core.checks import CheckRun, Finding
from loom.core.config import ConfigContext
from loom.core.discovery.base import AppComponents
from loom.core.model import BaseModel
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.checks import CHECKS
from loom.testing import make


class RunCheck(Protocol):
    """Run the ``stores`` check ``check_id``; with no scan the process reads no package."""

    def __call__(
        self,
        check_id: str,
        stores: dict[str, object],
        *models: type[BaseModel],
        is_scanning: bool = ...,
    ) -> Finding | None: ...


@pytest.fixture
def run_check() -> RunCheck:
    def run(
        check_id: str,
        stores: dict[str, object],
        *models: type[BaseModel],
        is_scanning: bool = True,
    ) -> Finding | None:
        components = make(AppComponents, models=models, use_cases=())
        return dict(CHECKS.items())[check_id](
            make(
                CheckRun,
                config=ConfigContext.from_dict({"stores": stores}),
                installed=make(InstalledEntryPoints, entries=[]),
                scan=(lambda: components) if is_scanning else None,
            )
        )

    return run
