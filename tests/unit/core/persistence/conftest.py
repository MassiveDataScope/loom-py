"""Deploy checks of ``stores``, run over a written configuration and models."""

from __future__ import annotations

from collections.abc import Callable

import pytest

from loom.core.checks import CheckRun, Finding
from loom.core.config import ConfigContext
from loom.core.discovery.base import AppComponents
from loom.core.model import BaseModel
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.checks import CHECKS
from loom.testing import make

RunCheck = Callable[..., Finding | None]


@pytest.fixture
def run_check() -> RunCheck:
    """Run one check of ``stores``; without ``is_scanning`` the process reads no package."""

    def run(
        check_id: str,
        stores: dict[str, object],
        *models: type[BaseModel],
        is_scanning: bool = True,
        **document: object,
    ) -> Finding | None:
        components = make(AppComponents, models=models, use_cases=())
        return dict(CHECKS.items())[check_id](
            make(
                CheckRun,
                config=ConfigContext.from_dict({**document, "stores": stores}),
                installed=make(InstalledEntryPoints, entries=[]),
                scan=(lambda: components) if is_scanning else None,
            )
        )

    return run
