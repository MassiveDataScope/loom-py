from collections.abc import Callable
from typing import Any

import pytest

from loom.core.config import ConfigContext
from loom.core.stores.catalog import StoreCatalog
from tests.helpers.persistence import catalog_of

LoadStoreCatalog = Callable[[dict[str, Any]], StoreCatalog]


@pytest.fixture
def load_store_catalog() -> LoadStoreCatalog:
    return lambda stores: catalog_of(ConfigContext.from_dict({"stores": stores}))
