"""Prefect entrypoint for ETLs declared in YAML.

Prefect loads ``loom.prefect.deploy.entrypoint.<attribute>``, where
``<attribute>`` is the ETL name with hyphens replaced by underscores (for a
deployment not named after its flow, ``<flow>__<deployment>``), and gets
the flow rebuilt from the declaration file named by ``LOOM_ETL_CONFIG``.
Names starting with ``_`` raise ``AttributeError`` as in any module; a public
name raises ``ConfigError`` when the variable is unset or the file declares no
ETL for it. The module itself has no public name, so no ETL name can match one.
"""

from typing import Any as _Any

from loom.core.config import ConfigError as _ConfigError
from loom.core.environment import process_variables as _process_variables
from loom.core.environment_variables import ETL_CONFIG_VARIABLE as _ETL_CONFIG_VARIABLE
from loom.prefect.deploy._yaml_etls import load_declaration as _load_declaration


def __getattr__(attribute: str) -> _Any:
    if attribute.startswith("_"):
        raise AttributeError(attribute)
    config_uri = _process_variables.loom_variable(_ETL_CONFIG_VARIABLE)
    if not config_uri:
        raise _ConfigError(
            f"{_ETL_CONFIG_VARIABLE} is not set; it must name the YAML file declaring "
            f"the ETL behind entrypoint attribute {attribute!r}"
        )
    return _load_declaration(config_uri, attribute).build_flow(__file__)
