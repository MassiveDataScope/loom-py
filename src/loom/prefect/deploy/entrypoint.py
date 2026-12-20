"""Prefect entrypoint for ETLs declared in YAML.

Prefect loads ``loom.prefect.deploy.entrypoint.<attribute>``, where
``<attribute>`` is the ETL name with hyphens replaced by underscores (for a
deployment not named after its flow, ``<flow>__<deployment>``), and gets
the flow rebuilt from the declaration file named by ``LOOM_ETL_CONFIG``.
Names starting with ``_`` raise ``AttributeError`` as in any module; a public
name raises ``ConfigError`` when the variable is unset or the file declares no
ETL for it.
"""

from __future__ import annotations

from typing import Any

from loom.core.config import ConfigError
from loom.core.environment import process_variables
from loom.core.environment_variables import ETL_CONFIG_VARIABLE
from loom.prefect.deploy._yaml_etls import load_declaration


def __getattr__(attribute: str) -> Any:
    if attribute.startswith("_"):
        raise AttributeError(attribute)
    config_uri = process_variables.loom_variable(ETL_CONFIG_VARIABLE)
    if not config_uri:
        raise ConfigError(
            f"{ETL_CONFIG_VARIABLE} is not set; it must name the YAML file declaring "
            f"the ETL behind entrypoint attribute {attribute!r}"
        )
    return load_declaration(config_uri, attribute).build_flow(__file__)
