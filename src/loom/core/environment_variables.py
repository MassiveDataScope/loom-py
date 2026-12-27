"""Names every host variable loom reads.

The environment selector, the configuration overrides and paths, the Spark,
spool and schema-command settings, the database password prefix and the two
variables the AWS Lambda runtime sets; :mod:`loom.core.environment` reads
them. This module imports nothing outside :mod:`typing`, so the
``loom_isolation`` plugin, loaded in every consumer's pytest run, does not pull
loom's configuration stack with it.
"""

from typing import Final

OWNED_VARIABLE_PREFIX: Final = "LOOM_"
"""Prefix of every variable loom owns."""

ENVIRONMENT_VARIABLE: Final = "LOOM_ENV"
"""Name of the variable selecting the environment."""

OVERRIDE_PREFIX: Final = "LOOM__"
"""Prefix of the variables overriding configuration keys."""

CONFIG_DIR_VARIABLE: Final = "LOOM_CONFIG_DIR"
"""Directory every entry point loads its configuration from when no path is given."""

STORAGE_CONFIG_VARIABLE: Final = "LOOM_STORAGE_CONFIG_PATH"
"""Storage configuration file or directory a Prefect flow run loads."""

ETL_CONFIG_VARIABLE: Final = "LOOM_ETL_CONFIG"
"""ETL declaration file a deployed YAML-declared flow is rebuilt from."""

SPOOL_DIR_VARIABLE: Final = "LOOM_SPOOL_DIR"
"""Directory the Polars streaming writer spools to."""

SPARK_IVY_DIR_VARIABLE: Final = "LOOM_SPARK_IVY_DIR"
"""Ivy cache directory of the Spark test session."""

SPARK_OFFLINE_VARIABLE: Final = "LOOM_SPARK_OFFLINE"
"""``1`` makes the Spark test session use only cached jars."""

LAMBDA_FUNCTION_VARIABLE: Final = "AWS_LAMBDA_FUNCTION_NAME"
"""Name of the function the AWS Lambda runtime runs; set only inside Lambda."""

LAMBDA_LOG_FORMAT_VARIABLE: Final = "AWS_LAMBDA_LOG_FORMAT"
"""Log format the AWS Lambda runtime is configured with: ``JSON`` or ``Text``."""

SUPERUSER_URL_VARIABLE: Final = "LOOM_SUPERUSER_URL"
"""Database URL ``loom schema bootstrap`` connects with: a superuser's for a guard."""

VERIFY_URL_VARIABLE: Final = "LOOM_VERIFY_URL"
"""Database URL ``loom schema verify`` reads the catalogue with."""

MIGRATOR_URL_VARIABLE: Final = "LOOM_MIGRATOR_URL"
"""Database URL ``loom schema audit drop-expired`` drops a partition with."""

DB_PASSWORD_PREFIX: Final = "LOOM_DB_PASSWORD_"  # noqa: S105
"""Prefix of the variables holding a database login's password, by upper-case login."""

HOST_SELECTORS: Final = frozenset(
    {ENVIRONMENT_VARIABLE, CONFIG_DIR_VARIABLE, STORAGE_CONFIG_VARIABLE, ETL_CONFIG_VARIABLE}
)
"""The variables that select the environment and configuration a process runs with."""

__all__ = [
    "CONFIG_DIR_VARIABLE",
    "DB_PASSWORD_PREFIX",
    "ENVIRONMENT_VARIABLE",
    "ETL_CONFIG_VARIABLE",
    "HOST_SELECTORS",
    "LAMBDA_FUNCTION_VARIABLE",
    "LAMBDA_LOG_FORMAT_VARIABLE",
    "MIGRATOR_URL_VARIABLE",
    "OVERRIDE_PREFIX",
    "OWNED_VARIABLE_PREFIX",
    "SPARK_IVY_DIR_VARIABLE",
    "SPARK_OFFLINE_VARIABLE",
    "SPOOL_DIR_VARIABLE",
    "STORAGE_CONFIG_VARIABLE",
    "SUPERUSER_URL_VARIABLE",
    "VERIFY_URL_VARIABLE",
]
