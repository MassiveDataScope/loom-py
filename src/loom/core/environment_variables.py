"""The environment variables loom reads from the host, by name.

Every process variable loom reads is named here and nowhere else: the
environment selector, the configuration override prefix, the configuration
paths and the two variables the AWS Lambda runtime sets about the function.
:mod:`loom.core.environment` reads them. This module imports nothing but
:mod:`typing`, and must stay that way: the ``loom_isolation`` pytest plugin
loads it before coverage starts, so whatever it imported would show as
unmeasured.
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
"""Database URL ``loom schema bootstrap`` installs the guard with."""

VERIFY_URL_VARIABLE: Final = "LOOM_VERIFY_URL"
"""Database URL ``loom schema verify`` reads the catalogue with."""

MIGRATOR_URL_VARIABLE: Final = "LOOM_MIGRATOR_URL"
"""Database URL ``loom schema audit drop-expired`` drops a partition with."""

DB_PASSWORD_PREFIX: Final = "LOOM_DB_PASSWORD_"
"""Prefix of the variables holding a database login's password, by upper-case login."""
