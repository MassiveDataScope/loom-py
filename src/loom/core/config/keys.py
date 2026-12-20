"""Canonical configuration section keys used across bootstrap layers."""

from __future__ import annotations

from enum import StrEnum
from typing import Final

INTERPOLATION = "${"

FASTAPI_ENTRY: Final = "fastapi"
"""Value of ``app.entry`` that serves the application over HTTP with FastAPI."""


class ConfigSection(StrEnum):
    """YAML section keys consumed by :func:`~loom.core.config.loader.section`.

    Using ``StrEnum`` keeps references typo-proof while remaining compatible
    with any API that expects plain ``str`` section identifiers.

    Example::

        cfg = section(raw, ConfigSection.CELERY, CeleryConfig)
    """

    APP = "app"
    APP_REST = "app.rest"
    APP_REST_AUTH = "app.rest.auth"
    AI = "ai"
    AWS = "aws"
    CACHE = "cache"
    CELERY = "celery"
    KAFKA = "kafka"
    MONGO = "mongo"
    SQL = "sql"
    SQS = "sqs"
    STORAGE = "storage"
    STORES = "stores"
    STORES_SETTINGS = "stores.settings"
    STREAMING = "streaming"
    STREAMING_RUNTIME = "streaming.runtime"
    STREAMING_SINKS = "streaming.sinks"
    OBSERVABILITY = "observability"
    JOBS = "jobs"
    SECRETS = "secrets"
    SERVICES = "services"
