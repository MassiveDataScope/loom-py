"""Transport-neutral composition: the application, its resources and their lifecycle.

A runtime declares a :class:`Recipe`; :func:`create_app` composes the
:class:`Application` it asks for and lets the runtime mount its transport.
Nothing here imports an HTTP framework, the Celery worker or :mod:`loom.rest`,
but for one sanctioned reach-out: :func:`create_app` without a runtime imports
the one ``app.entry`` names, lazily, when it runs.
"""

from loom.composition._ai import AiWiring
from loom.composition._jobs import JobTransportContext
from loom.composition._sql import SqlWiring
from loom.composition.application import Application
from loom.composition.build import create_app
from loom.composition.errors import (
    ApplicationAlreadyOpenError,
    CompositionErrorCode,
    CompositionStateError,
    JobTransportError,
    ReservedBindingError,
)
from loom.composition.host import ApplicationHost, LoopHost
from loom.composition.project import Project
from loom.composition.recipe import Recipe, Runtime, ServiceRuntime
from loom.core.config.application import AppConfig

__all__ = [
    "Runtime",
    "ServiceRuntime",
    "AiWiring",
    "AppConfig",
    "Application",
    "ApplicationAlreadyOpenError",
    "ApplicationHost",
    "CompositionErrorCode",
    "CompositionStateError",
    "JobTransportContext",
    "JobTransportError",
    "LoopHost",
    "Project",
    "Recipe",
    "ReservedBindingError",
    "SqlWiring",
    "create_app",
]
