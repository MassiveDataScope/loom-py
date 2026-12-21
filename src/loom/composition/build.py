"""The fixed recipe that composes an application from configuration."""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, TypeVar, overload

from loom.composition.project import Project
from loom.composition.recipe import ServiceRuntime
from loom.core.config import ConfigResolver
from loom.core.environment import Environment

if TYPE_CHECKING:
    from loom.composition.recipe import Runtime
    from loom.core.plugins.entrypoints import InstalledEntryPoints

T = TypeVar("T")


@overload
def create_app(
    *config_paths: str,
    runtime: Runtime[T],
    config_dir: str | None = None,
    environment: Environment | str | None = None,
    code_path: str | None = None,
    resolvers: Sequence[ConfigResolver] = (),
    installed: InstalledEntryPoints | None = None,
) -> T: ...


@overload
def create_app(
    *config_paths: str,
    runtime: None = None,
    config_dir: str | None = None,
    environment: Environment | str | None = None,
    code_path: str | None = None,
    resolvers: Sequence[ConfigResolver] = (),
    installed: InstalledEntryPoints | None = None,
) -> object: ...


def create_app(
    *config_paths: str,
    runtime: Runtime[object] | None = None,
    config_dir: str | None = None,
    environment: Environment | str | None = None,
    code_path: str | None = None,
    resolvers: Sequence[ConfigResolver] = (),
    installed: InstalledEntryPoints | None = None,
) -> object:
    """Compose an application from configuration and mount *runtime*'s transport on it.

    Args:
        *config_paths: YAML files merged left to right; exclusive with *config_dir*.
        runtime: The transport, and how it wants the application composed;
            ``app.entry`` picks it when omitted: ``fastapi``, ``lambda`` or the
            name of a service under ``services``.
            A :class:`~loom.composition.ServiceRuntime` names the service the
            configuration loads for, whose secrets alone open.
        config_dir: Directory with ``base.yaml`` and the per-environment overlays;
            with no *config_paths* and no *config_dir*, ``LOOM_CONFIG_DIR`` or ``./config``.
        environment: Environment of the application; overrides ``LOOM_ENV``.
        code_path: Overrides ``app.code_path``, relative to the first config file.
        resolvers: Resolvers for ``${name:key}`` placeholders; the name
            ``secrets`` is loom's own and refused.
        installed: The entry points plugins resolve from; read from the environment when
            omitted. Add entries with ``InstalledEntryPoints.read().with_entries(...)``.
            An ``InstalledEntryPoints(...)`` built by hand is the whole set: loom's own
            store plugins and check sets are entry points too and are not added.

    Returns:
        What *runtime* binds: an ASGI app, a Celery app, a handler.

    Raises:
        ConfigError: When the configuration is incomplete or invalid.
        DeployCheckError: When a deploy check of level error fails in a
            deployed environment.
        ReservedBindingError: When an installer binds a framework-owned key.
    """
    project = Project.load(
        *config_paths,
        config_dir=config_dir,
        environment=environment,
        code_path=code_path,
        resolvers=resolvers,
        caller="create_app",
        installed=installed,
        service=runtime.service if isinstance(runtime, ServiceRuntime) else None,
    )
    return project.serve(runtime if runtime is not None else project.entry_runtime())
