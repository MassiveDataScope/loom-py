"""Register one Prefect deployment per ETL, from a flows package or from YAML."""

from __future__ import annotations

import importlib
import os
import pkgutil
import sys
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, replace
from pathlib import Path
from types import ModuleType
from typing import Any

from prefect import Flow
from prefect.client.schemas.objects import ConcurrencyLimitConfig, ConcurrencyLimitStrategy
from prefect.events import DeploymentEventTrigger
from prefect.exceptions import ScriptError
from prefect.utilities.importtools import load_script_as_module

from loom.core.config import ConfigError
from loom.core.environment import Environment, process_variables
from loom.core.environment_variables import ETL_CONFIG_VARIABLE
from loom.core.errors import InvalidType, InvalidValue
from loom.prefect._meta import LOOM_ETL_META_ATTR, ETLFlowMeta, FlowTrigger
from loom.prefect.deploy import entrypoint
from loom.prefect.deploy._schedule import build_cron_schedule
from loom.prefect.deploy._yaml_etls import ETLDeclaration, read_declarations

_ONE_RUN_AT_A_TIME = ConcurrencyLimitConfig(
    limit=1, collision_strategy=ConcurrencyLimitStrategy.ENQUEUE
)


def discover_and_deploy_etls(
    *,
    flows_package: str | None = None,
    config: str | None = None,
    work_pool: str = "loom-fargate",
    env: Environment | str | None = None,
) -> list[str]:
    """Register one Prefect Deployment per ETL.

    ETLs come either from ``flows_package`` (one module per ETL calling
    ``etl_flow``) or from ``config`` (YAML declarations rebuilt at run time
    through :mod:`loom.prefect.deploy.entrypoint`). Each deployment targets
    ``work_pool`` (an ECS-typed pool in production, a docker-typed pool in
    local work) and carries the per-ETL ``job_variables`` from the YAML's
    ``environments.<env>`` block. Each deployment records the environment
    as its ``env`` parameter; a run confirms it against the worker's
    ``LOOM_ENV`` and fails on a worker in another environment.
    A deployment runs once at a time; the runs that arrive meanwhile queue.

    The ``config`` path exports ``LOOM_ETL_CONFIG`` in the process
    environment around each ``from_source`` call, so it is not thread-safe.

    Args:
        flows_package: Dotted package containing one module per ETL.
        config: Local path, cloud URI or glob of ETL declaration files.
        work_pool: Prefect work pool name. Default matches the production
            ECS pool; override with ``loom-docker`` for local work.
        env: Environment to deploy for: picks ``environments.<env>`` from
            each ETL's YAML. ``None`` resolves it like any loom process
            (``LOOM_ENV``, else production).

    Returns:
        List of deployment ids.

    Raises:
        ValueError: When both or neither of ``flows_package`` and ``config``
            are given, when ``flows_package`` is not a package, or when one of
            its flows has no work pool for ``env``, has a source file that
            cannot be imported or is not exposed under its attribute name, as
            :func:`deploy_flow` checks; raised before any deployment is
            registered.
        ConfigError: When ``env`` names no environment, a ``schedule`` is not
            valid, or a declaration in ``config`` is invalid or sets
            ``LOOM_ETL_CONFIG`` under ``job_variables.env``; raised before
            any deployment is registered.
    """
    if (flows_package is None) == (config is None):
        raise InvalidValue("pass exactly one of flows_package= or config=")
    environment = Environment.resolve(env)
    if flows_package is not None:
        return _deploy_package(flows_package, work_pool, environment)
    declarations = read_declarations(str(config))
    flows = [declaration.build_flow(entrypoint.__file__) for declaration in declarations]
    plans = [
        _DeploymentPlan.resolve(getattr(flow, LOOM_ETL_META_ATTR), work_pool, environment)
        for flow in flows
    ]
    return [
        plan.deploy_declaration(declaration, flow)
        for plan, declaration, flow in zip(plans, declarations, flows, strict=True)
    ]


def deploy_flow(
    flow: Flow[..., Any],
    *,
    env: Environment | str | None = None,
    work_pool: str | None = None,
) -> str:
    """Register the Prefect Deployment of one flow built by a loom flow factory.

    Registers exactly what :func:`discover_and_deploy_etls` registers for the
    same flow found in a ``flows_package``: the deployment takes the flow's
    name, tags, default parameters, schedule and trigger, and the work-pool
    settings of ``environments.<env>`` in its YAML, and it runs once at a
    time, queueing the rest. Use it when the flows
    are not one module attribute per ETL, for instance built on demand by a
    module ``__getattr__``, or to deploy a single ETL by name.

    The deployment's entrypoint is ``<source_file>:<attribute>``, with
    ``source_file`` taken relative to the ``working_dir`` job variable
    (``/app/src`` by default) and ``attribute`` the flow name with hyphens
    replaced by underscores; for a deployment not named after its flow,
    ``<flow>__<deployment>`` with hyphens replaced. The worker rebuilds the
    flow by importing that attribute, so ``deploy_flow`` checks the module
    exposes it, through a plain attribute or a module ``__getattr__``, before
    registering. The module already imported from ``source_file`` is used;
    otherwise the file is imported the way the worker imports it, running its
    top level.

    Args:
        flow: A flow returned by :func:`~loom.prefect.etl_flow`,
            :func:`~loom.prefect.backfill_flow` or
            :func:`~loom.prefect.maintenance_flow`.
        env: Environment to deploy for: picks ``work_pool`` and
            ``job_variables`` from ``environments.<env>`` of the flow's YAML
            and becomes the deployment's ``env`` parameter. ``None`` resolves
            it like any loom process (``LOOM_ENV``, else production).
        work_pool: Prefect work pool name, used when the YAML sets no
            ``work_pool`` for ``env``.

    Returns:
        The deployment id.

    Raises:
        TypeError: When ``flow`` was not built by a loom flow factory.
        ValueError: When ``flow`` was built from a YAML declaration, which
            ``discover_and_deploy_etls(config=...)`` deploys.
        ConfigError: When ``env`` names no environment, or the ``schedule`` of
            the YAML is not valid.
        ValueError: When neither ``work_pool`` nor the YAML names a work pool
            for ``env``, when ``source_file`` cannot be imported, or when it
            does not expose the flow under its attribute name.

    Example::

        from loom.prefect import deploy_flow, etl_flow

        daily_orders = etl_flow(name="daily-orders", ...)
        deployment_id = deploy_flow(daily_orders, env="local", work_pool="loom-docker")
    """
    meta = getattr(flow, LOOM_ETL_META_ATTR, None)
    if not isinstance(meta, ETLFlowMeta):
        raise InvalidType(
            "deploy_flow() takes a flow built by etl_flow, backfill_flow or "
            "maintenance_flow; the flow passed carries no loom ETL metadata."
        )
    if os.path.realpath(meta.source_file) == os.path.realpath(entrypoint.__file__):
        raise InvalidValue(
            f"deploy_flow() cannot deploy {meta.identity.label!r}: it was built from a YAML "
            f"declaration; deploy it with discover_and_deploy_etls(config=...)."
        )
    plan = _DeploymentPlan.resolve(meta, work_pool, Environment.resolve(env))
    plan.check_exposed()
    return plan.deploy_flow(flow)


def _source_module(source_file: str) -> ModuleType:
    """Return the module loaded from ``source_file``, importing it as the worker does."""
    loaded = _loaded_module_name(source_file)
    if loaded is not None:
        return sys.modules[loaded]
    try:
        return load_script_as_module(source_file)
    except ScriptError as exc:
        failed = _loaded_module_name(source_file)
        if failed is not None:
            del sys.modules[failed]
        raise InvalidValue("the flow source file is not an importable Python file") from exc


def _loaded_module_name(source_file: str) -> str | None:
    """Return the ``sys.modules`` key of the module loaded from ``source_file``.

    Paths are compared after resolving symlinks, so a module imported through
    a symlinked directory matches the file it resolves to.
    """
    source = os.path.realpath(source_file)
    for name, module in sys.modules.copy().items():
        module_file = getattr(module, "__file__", None)
        if module_file is not None and os.path.realpath(module_file) == source:
            return name
    return None


def _deploy_package(flows_package: str, work_pool: str, env: Environment) -> list[str]:
    pkg = importlib.import_module(flows_package)
    pkg_path = getattr(pkg, "__path__", None)
    if pkg_path is None:
        raise InvalidValue("flows_package must name a package")

    flows = list(_package_flows(flows_package, pkg_path))
    plans = [_DeploymentPlan.resolve(meta, work_pool, env) for _, meta in flows]
    for plan in plans:
        plan.check_exposed()
    return [plan.deploy_flow(flow) for (flow, _), plan in zip(flows, plans, strict=True)]


def _package_flows(
    flows_package: str, pkg_path: Iterable[str]
) -> Iterator[tuple[Any, ETLFlowMeta]]:
    """Yield each loom flow, with its metadata, of the modules of ``flows_package``."""
    for module_info in pkgutil.iter_modules(pkg_path):
        module = importlib.import_module(f"{flows_package}.{module_info.name}")
        for attr in vars(module).values():
            meta = getattr(attr, LOOM_ETL_META_ATTR, None)
            if meta is not None:
                yield attr, meta


@dataclass(frozen=True, slots=True)
class _DeploymentPlan:
    """An ETL deployment with its resolved work pool and registration settings."""

    meta: ETLFlowMeta
    work_pool: str
    working_dir: str
    image: str | None
    job_variables: dict[str, Any]
    environment: Environment
    schedule: Any | None

    @classmethod
    def resolve(cls, meta: ETLFlowMeta, work_pool: str | None, env: Environment) -> _DeploymentPlan:
        """Resolve the pool, image, job variables and schedule of ``meta`` for ``env``."""
        pool_env_config = meta.pool_config.get(env, {})
        resolved_pool = pool_env_config.get("work_pool") or work_pool
        if not resolved_pool:
            raise InvalidValue(
                f"no work pool for flow {meta.identity.label!r} in env {str(env)!r}: "
                f"pass work_pool= or set environments.{env}.work_pool in its YAML."
            )
        try:
            schedule = build_cron_schedule(meta.schedule)
        except (TypeError, ValueError) as exc:
            raise ConfigError(f"ETL {meta.identity.label!r}: schedule: {exc}") from exc
        job_variables = dict(pool_env_config.get("job_variables") or {})
        image = job_variables.pop("image", None)
        return cls(
            meta=meta,
            work_pool=resolved_pool,
            working_dir=job_variables.get("working_dir", "/app/src"),
            image=image,
            job_variables=job_variables,
            environment=env,
            schedule=schedule,
        )

    def check_exposed(self) -> None:
        """Refuse a flow the worker cannot import from ``self.meta.source_file``."""
        identity = self.meta.identity
        module = _source_module(self.meta.source_file)
        message = (
            f"the flow source file does not expose the flow {identity.label!r} as attribute "
            f"{identity.attribute!r}; the worker imports the flow from that attribute."
        )
        try:
            exposed = getattr(module, identity.attribute, None)
        except Exception as exc:
            raise InvalidValue(message) from exc
        exposed_meta = getattr(exposed, LOOM_ETL_META_ATTR, None)
        if not isinstance(exposed_meta, ETLFlowMeta) or exposed_meta.identity != identity:
            raise InvalidValue(message)

    def deploy_flow(self, flow_obj: Any) -> str:
        """Register one deployment of a flow defined in a user module.

        Prefect 3 quirk: ``Flow.deploy()`` does NOT accept an ``entrypoint``
        kwarg. For flows with synthesised signatures (our case — ``flow.fn``
        points back at this module), the canonical override is
        ``flow.from_source(source=..., entrypoint=...).deploy(image=..., ...)``.
        """
        sourced = flow_obj.from_source(
            source=self.working_dir,
            entrypoint=self._file_entrypoint(),
        )
        return self._register(sourced)

    def deploy_declaration(self, declaration: ETLDeclaration, flow_obj: Any) -> str:
        """Register the deployment of the flow built from a YAML declaration."""
        plan = self._with_recorded_env(declaration.config_uri)
        with process_variables.scoped_loom_variable(ETL_CONFIG_VARIABLE, declaration.config_uri):
            sourced = flow_obj.from_source(
                source=plan.working_dir,
                entrypoint=f"{entrypoint.__name__}.{declaration.attribute}",
            )
        return plan._register(sourced)

    def _with_recorded_env(self, config_uri: str) -> _DeploymentPlan:
        """Record the declaration file under ``job_variables.env`` for the worker."""
        user_env = self.job_variables.get("env") or {}
        env = {**user_env, ETL_CONFIG_VARIABLE: config_uri}
        return replace(self, job_variables={**self.job_variables, "env": env})

    def _register(self, sourced: Any) -> str:
        identity = self.meta.identity
        kwargs: dict[str, Any] = {
            "name": identity.deployment,
            "work_pool_name": self.work_pool,
            "build": False,
            "push": False,
            "tags": [*identity.tags, *self.meta.tags],
            "parameters": {**self.meta.raw_params, "env": self.environment.value},
            "job_variables": self.job_variables,
            "enforce_parameter_schema": False,
            "concurrency_limit": _ONE_RUN_AT_A_TIME,
        }
        if self.image is not None:
            kwargs["image"] = self.image
        if self.schedule is not None:
            kwargs["schedules"] = [self.schedule]
        if self.meta.trigger is not None:
            kwargs["triggers"] = [self._completion_trigger(self.meta.trigger)]
        return str(sourced.deploy(**kwargs))

    @staticmethod
    def _completion_trigger(trigger: FlowTrigger) -> DeploymentEventTrigger:
        """Start the deployment when a run of the upstream deployment completes.

        Each inherited parameter is rendered from the completed run's stored
        parameters, which loom records resolved, so placeholders arrive as dates.
        """
        inherited = {
            name: {
                "__prefect_kind": "jinja",
                "template": f"{{{{ flow_run.parameters['{name}'] }}}}",
            }
            for name in trigger.inherit_params
        }
        return DeploymentEventTrigger(
            expect={"prefect.flow-run.Completed"},
            match_related=[
                {"prefect.resource.role": "flow", "prefect.resource.name": trigger.upstream_flow},
                {
                    "prefect.resource.role": "deployment",
                    "prefect.resource.name": trigger.upstream_deployment,
                },
            ],
            parameters=inherited or None,
        )

    def _file_entrypoint(self) -> str:
        """Return ``<path relative to working_dir>:<flow attribute>``.

        The source file captured at factory time may live under a different
        absolute prefix on the deploy host, so the path is re-anchored on the
        ``working_dir`` name when ``relative_to`` fails.
        """
        flow_file = Path(self.meta.source_file)
        try:
            relative = flow_file.relative_to(Path(self.working_dir))
        except ValueError:
            parts = flow_file.parts
            anchor = next(
                (i for i, p in enumerate(parts) if p == Path(self.working_dir).name),
                None,
            )
            relative = Path(*parts[anchor + 1 :]) if anchor is not None else Path(flow_file.name)
        return f"{relative.as_posix()}:{self.meta.identity.attribute}"


__all__ = ["deploy_flow", "discover_and_deploy_etls"]
