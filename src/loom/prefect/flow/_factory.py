"""Per-ETL Prefect flow factory."""

from __future__ import annotations

import inspect
import logging
from typing import Any

import msgspec

from loom.core.log_names import LogField
from loom.etl.deployment import DeploymentRunCoordinator, RunProgressStore
from loom.etl.pipeline import ETLPipeline
from loom.prefect._meta import DEFAULT_STORAGE_CONFIG_PATH, FlowIdentity
from loom.prefect.event import PrefectEvent, PrefectKey
from loom.prefect.flow._assemble import FlowSettings, load_flow_settings
from loom.prefect.flow._body import EtlFlowBody
from loom.prefect.flow._signature import synthesise_flow_signature

_log = logging.getLogger(__name__)

_NO_PROGRESS_REASON = (
    "the flow has retries and no progress_store: a retry repeats the steps that succeeded, "
    "and two runs of one run key at once delete each other's RUN_KEY temporaries"
)

_EXTRA_PARAMETERS = (
    inspect.Parameter(
        "correlation_id",
        inspect.Parameter.KEYWORD_ONLY,
        default=None,
        annotation=str | None,
    ),
    inspect.Parameter(
        "processes",
        inspect.Parameter.KEYWORD_ONLY,
        default=None,
        annotation=list[str] | None,
    ),
)


def etl_flow(
    *,
    name: str,
    pipeline: type[ETLPipeline[Any]],
    params_type: type[msgspec.Struct],
    config_path: str,
    source_file: str,
    storage_config_path: str = DEFAULT_STORAGE_CONFIG_PATH,
    progress_store: RunProgressStore | None = None,
    deployment: str | None = None,
) -> Any:
    """Build a per-ETL Prefect flow with a typed, synthesised signature.

    Args:
        name: Prefect flow name; operators see it verbatim in the UI.
        pipeline: ``ETLPipeline`` subclass to execute.
        params_type: ``msgspec.Struct`` (typically an ``ETLParams``
            subclass) whose fields become typed kwargs of the flow.
        config_path: Path to the per-ETL YAML (used at deploy-time for
            schedule + parameter defaults + work-pool job_variables) and
            for the ``retry`` policy.
        source_file: ``__file__`` of the user's module where this call
            occurs. Required so Prefect 3 ``from_source`` can find the
            flow on disk.
        storage_config_path: Path to the loom storage YAML the runner
            reads at flow-run time inside the container. Defaults to
            ``/app/config.yaml`` (the path baked into the image).
        progress_store: Optional :class:`~loom.etl.deployment.RunProgressStore` for
            cross-attempt resume. ``None`` keeps no progress: a retry starts from
            the first step, and a flow with retries logs a warning when it is built.
        deployment: Prefect deployment name, when several deployments
            group under the flow ``name``. ``None`` names the deployment
            ``name``, and the run key, run progress and entrypoint
            attribute stay those of a flow named ``name``.

    Returns:
        A ``@prefect.flow``-decorated callable. Discovery metadata is
        attached at ``__loom_etl_meta__``.

    Raises:
        ValueError: When ``name`` and ``deployment`` break a rule of
            :class:`~loom.prefect.FlowIdentity`.
        InvalidValue: When ``progress_store`` is given and two processes or
            steps of ``pipeline`` have one name.
        KeyError: When the ``correlation_field`` of the settings is not a field of
            ``params_type``.
    """
    return build_etl_flow(
        name=name,
        deployment=deployment,
        pipeline=pipeline,
        params_type=params_type,
        settings=load_flow_settings(config_path),
        config_path=config_path,
        source_file=source_file,
        storage_config_path=storage_config_path,
        progress_store=progress_store,
    )


def build_etl_flow(
    *,
    name: str,
    pipeline: type[ETLPipeline[Any]],
    params_type: type[msgspec.Struct],
    settings: FlowSettings,
    config_path: str,
    source_file: str,
    storage_config_path: str = DEFAULT_STORAGE_CONFIG_PATH,
    progress_store: RunProgressStore | None = None,
    deployment: str | None = None,
) -> Any:
    """Assemble the per-ETL flow from already-resolved settings.

    Args:
        name: Prefect flow name.
        pipeline: ``ETLPipeline`` subclass to execute.
        params_type: ``msgspec.Struct`` whose fields become flow kwargs.
        settings: Parsed per-flow settings (from a file or a mapping).
        config_path: Path or URI of the per-ETL YAML recorded in the metadata.
        source_file: ``__file__`` of the module Prefect loads the flow from.
        storage_config_path: Storage YAML path read at flow-run time.
        progress_store: Optional store for cross-attempt resume.
        deployment: Prefect deployment name; ``None`` names it ``name``.

    Returns:
        A ``@prefect.flow``-decorated callable with ``__loom_etl_meta__``.

    Raises:
        ValueError: When ``name`` and ``deployment`` break a rule of
            :class:`~loom.prefect.FlowIdentity`.
        InvalidValue: When ``progress_store`` is given and two processes or
            steps of ``pipeline`` have one name.
        KeyError: When the ``correlation_field`` of the settings is not a field of
            ``params_type``.
    """
    identity = FlowIdentity.named(name, deployment)
    if progress_store is None and settings.retry_policy.retries:
        _log.warning(
            PrefectEvent.RETRIES_WITHOUT_PROGRESS,
            extra={
                PrefectKey.FLOW: identity.flow,
                PrefectKey.DEPLOYMENT: identity.deployment,
                LogField.REASON: _NO_PROGRESS_REASON,
            },
        )
    flow_body = EtlFlowBody(
        coordinator=DeploymentRunCoordinator(
            identity=identity,
            pipeline=pipeline,
            params_type=params_type,
            run_key_field=settings.correlation_field,
            storage_config_path=storage_config_path,
            progress_store=progress_store,
        ),
        params_type=params_type,
    )
    return settings.assemble(
        identity=identity,
        body=flow_body.run,
        signature=synthesise_flow_signature(params_type, extra_parameters=_EXTRA_PARAMETERS),
        params_type=params_type,
        config_path=config_path,
        source_file=source_file,
        correlation_field=settings.correlation_field,
        retries=settings.retry_policy.retries,
        retry_delay_seconds=settings.retry_policy.delay_seconds,
    )


__all__ = ["etl_flow"]
