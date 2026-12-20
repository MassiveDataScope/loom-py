"""Per-ETL Prefect flow factory."""

from __future__ import annotations

import inspect
import logging
from dataclasses import dataclass
from typing import Any

import msgspec

from loom.core.log_names import LogField
from loom.etl.deployment import DeploymentRunCoordinator, RunProgressStore
from loom.etl.pipeline import ETLPipeline
from loom.prefect._meta import DEFAULT_STORAGE_CONFIG_PATH, FlowIdentity
from loom.prefect.event import PrefectEvent, PrefectKey
from loom.prefect.flow._assemble import FlowSettings
from loom.prefect.flow._body import EtlFlowBody
from loom.prefect.flow._signature import synthesise_flow_signature

_log = logging.getLogger(__name__)

_NO_PROGRESS_REASON = (
    "the flow has retries and no progress_store: a retry repeats the steps that succeeded, "
    "and two runs of one run key at once delete each other's RUN_KEY temporaries"
)

_EXTRA_PARAMETERS = (
    inspect.Parameter(
        "run_key",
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


@dataclass(frozen=True, slots=True, kw_only=True)
class EtlFlowDefinition:
    """What one ETL flow is built from, wherever its settings were read.

    Args:
        identity: Flow and deployment names.
        pipeline: ``ETLPipeline`` subclass to execute.
        params_type: ``msgspec.Struct`` whose fields become flow kwargs.
        settings: Parsed per-flow settings.
        config_path: Path or URI of the per-ETL YAML recorded in the metadata.
        source_file: ``__file__`` of the module Prefect loads the flow from.
        storage_config_path: Storage YAML path read at flow-run time.
        progress_store: Optional store for cross-attempt resume.
    """

    identity: FlowIdentity
    pipeline: type[ETLPipeline[Any]]
    params_type: type[msgspec.Struct]
    settings: FlowSettings
    config_path: str
    source_file: str
    storage_config_path: str = DEFAULT_STORAGE_CONFIG_PATH
    progress_store: RunProgressStore | None = None

    def build(self) -> Any:
        """Return the ``@prefect.flow``-decorated callable with ``__loom_etl_meta__``.

        Raises:
            InvalidValue: When there is a progress store and two processes or
                steps of the pipeline have one name.
            KeyError: When the ``run_key_field`` of the settings, or a parameter
                its trigger inherits, is not a field of the params type.
            ValueError: When the params type has a field named like a parameter of
                the flow (``env``, ``run_key``, ``processes``), or the trigger
                inherits a field it cannot carry.
        """
        self._warn_of_retries_without_progress()
        settings = self.settings
        flow_body = EtlFlowBody(
            coordinator=DeploymentRunCoordinator(
                identity=self.identity,
                pipeline=self.pipeline,
                params_type=self.params_type,
                run_key_field=settings.run_key_field,
                storage_config_path=self.storage_config_path,
                progress_store=self.progress_store,
            ),
            params_type=self.params_type,
        )
        return settings.assemble(
            identity=self.identity,
            body=flow_body.run,
            signature=self.signature_of(self.params_type),
            params_type=self.params_type,
            config_path=self.config_path,
            source_file=self.source_file,
            run_key_field=settings.run_key_field,
            retries=settings.retry_policy.retries,
            retry_delay_seconds=settings.retry_policy.delay_seconds,
        )

    @staticmethod
    def signature_of(params_type: type[msgspec.Struct]) -> inspect.Signature:
        """Return the parameters of an ETL flow over *params_type*.

        Raises:
            InvalidValue: When the params type has a field named ``env``,
                ``run_key`` or ``processes``.
        """
        return synthesise_flow_signature(params_type, extra_parameters=_EXTRA_PARAMETERS)

    def _warn_of_retries_without_progress(self) -> None:
        if self.progress_store is not None or not self.settings.retry_policy.retries:
            return
        _log.warning(
            PrefectEvent.RETRIES_WITHOUT_PROGRESS,
            extra={
                PrefectKey.FLOW: self.identity.flow,
                PrefectKey.DEPLOYMENT: self.identity.deployment,
                LogField.REASON: _NO_PROGRESS_REASON,
            },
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
            :class:`~loom.prefect.FlowIdentity`, or as
            :meth:`EtlFlowDefinition.build`.
        InvalidValue: When ``progress_store`` is given and two processes or
            steps of ``pipeline`` have one name.
        ConfigError: When the YAML cannot be read, or has the former key
            ``correlation_field``.
        KeyError: When the ``run_key_field`` of the settings, or a parameter its
            trigger inherits, is not a field of ``params_type``.
    """
    return EtlFlowDefinition(
        identity=FlowIdentity.named(name, deployment),
        pipeline=pipeline,
        params_type=params_type,
        settings=FlowSettings.from_yaml(config_path),
        config_path=config_path,
        source_file=source_file,
        storage_config_path=storage_config_path,
        progress_store=progress_store,
    ).build()


__all__ = ["EtlFlowDefinition", "etl_flow"]
