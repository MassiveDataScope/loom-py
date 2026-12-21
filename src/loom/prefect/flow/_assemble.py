"""Deploy-time flow assembly shared by every flow factory.

``etl_flow``, ``maintenance_flow`` and ``backfill_flow`` all read the same
per-flow YAML settings and produce the same artefact: a ``@prefect.flow``
decorated body with :class:`~loom.prefect._meta.ETLFlowMeta` attached for the
deployer. This module owns that boilerplate so a change to the decoration or
the metadata contract is made in exactly one place.
"""

from __future__ import annotations

import functools
import inspect
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Self, get_type_hints

import msgspec
import prefect

from loom.core.config.errors import ConfigError
from loom.core.environment import Environment
from loom.core.errors import InvalidValue, UnknownKey
from loom.prefect._config import RetryPolicy
from loom.prefect._flow_yaml import (
    extract_pool_config,
    extract_trigger,
    read_yaml,
    resolve_config_uri,
)
from loom.prefect._meta import LOOM_ETL_META_ATTR, ETLFlowMeta, FlowIdentity, FlowTrigger
from loom.prefect.flow._common import coerce_tags, prefect_flow_run_id
from loom.prefect.flow._hooks import make_notification_hooks, pause_schedule_on_failure
from loom.prefect.flow._run_name import RunNamePolicy
from loom.prefect.notify import Notifier, build_notifiers
from loom.prefect.observer._logging_bridge import log_bridge

_RUN_SETTINGS = ("retry", "run_key_field")
_INHERITABLE_TYPES: frozenset[Any] = frozenset({str, date, datetime})


@dataclass(frozen=True)
class FlowSettings:
    """Per-flow YAML settings consumed by :meth:`assemble`."""

    run_key_field: str | None
    schedule: dict[str, Any] | None
    raw_params: dict[str, Any]
    pool_config: dict[Environment, dict[str, Any]]
    tags: tuple[str, ...]
    notifiers: tuple[Notifier, ...]
    retry_policy: RetryPolicy
    trigger: FlowTrigger | None = None

    @classmethod
    def from_yaml(cls, config_path: str, *, flow_kind: str | None = None) -> Self:
        """Read the settings of a per-flow YAML.

        Args:
            config_path: Path or URI of the YAML.
            flow_kind: Name of a kind of flow that takes neither ``retry`` nor
                ``run_key_field``; ``None`` for a flow that takes both.

        Raises:
            ConfigError: When the file cannot be read, when it sets a key the
                *flow_kind* does not take, or as :meth:`from_mapping`.
        """
        raw_cfg = read_yaml(config_path)
        if flow_kind is not None:
            for key in _RUN_SETTINGS:
                if key in raw_cfg:
                    raise ConfigError(f"{flow_kind} flows do not take {key}; remove it")
        return cls.from_mapping(raw_cfg)

    @classmethod
    def from_mapping(cls, raw_cfg: Mapping[str, Any]) -> Self:
        """Read the settings of an already-loaded per-flow YAML.

        Args:
            raw_cfg: Top-level mapping of the document.

        Raises:
            ConfigError: When it has ``correlation_field``, the former name of
                ``run_key_field``, ``environments`` names an unknown environment, or
                ``retry`` is not valid.
            TypeError: When a value has the wrong type.
            ValueError: When another block is not valid.
        """
        if "correlation_field" in raw_cfg:
            raise ConfigError("correlation_field is now run_key_field; rename the key")
        return cls(
            run_key_field=raw_cfg.get("run_key_field"),
            schedule=raw_cfg.get("schedule"),
            raw_params=dict(raw_cfg.get("params") or {}),
            pool_config=extract_pool_config(raw_cfg),
            tags=coerce_tags(raw_cfg.get("tags")),
            notifiers=build_notifiers(raw_cfg.get("notifications"), aws=raw_cfg.get("aws")),
            retry_policy=RetryPolicy.from_mapping(raw_cfg.get("retry")),
            trigger=extract_trigger(raw_cfg),
        )

    def check_trigger(self, params_type: type[msgspec.Struct], *, name: str) -> None:
        """Refuse a trigger that inherits a parameter it cannot carry.

        The trigger passes each value as text, so it can inherit only a field
        declared exactly ``str``, ``date`` or ``datetime``; an optional one is
        refused too. Settings without a trigger pass.

        Args:
            params_type: Struct the flow's parameters decode into.
            name: Flow name, quoted in the error message.

        Raises:
            KeyError: When an inherited parameter is not a field of *params_type*.
            ValueError: When it is not declared ``str``, ``date`` or ``datetime``.
        """
        if self.trigger is None:
            return
        fields = {field.name for field in msgspec.structs.fields(params_type)}
        hints = get_type_hints(params_type)
        for param in self.trigger.inherit_params:
            if param not in fields:
                raise UnknownKey(
                    f"flow {name!r}: trigger.inherit_params names {param!r}, "
                    f"not a field of {params_type.__name__}"
                )
            if hints.get(param) not in _INHERITABLE_TYPES:
                raise InvalidValue(
                    f"flow {name!r}: trigger.inherit_params names {param!r}, declared "
                    f"{hints.get(param)!r}; the trigger passes values as text, so only "
                    "str, date and datetime fields can be inherited"
                )

    def assemble(
        self,
        *,
        identity: FlowIdentity,
        body: Callable[..., None],
        signature: inspect.Signature,
        params_type: type[msgspec.Struct],
        config_path: str,
        source_file: str,
        run_key_field: str | None = None,
        launch_run_key: bool = False,
        retries: int | None = None,
        retry_delay_seconds: int | None = None,
    ) -> Any:
        """Decorate *body* as a Prefect flow and attach the deployer metadata.

        Args:
            identity: Prefect flow name and deployment name.
            body: The ``**kwargs`` flow-body callable produced by a factory.
            signature: Synthesised ``inspect.Signature`` exposed to Prefect.
            params_type: Struct the flow's parameters decode into.
            config_path: Path or URI of the per-flow YAML. A local path is
                resolved into the metadata; a cloud URI is recorded verbatim.
            source_file: ``__file__`` of the user's flow module.
            run_key_field: Parameter whose value names the run, or ``None`` to
                name it after its scheduled start.
            launch_run_key: Whether the flow takes a ``run_key`` parameter that names
                the run.
            retries: Prefect flow retries; ``None`` disables retries.
            retry_delay_seconds: Delay before a retry, which the flow process waits
                for, so its container stays up meanwhile.

        A failed run pauses the deployment's schedules and notifies; a crashed
        run only notifies, through ``on_crashed``, since a crash is usually the
        infrastructure's. The hooks run in the flow process: a crash that kills
        it, or one before the flow loads, notifies nothing.

        Returns:
            The ``@prefect.flow``-decorated callable with ``__loom_etl_meta__``
            attached at :data:`~loom.prefect._meta.LOOM_ETL_META_ATTR`.

        Raises:
            KeyError: When the trigger inherits a parameter *params_type* does
                not declare.
            ValueError: When an inherited parameter is not ``str``, ``date`` or
                ``datetime``.
        """
        self.check_trigger(params_type, name=identity.label)
        safe_name = identity.attribute

        @functools.wraps(body)
        def bridged_body(**kwargs: Any) -> None:
            with log_bridge(prefect_flow_run_id()):
                body(**kwargs)

        flow_body: Any = bridged_body
        flow_body.__signature__ = signature
        flow_body.__name__ = safe_name
        flow_body.__qualname__ = safe_name

        failure_hooks, completion_hooks, crash_hooks = make_notification_hooks(
            identity, self.notifiers
        )
        decorated = prefect.flow(
            name=identity.flow,
            flow_run_name=RunNamePolicy(run_key_field, launch_run_key=launch_run_key),
            retries=retries,
            retry_delay_seconds=retry_delay_seconds,
            validate_parameters=False,
            on_failure=[pause_schedule_on_failure, *failure_hooks],
            on_completion=completion_hooks or None,
            on_crashed=crash_hooks or None,
        )(flow_body)
        setattr(
            decorated,
            LOOM_ETL_META_ATTR,
            ETLFlowMeta(
                name=identity.flow,
                deployment=identity.deployment,
                config_path=resolve_config_uri(config_path),
                source_file=str(Path(source_file).resolve()),
                run_key_field=run_key_field,
                schedule=self.schedule,
                raw_params=self.raw_params,
                pool_config=self.pool_config,
                tags=self.tags,
                trigger=self.trigger,
            ),
        )
        return decorated


__all__ = ["FlowSettings"]
