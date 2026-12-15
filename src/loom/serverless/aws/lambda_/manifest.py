"""The deploy manifest: what each function of ``lambda.functions`` needs deployed.

``loom deploy manifest`` prints it for a deployment tool. It resolves no
secret, parameter or variable: a ``${secrets:...}`` or ``${ssm:...}``
placeholder appears by the name of the secret or parameter.
"""

from __future__ import annotations

import re
from collections.abc import Iterator, Mapping
from typing import Any, Final

import msgspec

from loom.composition.project import Project
from loom.core.config import ConfigError
from loom.core.config.convert import dump_config
from loom.core.config.keys import INTERPOLATION
from loom.core.config.loader import config_strings
from loom.core.config.resolver import fetched_name, referenced
from loom.core.model import LoomFrozenStruct
from loom.jobs.aws.queue import QueueConfig
from loom.rest.selection import UncomposableDeclaration
from loom.serverless.aws.lambda_.functions import (
    DEFAULT_MAXIMUM_EVENT_AGE_S,
    DEFAULT_MAXIMUM_RETRY_ATTEMPTS,
    Architecture,
    EventTrigger,
    HttpTrigger,
    JobsTrigger,
    LambdaConfig,
    LambdaFunction,
    SnsTrigger,
    source_of,
)
from loom.serverless.aws.lambda_.interfaces import HttpFunction
from loom.serverless.aws.lambda_.trigger_jobs import TriggerJobs

MANIFEST_VERSION: Final = 4
"""Version of the manifest's schema; a change a consumer must handle bumps it."""

_HANDLER: Final = re.compile(r"[A-Za-z_][\w.]*\.\w+", re.ASCII)
_FUNCTION: Final = re.compile(r"[A-Za-z_]\w*", re.ASCII)
_RESOLVERS: Final = ("secrets", "ssm")
_MAPPING_KEYS: Final = ("batch_size", "batching_window_s", "max_concurrency")


class FunctionManifest(LoomFrozenStruct, frozen=True, kw_only=True):
    """What triggers one function, what the deployment gives it, and the names it resolves."""

    source: str
    via: str | None
    memory_mb: int | None
    timeout_s: int | None
    architecture: Architecture | None
    ephemeral_storage_mb: int | None
    log_retention_days: int | None
    event: dict[str, Any]
    secrets: tuple[str, ...]
    ssm_parameters: tuple[str, ...]


class DeployManifest(LoomFrozenStruct, frozen=True, kw_only=True):
    """Every function a configuration deploys, for one environment."""

    manifest_version: int
    environment: str
    handler: str
    code_path: str
    queues: dict[str, QueueConfig]
    functions: dict[str, FunctionManifest]

    @classmethod
    def from_project(cls, project: Project, function: str | None = None) -> DeployManifest:
        """The manifest of every function of ``lambda.functions``, or of *function* alone.

        The application's REST declarations are read once, before any
        function, as every function reads them when it starts; HTTP functions
        list the routes their trigger and ``app.rest.disable_routes`` select.
        Repository contracts are checked when the function starts.

        Args:
            project: The configuration as written, from ``Project.as_written``;
                its scan of ``app.packages`` is the only one.
            function: The one function to describe; every function by default.

        Raises:
            ConfigError: When ``lambda.handler`` is missing or malformed, no
                function is declared, a function or a placeholder cannot be
                named, a section the functions read is misdeclared, an event
                trigger names a job startup would refuse, a REST declaration
                is invalid (reported against ``app.rest``), or an HTTP route
                selection is invalid (reported against its function).
        """
        ctx = project.config
        declared = LambdaConfig.declared_in(ctx)
        handler = _literal("lambda.handler", declared.handler)
        if not _HANDLER.fullmatch(handler):
            raise ConfigError(f"lambda.handler {handler!r} must be 'module.attribute'")
        deployed = declared.deployed_functions(function)
        queues = declared.consumed_queues(QueueConfig.declared_in(ctx))
        for queue, config in queues.items():
            _literal(f"sqs.queues.{queue}.url", config.url)
        if declared.has_job_triggers:
            TriggerJobs.from_jobs(project.discovered.jobs).check(declared)
        builder = _ManifestBuilder(project, declared, queues)
        return cls(
            manifest_version=MANIFEST_VERSION,
            environment=str(project.environment),
            handler=handler,
            code_path=project.app.code_path,
            queues=queues,
            functions={name: builder.function(name, found) for name, found in deployed.items()},
        )


class _ManifestBuilder:
    """Describe functions from one validated project and deployment configuration.

    The application's REST declarations are read once, when the builder is
    made, as every function reads them when it starts.

    Raises:
        ConfigError: A REST declaration is invalid, reported against
            ``app.rest declarations``.
    """

    def __init__(
        self,
        project: Project,
        declared: LambdaConfig,
        queues: Mapping[str, QueueConfig],
    ) -> None:
        from loom.rest.discovery import RestRoutes

        self._project = project
        self._declared = declared
        self._document = project.config.document()
        self._queues = queues
        with UncomposableDeclaration.at("app.rest declarations"):
            self._routes = RestRoutes(project)

    def function(self, name: str, function: LambdaFunction) -> FunctionManifest:
        """Describe the function *name* and the resources its trigger uses."""
        if not _FUNCTION.fullmatch(name):
            raise ConfigError(f"lambda.functions.{name} must be named by a Python identifier")
        trigger = function.trigger
        event: dict[str, Any]
        if isinstance(trigger, HttpTrigger):
            with UncomposableDeclaration.at(f"lambda.functions.{name}"):
                event = self._http_event(name)
        elif isinstance(trigger, EventTrigger) and not trigger.is_queued:
            event = self._direct_event(trigger)
        else:
            event = self._queue_event(name, trigger)
        secrets, parameters = self._references(name)
        return FunctionManifest(
            source=source_of(trigger),
            via=trigger.via if isinstance(trigger, EventTrigger) else None,
            memory_mb=function.memory_mb,
            timeout_s=function.timeout_s,
            architecture=function.architecture,
            ephemeral_storage_mb=function.ephemeral_storage_mb,
            log_retention_days=function.log_retention_days,
            event=event,
            secrets=secrets,
            ssm_parameters=parameters,
        )

    def _queue_event(self, name: str, trigger: JobsTrigger | EventTrigger) -> dict[str, Any]:
        """The key of ``sqs.queues`` the function consumes and its event source mapping.

        The queue needs a dead-letter queue, where failed messages end. A queued
        event trigger adds its ``job`` and ``identity``; an sns one,
        ``raw_message_delivery: false``, which its subscription must keep.
        """
        queue = trigger.queue
        assert queue is not None
        if queue.name not in self._queues:
            declared = ", ".join(sorted(self._queues)) or "none"
            raise ConfigError(
                f"lambda.functions.{name}.trigger.queue.name must name the queue it consumes, "
                f"a key of sqs.queues (declared: {declared})"
            )
        event: dict[str, Any] = {"queue": queue.name}
        event.update({key: getattr(queue, key) for key in _MAPPING_KEYS})
        event["report_batch_item_failures"] = True
        event["dead_letter_required"] = True
        if isinstance(trigger, EventTrigger):
            written = msgspec.to_builtins(trigger)
            event["job"] = written["job"]
            event["identity"] = written["identity"]
        if isinstance(trigger, SnsTrigger):
            event["raw_message_delivery"] = False
        return event

    @staticmethod
    def _direct_event(trigger: EventTrigger) -> dict[str, Any]:
        """The job a direct trigger runs for each event, the identity it runs as, its retries.

        The asynchronous invocation requires an on-failure destination.
        """
        written = msgspec.to_builtins(trigger)
        retries = trigger.maximum_retry_attempts
        age = trigger.maximum_event_age_s
        return {
            "job": written["job"],
            "identity": written["identity"],
            "on_failure": {
                "maximum_retry_attempts": DEFAULT_MAXIMUM_RETRY_ATTEMPTS
                if retries is None
                else retries,
                "maximum_event_age_s": DEFAULT_MAXIMUM_EVENT_AGE_S if age is None else age,
            },
        }

    def _http_event(self, name: str) -> dict[str, Any]:
        """Publish the routes and masked authentication the HTTP function serves.

        Each route says whether it is ``public``, as its declaration does, so a
        gateway authorizer can skip it.
        """
        served = HttpFunction.from_config(self._project.config, name, self._declared)
        published = self._routes.select_routes(served.select).published_routes
        routes = sorted(published, key=lambda keyed: (keyed.key.full_path, keyed.key.method))
        return {
            "routes": [
                {
                    "method": keyed.key.method,
                    "path": keyed.key.full_path,
                    "public": keyed.route.public,
                }
                for keyed in routes
            ],
            "auth": dump_config(served.written_auth(self._project.config)),
        }

    def _references(self, name: str) -> tuple[tuple[str, ...], tuple[str, ...]]:
        """The secret and parameter names function *name* resolves, the other functions' left out.

        Raises:
            ConfigError: When a placeholder nests another, or names a wildcard.
        """
        found: dict[str, set[str]] = {resolver: set() for resolver in _RESOLVERS}
        for path, text in self._function_strings(name):
            try:
                references = referenced(text, _RESOLVERS)
            except ConfigError as exc:
                raise ConfigError(f"{'.'.join(path)} {exc}") from exc
            for resolver, keys in references.items():
                found[resolver].update(fetched_name(key) for key in keys)
        for reference in sorted(found["secrets"] | found["ssm"]):
            if "*" in reference or "?" in reference:
                raise ConfigError(
                    f"the secret or parameter {reference!r} holds a wildcard, '*' or '?'"
                )
        return tuple(sorted(found["secrets"])), tuple(sorted(found["ssm"]))

    def _function_strings(self, name: str) -> Iterator[tuple[tuple[str, ...], str]]:
        """Yield project strings and paths visible to the named function."""
        for path, text in config_strings(self._document):
            if path[:2] == ("lambda", "functions") and path[2:3] != (name,):
                continue
            yield path, text


def _literal(key: str, value: str | None) -> str:
    if value is None:
        raise ConfigError(f"{key} is missing: the manifest names it")
    if INTERPOLATION in value:
        raise ConfigError(f"{key} must be written as a value, not a placeholder")
    return value


__all__ = ["MANIFEST_VERSION", "DeployManifest", "FunctionManifest"]
