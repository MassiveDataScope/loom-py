"""The deploy manifest: what each service needs deployed.

``loom deploy manifest`` prints it for a deployment tool. It resolves no
secret, parameter or variable: each secret a service opens, those it lists
and those the stores it opens read, appears by the name of the SSM parameter
or Secrets Manager secret that ``secrets`` writes it is kept in.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final, Literal

import msgspec

from loom.composition.project import Project
from loom.core.config import ConfigContext, ConfigError, ConfigSection
from loom.core.config.convert import dump_config
from loom.core.config.keys import INTERPOLATION
from loom.core.config.loader import convert_section
from loom.core.config.resolver import fetched_name
from loom.core.config.secret_reads import SecretOrigin
from loom.core.config.secrets import SecretSource, ServiceSecrets
from loom.core.errors import InternalError, InvalidValue
from loom.core.model import BaseModel, LoomFrozenStruct
from loom.core.model.introspection import ModelDeclaration
from loom.core.schema_names import schema_identifier, sql_identifier
from loom.core.stores.catalog import (
    BACKEND_KEY,
    BUCKET_KEY,
    DYNAMODB_BACKEND,
    S3_BACKEND,
    SETTINGS_KEY,
    SQLALCHEMY_BACKEND,
    StoreSpec,
)
from loom.core.stores.database import SchemaConfig, SchemaGroups, SchemaRoles, SchemaUser
from loom.http.login.config import DEFAULT_PATH, LoginRoute
from loom.jobs.aws.queue import QueueConfig
from loom.rest._selection import UncomposableDeclaration
from loom.serverless.aws.lambda_.interfaces import HttpService
from loom.serverless.aws.lambda_.services import (
    DEFAULT_MAXIMUM_EVENT_AGE_S,
    DEFAULT_MAXIMUM_RETRY_ATTEMPTS,
    Architecture,
    EventTrigger,
    HttpTrigger,
    JobsTrigger,
    RuntimeKind,
    Service,
    ServicesConfig,
    SnsTrigger,
    source_of,
)
from loom.serverless.aws.lambda_.trigger_jobs import ServiceJobs

_HANDLER: Final = re.compile(r"[A-Za-z_][\w.]*\.\w+", re.ASCII)
_CONFIG_REFERENCE: Final = re.compile(r"\$\{\s*([A-Za-z_][\w-]*(?:\.[\w-]+)*)\s*\}", re.ASCII)
_MAPPING_KEYS: Final = ("batch_size", "batching_window_s", "max_concurrency")
_S3_SCHEME: Final = "s3://"
_PUBLISHED_KEYS: Final = ("name", "roles", "groups", "database_users")


class RuntimeManifest(LoomFrozenStruct, frozen=True, kw_only=True):
    """Where one service runs, the code it runs and what the deployment gives it."""

    kind: RuntimeKind
    handler: str
    memory_mb: int | None
    timeout_s: int | None
    architecture: Architecture | None
    ephemeral_storage_mb: int | None
    log_retention_days: int | None


class ServiceManifest(LoomFrozenStruct, frozen=True, kw_only=True):
    """What runs one service, what triggers it, and the names it reaches and resolves."""

    runtime: RuntimeManifest
    source: str
    via: str | None
    event: dict[str, Any]
    stores: tuple[str, ...]
    jobs: tuple[str, ...]
    output_queues: tuple[str, ...]
    secrets: tuple[str, ...]
    ssm_parameters: tuple[str, ...]
    s3_objects: tuple[str, ...]


class KeyAttributeManifest(LoomFrozenStruct, frozen=True, kw_only=True):
    """One key attribute of a table: its stored name and DynamoDB type."""

    name: str
    type: Literal["S", "N"]


class TimeToLiveManifest(LoomFrozenStruct, frozen=True, kw_only=True):
    """The attribute whose epoch second DynamoDB's TTL reads."""

    attribute_name: str
    enabled: bool


class TableShapeManifest(LoomFrozenStruct, frozen=True, kw_only=True, omit_defaults=True):
    """The key and TTL of a DynamoDB table, named as the arguments of ``aws.dynamodb.Table``.

    ``range_key`` and ``ttl`` are left out of the document for a table without them.
    """

    hash_key: str
    range_key: str | None = None
    attributes: tuple[KeyAttributeManifest, ...]
    ttl: TimeToLiveManifest | None = None

    @classmethod
    def declared_by(cls, models: Sequence[type[BaseModel]]) -> TableShapeManifest | None:
        """Describe the table *models* share; ``None`` when they declare no shape.

        Raises:
            ConfigError: When a ``__table__`` does not fit its model, or the
                models differ in shape.
        """
        from loom.stores.dynamodb.table import DynamoDBTable

        shape = DynamoDBTable.require_one_shape(models)
        if shape is None:
            return None
        names = tuple(key.name for key in shape.keys)
        expiry = shape.time_to_live_attribute
        return cls(
            hash_key=names[0],
            range_key=names[1] if len(names) > 1 else None,
            attributes=tuple(
                KeyAttributeManifest(name=key.name, type=key.type) for key in shape.keys
            ),
            ttl=None if expiry is None else TimeToLiveManifest(attribute_name=expiry, enabled=True),
        )


@dataclass(frozen=True, slots=True)
class _WrittenNames:
    """The names ``config`` holds as written, following references to other keys.

    No resolver is called, so the manifest needs no AWS access.
    """

    config: ConfigContext

    def at(self, key: str) -> str:
        """The name *key* holds.

        Raises:
            ConfigError: As :meth:`follow`.
        """
        return self.follow(key, self.config.raw(key))

    def follow(self, key: str, value: object) -> str:
        """The name *value*, written at *key*, is or refers to.

        Raises:
            ConfigError: When it is missing, no string, circular or a placeholder.
        """
        path, followed = key, {key}
        while True:
            if not isinstance(value, str) or not value:
                raise ConfigError(f"{key} must be a name, and {path} holds none")
            reference = _CONFIG_REFERENCE.fullmatch(value)
            if reference is None:
                return _literal(key, value)
            path = reference[1]
            if path in followed:
                raise ConfigError(f"{key} refers to itself through {path}")
            followed.add(path)
            value = self.config.raw(path)

    def followed(self, key: str, value: object) -> object:
        """*value*, written at *key*, with each string in it as :meth:`follow` reads it."""
        if isinstance(value, Mapping):
            return {name: self.followed(f"{key}.{name}", held) for name, held in value.items()}
        return self.follow(key, value) if isinstance(value, str) else value


class SchemaManifest(LoomFrozenStruct, frozen=True, kw_only=True):
    """The schema a deployment creates in a store, with its roles, groups and users."""

    name: str
    roles: SchemaRoles
    groups: SchemaGroups
    database_users: dict[str, SchemaUser]
    migrations: tuple[str, ...]

    @classmethod
    def declared_by(cls, spec: StoreSpec) -> SchemaManifest | None:
        """Describe the schema of *spec* as written; ``None`` without ``schema.roles``.

        Only the published keys are read, so no placeholder elsewhere matters.

        Raises:
            ConfigError: When a published value is missing, or is no name Postgres
                keeps or reference to one; also when a store with ``rds_iam``
                declares ``database_users`` and no ``roles``.
        """
        config, path = spec.config, f"{spec.path}.schema"
        written = config.raw(path) or {}
        if not isinstance(written, Mapping):
            raise ConfigError(f"{path} must be written as a mapping")
        if written.get("roles") is None:
            if written.get("database_users") and config.raw(f"{spec.path}.rds_iam") is not None:
                raise ConfigError(f"{path}.roles is missing: it publishes the rds_iam users")
            return None
        for key in _PUBLISHED_KEYS:
            if written.get(key) is None:
                raise ConfigError(f"{path}.{key} is missing")
        trees = written.get("migrations") or []
        if not isinstance(trees, list):
            raise ConfigError(f"{path}.migrations must be a list of groups")
        names = _WrittenNames(config)
        published = {key: names.followed(f"{path}.{key}", written[key]) for key in _PUBLISHED_KEYS}
        convert_section(published, path, SchemaConfig, environment=config.environment)
        groups = [tree.get("name") if isinstance(tree, Mapping) else None for tree in trees]
        manifest = convert_section(
            {**published, "migrations": groups}, path, cls, environment=config.environment
        )
        for position, group in enumerate(manifest.migrations):
            _literal(f"{path}.migrations.{position}.name", group)
        manifest._require_identifiers(path)
        return manifest

    def _require_identifiers(self, path: str) -> None:
        """Refuse a name Postgres would not keep as written, without repeating it."""
        names = (
            ("name", schema_identifier, self.name),
            ("roles.owner", sql_identifier, self.roles.owner),
            ("roles.migrator", sql_identifier, self.roles.migrator),
            ("groups.readers", sql_identifier, self.groups.readers),
            ("groups.writers", sql_identifier, self.groups.writers),
            *(("database_users", sql_identifier, user) for user in self.database_users),
        )
        for key, require, name in names:
            try:
                require(name)
            except InvalidValue as exc:
                raise ConfigError(f"{path}.{key}: {exc}") from None


class StoreManifest(LoomFrozenStruct, frozen=True, kw_only=True):
    """What one store is, so a deployment can give a service access to it."""

    backend: str
    table: str | None = None
    bucket: str | None = None
    table_shape: TableShapeManifest | None = None
    rds_iam: bool | None = None
    schema: SchemaManifest | None = None

    @classmethod
    def declared_in(
        cls, project: Project, models: Sequence[type[BaseModel]]
    ) -> dict[str, StoreManifest]:
        """Describe every store *project* declares, by name.

        Args:
            project: What declares the stores.
            models: The models the application composes, those its REST routes bring included.

        Raises:
            ConfigError: When the store catalog does not load, the backend,
                the table or the bucket of a store is no written name, or the
                models of a ``dynamodb`` store are refused as at start-up.
        """
        written = project.config.raw(ConfigSection.STORES)
        for key in written if isinstance(written, Mapping) else ():
            if key != SETTINGS_KEY:
                _WrittenNames(project.config).at(f"{ConfigSection.STORES}.{key}.{BACKEND_KEY}")
        return {
            key: cls.from_spec(spec, models) for key, spec in sorted(project.catalog.specs.items())
        }

    @classmethod
    def from_spec(cls, spec: StoreSpec, models: Sequence[type[BaseModel]] = ()) -> StoreManifest:
        """Describe *spec*: its backend, its table or bucket, its login and schema.

        Args:
            spec: The declared store.
            models: The application's models; a ``dynamodb`` store takes its table
                shape from those whose ``__store__`` names it.

        Raises:
            ConfigError: When the table, the bucket or a name of the schema is
                missing, or is not a value or a reference to one, or a
                ``dynamodb`` store's models are refused as at start-up.
        """
        if spec.backend == DYNAMODB_BACKEND:
            served = tuple(m for m in models if ModelDeclaration(m).store == spec.key)
            return cls(
                backend=spec.backend,
                table=_WrittenNames(spec.config).at(f"{spec.path}.table"),
                table_shape=TableShapeManifest.declared_by(served),
            )
        if spec.backend == S3_BACKEND:
            bucket = _WrittenNames(spec.config).at(f"{spec.path}.{BUCKET_KEY}")
            return cls(backend=spec.backend, bucket=bucket)
        if spec.backend == SQLALCHEMY_BACKEND:
            return cls(
                backend=spec.backend,
                rds_iam=spec.config.raw(f"{spec.path}.rds_iam") is not None,
                schema=SchemaManifest.declared_by(spec),
            )
        return cls(backend=spec.backend)


class DeployManifest(LoomFrozenStruct, frozen=True, kw_only=True):
    """Every service a configuration deploys, for one environment."""

    manifest_version: Literal[6]
    environment: str
    code_path: str
    queues: dict[str, QueueConfig]
    stores: dict[str, StoreManifest]
    services: dict[str, ServiceManifest]

    @classmethod
    def from_project(cls, project: Project, service: str | None = None) -> DeployManifest:
        """The manifest of every service, or of *service* alone.

        The application's REST declarations are read once, before any
        service, as every service reads them when it starts; HTTP services
        list the routes their trigger and ``app.rest.disable_routes`` select.
        Repository contracts are checked when the service starts.

        Args:
            project: The configuration as written, from ``Project.as_written``;
                its scan of ``app.packages`` is the only one.
            service: The one service to describe; every service by default.

        Raises:
            ConfigError: When ``services.defaults.lambda.handler`` is malformed, no
                service is declared, a service or a placeholder cannot be
                named, a section the services read is misdeclared, an event
                trigger names a job startup would refuse, a job's input queue is
                a placeholder or an output queue is undeclared, the backend,
                table or bucket of a store cannot be named, a service opens a
                secret that is undeclared or kept in a wildcard name, a REST
                declaration is invalid (reported against ``app.rest``), or an HTTP route
                selection is invalid (reported against its service).
        """
        ctx = project.config
        declared = ServicesConfig.declared_in(ctx)
        handler = _literal(ServicesConfig.HANDLER_KEY, declared.defaults.lambda_.handler)
        if not _HANDLER.fullmatch(handler):
            raise ConfigError(
                f"{ServicesConfig.HANDLER_KEY} {handler!r} must be 'module.attribute'"
            )
        deployed = declared.deployed_services(service)
        queues = declared.consumed_queues(QueueConfig.declared_in(ctx))
        for queue, config in queues.items():
            _literal(f"sqs.queues.{queue}.url", config.url)
        discovered = project.discovered.jobs if declared.has_job_triggers else ()
        jobs = ServiceJobs.resolve(ctx, declared, discovered, queues)
        builder = _ManifestBuilder(project, declared, queues, jobs)
        return cls(
            manifest_version=6,
            environment=str(project.environment),
            code_path=project.app.code_path,
            queues=queues,
            stores=StoreManifest.declared_in(project, builder.models),
            services={name: builder.service(name, found) for name, found in deployed.items()},
        )


class _ManifestBuilder:
    """Describe services from one validated project and deployment configuration.

    The application's REST declarations are read once, when the builder is
    made, as every service reads them when it starts.

    Raises:
        ConfigError: A REST declaration is invalid, reported against
            ``app.rest declarations``.
    """

    def __init__(
        self,
        project: Project,
        declared: ServicesConfig,
        queues: Mapping[str, QueueConfig],
        jobs: ServiceJobs,
    ) -> None:
        from loom.rest._discovery import RestRoutes

        self._project = project
        self._declared = declared
        self._document = project.config.document()
        self._queues = queues
        self._jobs = jobs
        with UncomposableDeclaration.at("app.rest declarations"):
            self._routes = RestRoutes(project)

    @property
    def models(self) -> tuple[type[BaseModel], ...]:
        """The models start-up binds: the scanned ones and those only a route brings."""
        return self._routes.components.models

    def service(self, name: str, service: Service) -> ServiceManifest:
        """Describe the service *name* and the resources its trigger uses."""
        trigger = service.trigger
        event: dict[str, Any]
        if isinstance(trigger, HttpTrigger):
            with UncomposableDeclaration.at(f"{ConfigSection.SERVICES}.{name}"):
                event = self._http_event(name, trigger)
        elif isinstance(trigger, EventTrigger) and not trigger.is_queued:
            event = self._direct_event(trigger)
        else:
            event = self._queue_event(trigger)
        jobs = self._jobs.by_service[name]
        references = self._references(name)
        return ServiceManifest(
            runtime=RuntimeManifest(
                kind=service.runtime.kind,
                handler=self._declared.defaults.lambda_.handler,
                **msgspec.structs.asdict(service.runtime),
            ),
            source=source_of(trigger),
            via=trigger.via if isinstance(trigger, EventTrigger) else None,
            event=event,
            stores=tuple(sorted(service.stores)),
            jobs=jobs.names,
            output_queues=jobs.output_queues,
            secrets=references[SecretOrigin.SECRETS_MANAGER],
            ssm_parameters=references[SecretOrigin.SSM],
            s3_objects=references[SecretOrigin.FILE],
        )

    def _queue_event(self, trigger: JobsTrigger | EventTrigger) -> dict[str, Any]:
        """The key of ``sqs.queues`` the service consumes and its event source mapping.

        The resolved queue decides whether a dead-letter queue is required. A
        queued event trigger adds its ``job`` and ``identity``; an sns one,
        ``raw_message_delivery: false``, which its subscription must keep.
        """
        queue = trigger.queue
        if queue is None:
            raise InternalError("A queued trigger reads a queue.")
        event: dict[str, Any] = {"queue": queue.name}
        event.update({key: getattr(queue, key) for key in _MAPPING_KEYS})
        event["report_batch_item_failures"] = True
        event["dead_letter_required"] = self._queues[queue.name].has_dead_letter_queue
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

    def _http_event(self, name: str, trigger: HttpTrigger) -> dict[str, Any]:
        """Publish the exposure, routes and masked authentication the HTTP service declares.

        Each route says whether it is ``public``, as its declaration does, so a
        gateway authorizer can skip it. The login routes are public: their
        caller has no token yet.
        """
        served = HttpService.from_config(self._project.config, name, self._declared)
        published = self._routes.select_routes(served.select).published_routes
        routes = sorted(published, key=lambda keyed: (keyed.key.full_path, keyed.key.method))
        return {
            "exposure": trigger.exposure.value,
            "routes": [
                {
                    "method": keyed.key.method,
                    "path": keyed.key.full_path,
                    "public": keyed.route.public,
                }
                for keyed in routes
            ]
            + self._login_routes(trigger),
            "auth": dump_config(served.written_auth(self._project.config)),
        }

    def _login_routes(self, trigger: HttpTrigger) -> list[dict[str, Any]]:
        """The login routes *trigger* serves, from ``app.rest.login`` as written."""
        if not trigger.login:
            return []
        written = self._project.config.raw(f"{ConfigSection.APP_REST}.login")
        path = written.get("path", DEFAULT_PATH)
        return [
            {"method": route.method, "path": route.under(path), "public": True}
            for route in LoginRoute
        ]

    def _references(self, name: str) -> dict[SecretOrigin, tuple[str, ...]]:
        """The Secrets Manager secrets, SSM parameters and S3 objects service *name* opens.

        Those are where ``secrets`` keeps the secrets it opens (see
        :class:`~loom.core.config.secrets.ServiceSecrets`), by origin. A
        ``file`` gives access only as an ``s3://`` object; a local file, a
        file in another cloud and a ``value`` have no AWS name to give access to.

        Raises:
            ConfigError: When the service opens a secret that ``secrets`` does
                not declare, or one kept in a name that holds a wildcard.
        """
        found: dict[SecretOrigin, set[str]] = {
            SecretOrigin.SECRETS_MANAGER: set(),
            SecretOrigin.SSM: set(),
            SecretOrigin.FILE: set(),
        }
        for secret in sorted(ServiceSecrets(self._document).serving(name).names or ()):
            source = self._project.secrets.source(secret)
            reference = self._aws_name(source)
            if reference is None:
                continue
            if "*" in reference or "?" in reference:
                raise ConfigError(
                    f"the secret, parameter or object {reference!r} holds a wildcard, '*' or '?'"
                )
            found[source.origin].add(reference)
        return {origin: tuple(sorted(names)) for origin, names in found.items()}

    @staticmethod
    def _aws_name(source: SecretSource) -> str | None:
        """The AWS name a deployment grants for *source*; ``None`` when it has none."""
        if source.file is not None:
            return source.file if source.file.startswith(_S3_SCHEME) else None
        return None if source.path is None else fetched_name(source.path)


def _literal(key: str, value: str) -> str:
    if INTERPOLATION in value:
        raise ConfigError(f"{key} must be written as a value, not a placeholder")
    return value


__all__ = [
    "DeployManifest",
    "KeyAttributeManifest",
    "RuntimeManifest",
    "SchemaManifest",
    "ServiceManifest",
    "StoreManifest",
    "TableShapeManifest",
    "TimeToLiveManifest",
]
