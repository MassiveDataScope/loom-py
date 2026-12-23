"""ETL declarations read from YAML, the input of ``discover_and_deploy_etls(config=...)``.

A declaration file has one of two shapes: a per-ETL document (the YAML
``etl_flow`` reads plus ``pipeline`` and ``params_type`` dotted paths, named by
``etl:`` or the file stem) or an ``etls:`` mapping of name to such a body.
Either body may name its flow and deployment with ``flow:`` and
``deployment:`` instead, see the rules on :meth:`_DeclarationBody.identity`.
Dotted paths are imported and type-checked here; what only the flow can tell,
such as a pipeline that does not compile, surfaces in
:meth:`ETLDeclaration.build_flow`. This module never deploys.
"""

from __future__ import annotations

import glob
import importlib
import typing
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import PurePosixPath
from typing import Any

import msgspec

from loom.core.config import ConfigError
from loom.core.config._includes import expand_config_glob
from loom.core.environment_variables import ETL_CONFIG_VARIABLE
from loom.core.errors import LoomError, UnknownKey
from loom.etl.compiler import ETLCompilationError
from loom.etl.pipeline import ETLPipeline
from loom.prefect._flow_yaml import read_yaml, resolve_config_uri
from loom.prefect._meta import DEFAULT_STORAGE_CONFIG_PATH, FlowIdentity
from loom.prefect.flow import FlowSettings
from loom.prefect.flow._factory import ETLFlowDefinition


class _NameOrigin(StrEnum):
    """Where a declaration's name comes from, as error messages quote it."""

    ETL_KEY = "'etl' key"
    FILE_NAME = "file name"
    ETLS_KEY = "'etls' key"


@dataclass(frozen=True)
class ETLDeclaration:
    """One ETL declared in YAML, resolved and type-checked.

    Attributes:
        identity: Prefect flow and deployment names, verbatim.
        config_uri: Resolved local path or cloud URI of the declaring file.
        pipeline: Imported ``ETLPipeline`` subclass.
        params_type: Params struct, explicit or inferred from the pipeline binding.
        settings: Flow settings derived exactly as ``etl_flow`` derives them.
        storage_config_path: Storage YAML path read at flow-run time.
    """

    identity: FlowIdentity
    config_uri: str
    pipeline: type[ETLPipeline[Any]]
    params_type: type[msgspec.Struct]
    settings: FlowSettings
    storage_config_path: str

    @property
    def attribute(self) -> str:
        """Entrypoint attribute derived from :attr:`identity`; a Python identifier."""
        return self.identity.attribute

    def build_flow(self, source_file: str) -> Any:
        """Build the Prefect flow of the declaration.

        Args:
            source_file: File of the module the worker imports the flow from.

        Returns:
            A ``@prefect.flow``-decorated callable with ``__loom_etl_meta__``
            attached.

        Raises:
            ConfigError: When the pipeline does not compile, ``run_key_field`` is
                not a field of the params type, or the params type has a field
                named like a parameter of the flow.
        """
        definition = ETLFlowDefinition(
            identity=self.identity,
            pipeline=self.pipeline,
            params_type=self.params_type,
            settings=self.settings,
            config_path=self.config_uri,
            source_file=source_file,
            storage_config_path=self.storage_config_path,
        )
        try:
            return definition.build()
        except (ETLCompilationError, LoomError, TypeError, ValueError) as exc:
            raise ConfigError(f"{self.config_uri}: ETL {self.identity.label!r}: {exc}") from exc

    @staticmethod
    def check_unique(declarations: list[ETLDeclaration]) -> None:
        """Refuse two declarations that collide in Prefect or in the worker.

        Args:
            declarations: Declarations read together.

        Raises:
            ConfigError: When two share a flow and deployment or an entrypoint attribute.
        """
        by_identity: dict[FlowIdentity, ETLDeclaration] = {}
        by_attribute: dict[str, ETLDeclaration] = {}
        for declaration in declarations:
            label = declaration.identity.label
            same_identity = by_identity.get(declaration.identity)
            if same_identity is not None:
                raise ConfigError(
                    f"ETL {label!r} is declared in {same_identity.config_uri!r} "
                    f"and in {declaration.config_uri!r}"
                )
            same_attribute = by_attribute.get(declaration.attribute)
            if same_attribute is not None:
                raise ConfigError(
                    f"ETLs {same_attribute.identity.label!r} ({same_attribute.config_uri}) and "
                    f"{label!r} ({declaration.config_uri}) both map to entrypoint "
                    f"attribute {declaration.attribute!r}"
                )
            by_identity[declaration.identity] = declaration
            by_attribute[declaration.attribute] = declaration


def read_declarations(config: str) -> tuple[ETLDeclaration, ...]:
    """Read and validate every ETL declared by the files ``config`` names.

    Args:
        config: Local path, cloud URI or glob of declaration files.

    Returns:
        Declarations in file order, then document order.

    Raises:
        ConfigError: When a file declares no ETL, a dotted path does not import
            or has the wrong type, the names violate :meth:`_DeclarationBody.identity`,
            ``job_variables``
            or ``job_variables.env`` is not a mapping, a declaration sets
            ``LOOM_ETL_CONFIG`` under ``job_variables.env``, a trigger inherits
            a parameter the params type does not declare, or two declarations
            share a flow and deployment or an attribute.
    """
    declarations: list[ETLDeclaration] = []
    for uri in expand_config_glob(resolve_config_uri(config)):
        declarations.extend(body.resolve(body.identity()) for body in _DeclarationBody.in_file(uri))
    ETLDeclaration.check_unique(declarations)
    return tuple(declarations)


def load_declaration(config_uri: str, attribute: str) -> ETLDeclaration:
    """Return the declaration in ``config_uri`` whose entrypoint attribute matches.

    Only the matching body is imported and validated; sibling declarations in
    the same file are left untouched.

    Args:
        config_uri: Declaration file (not a glob).
        attribute: Entrypoint attribute derived from the flow and deployment.

    Returns:
        The matching declaration.

    Raises:
        ConfigError: When ``config_uri`` is a glob, or when no declaration maps
            to ``attribute``; the message lists the known attributes.
    """
    if glob.has_magic(config_uri):
        raise ConfigError(f"{config_uri}: a glob cannot identify one ETL declaration file")
    identities = [(body.identity(), body) for body in _DeclarationBody.in_file(config_uri)]
    for identity, body in identities:
        if identity.attribute == attribute:
            return body.resolve(identity)
    known = ", ".join(sorted(identity.attribute for identity, _ in identities))
    raise ConfigError(
        f"{config_uri}: no ETL maps to entrypoint attribute {attribute!r}; known: {known}"
    )


@dataclass(frozen=True, slots=True)
class _DeclarationBody:
    """One raw YAML declaration and where its name came from."""

    name: str
    origin: _NameOrigin
    body: Any
    uri: str

    @classmethod
    def in_file(cls, uri: str) -> Iterator[_DeclarationBody]:
        """Yield the raw declarations of one file.

        Args:
            uri: Declaration file (not a glob).

        Yields:
            Declaration bodies in document order.

        Raises:
            ConfigError: When the file cannot be read, declares neither ``etls`` nor
                ``pipeline``, ``etls`` is not a mapping or ``etl`` is not a non-empty
                string.
        """
        document = read_yaml(uri)
        if "etls" in document:
            entries = document["etls"]
            if not isinstance(entries, Mapping):
                raise ConfigError(f"{uri}: 'etls' must be a mapping of ETL name to declaration")
            yield from (
                cls(str(name), _NameOrigin.ETLS_KEY, body, uri) for name, body in entries.items()
            )
            return
        if "pipeline" in document:
            stem = PurePosixPath(uri).stem
            etl = document.get("etl")
            if etl is None:
                yield cls(stem, _NameOrigin.FILE_NAME, document, uri)
            else:
                declaration = cls(stem, _NameOrigin.ETL_KEY, document, uri)
                declaration.require_name("etl", etl)
                yield cls(etl, _NameOrigin.ETL_KEY, document, uri)
            return
        raise ConfigError(
            f"{uri}: declares neither 'etls' nor 'pipeline'; ETL declarations live in "
            "their own directory or in one 'etls:' file"
        )

    def identity(self) -> FlowIdentity:
        """Resolve the flow and deployment a declaration body names; every naming rule lives here.

        ``name`` comes from *origin*: the ``etl:`` key, the file name or the
        ``etls:`` entry key. Without ``flow:`` it names both the flow and the
        deployment, as it always did. ``flow:`` and ``deployment:`` name a
        deployment grouped under a flow. So that ``name`` never vanishes from
        every Prefect name, a flow and deployment that share a name must repeat
        ``name``, and an ``etls:`` key next to a grouped pair must be the
        deployment or ``<flow>/<deployment>``.

        Raises:
            ConfigError: When ``etl:`` comes with ``flow:`` or ``deployment:``,
                ``deployment`` is set without ``flow``, a shared flow and
                deployment name differs from ``name``, an ``etls:`` key matches
                neither the deployment nor ``<flow>/<deployment>``, a name is not
                a non-empty string, the names break a rule of
                :class:`~loom.prefect._meta.FlowIdentity`, or a classic name yields
                no Python identifier.
        """
        name, origin, body, uri = self.name, self.origin, self.body, self.uri
        if not isinstance(body, Mapping):
            return self._classic_identity(name)
        flow, deployment = self._declared_names()
        if origin is _NameOrigin.ETL_KEY and (flow is not None or deployment is not None):
            raise ConfigError(
                f"{uri}: 'etl' names both the flow and the deployment; "
                "drop it or drop 'flow' and 'deployment'"
            )
        if flow is None:
            if deployment is not None:
                raise ConfigError(
                    f"{uri}: ETL {name!r}: 'deployment' requires 'flow', the flow it groups under"
                )
            return self._classic_identity(name)
        try:
            identity = FlowIdentity.named(flow, deployment)
        except ValueError as exc:
            raise ConfigError(f"{uri}: ETL {name!r}: {exc}") from exc
        if identity.shares_name:
            if flow != name:
                raise ConfigError(
                    f"{uri}: ETL {name!r} names flow and deployment {flow!r}, so its {origin} "
                    f"would vanish from every name; set 'deployment:' to name this deployment "
                    f"of {flow!r}, or rename it {flow!r}"
                )
            return self._classic_identity(flow)
        if origin is _NameOrigin.ETLS_KEY and name not in (identity.deployment, identity.label):
            raise ConfigError(
                f"{uri}: ETL {name!r} declares {identity.label!r}, so its {origin} would vanish "
                f"from every name; key it {identity.deployment!r} or {identity.label!r}"
            )
        return identity

    def _declared_names(self) -> tuple[Any, Any]:
        """Return the ``flow`` and ``deployment`` of a mapping body, ``None`` when absent.

        Raises:
            ConfigError: When one is present and is not a non-empty string.
        """
        flow = self.body.get("flow")
        deployment = self.body.get("deployment")
        for key, value in (("flow", flow), ("deployment", deployment)):
            if value is not None:
                self.require_name(key, value)
        return flow, deployment

    def _classic_identity(self, name: str) -> FlowIdentity:
        """Return the identity a single name gives, refusing one the worker cannot import."""
        try:
            identity = FlowIdentity.named(name)
        except ValueError as exc:
            raise ConfigError(f"{self.uri}: ETL {name!r}: {exc}") from exc
        if not identity.attribute.isidentifier():
            raise ConfigError(
                f"{self.uri}: ETL {name!r} maps to entrypoint attribute {identity.attribute!r}, "
                "which is not a Python identifier"
            )
        return identity

    def require_name(self, key: str, value: object) -> None:
        """Refuse a naming key whose value is not a non-empty string."""
        if not isinstance(value, str) or not value:
            raise ConfigError(
                f"{self.uri}: ETL {self.name!r}: {key!r} must be a non-empty string, got {value!r}"
            )

    def resolve(self, identity: FlowIdentity) -> ETLDeclaration:
        name, body, uri = identity.label, self.body, self.uri
        if identity.attribute.startswith("_"):
            raise ConfigError(
                f"{uri}: ETL {name!r} maps to entrypoint attribute {identity.attribute!r}; "
                "a name cannot start with '_' or '-'"
            )
        if not isinstance(body, Mapping):
            raise ConfigError(f"{uri}: ETL {name!r} must be a mapping")
        pipeline = self._import_pipeline(name, body.get("pipeline"))
        params_type = self._resolve_params_type(name, body.get("params_type"), pipeline)
        try:
            settings = FlowSettings.from_mapping(body)
            settings.check_trigger(params_type, name=name)
        except (ConfigError, UnknownKey, TypeError, ValueError) as exc:
            raise ConfigError(f"{uri}: ETL {name!r}: {exc}") from exc
        self._reject_reserved_env(name, settings)
        return ETLDeclaration(
            identity=identity,
            config_uri=uri,
            pipeline=pipeline,
            params_type=params_type,
            settings=settings,
            storage_config_path=str(body.get("storage_config_path", DEFAULT_STORAGE_CONFIG_PATH)),
        )

    def _import_pipeline(self, etl: str, dotted: Any) -> type[ETLPipeline[Any]]:
        """Import the pipeline class at ``dotted``.

        Raises:
            ConfigError: When the path is missing, does not import or is not an
                ``ETLPipeline`` subclass.
        """
        if not isinstance(dotted, str) or not dotted:
            raise ConfigError(f"{self.uri}: ETL {etl!r}: 'pipeline' (dotted path) is required")
        obj = self._import_object(etl, dotted)
        if not (isinstance(obj, type) and issubclass(obj, ETLPipeline)):
            raise ConfigError(f"{self.uri}: ETL {etl!r}: {dotted!r} is not an ETLPipeline subclass")
        return obj

    def _resolve_params_type(
        self, etl: str, dotted: Any, pipeline: type[ETLPipeline[Any]]
    ) -> type[msgspec.Struct]:
        """Import the params struct at ``dotted``, or infer it from the pipeline binding.

        Raises:
            ConfigError: When the path does not import or is not a ``msgspec.Struct``
                subclass, or there is no path and the pipeline binds none.
        """
        if dotted is not None:
            obj = self._import_object(etl, str(dotted))
            if not _is_struct_type(obj):
                raise ConfigError(
                    f"{self.uri}: ETL {etl!r}: {dotted!r} is not a msgspec.Struct subclass"
                )
            return obj
        inferred = _bound_params_type(pipeline)
        if inferred is None:
            raise ConfigError(
                f"{self.uri}: ETL {etl!r}: {pipeline.__qualname__} does not bind "
                "ETLPipeline[...] to a msgspec.Struct; set 'params_type'"
            )
        return inferred

    def _import_object(self, etl: str, dotted: str) -> Any:
        """Import the object a ``package.module.Name`` path names.

        Raises:
            ConfigError: When the path is malformed or does not import.
        """
        module_name, _, attribute = dotted.rpartition(".")
        if not module_name or not attribute:
            raise ConfigError(
                f"{self.uri}: ETL {etl!r}: {dotted!r} is not a 'package.module.Name' path"
            )
        try:
            module = importlib.import_module(module_name)
        except Exception as exc:
            raise ConfigError(
                f"{self.uri}: ETL {etl!r}: cannot import {dotted!r}: {type(exc).__name__}: {exc}"
            ) from exc
        try:
            return getattr(module, attribute)
        except AttributeError as exc:
            raise ConfigError(
                f"{self.uri}: ETL {etl!r}: cannot import {dotted!r}: "
                f"module {module_name!r} has no attribute {attribute!r}"
            ) from exc

    def _reject_reserved_env(self, name: str, settings: FlowSettings) -> None:
        """Refuse a declaration that sets the variable the deployer records itself.

        Also validates that ``job_variables`` and ``job_variables.env``, when
        present, are mappings; deployment registration assumes this and
        merges them as one.
        """
        for environment, pool in settings.pool_config.items():
            job_variables = pool.get("job_variables") or {}
            if not isinstance(job_variables, Mapping):
                raise ConfigError(
                    f"{self.uri}: ETL {name!r}: environments.{environment}.job_variables must be "
                    f"a mapping, not {type(job_variables).__name__}"
                )
            env = job_variables.get("env")
            if env is None:
                continue
            if not isinstance(env, Mapping):
                raise ConfigError(
                    f"{self.uri}: ETL {name!r}: environments.{environment}.job_variables.env "
                    "must be a mapping of environment variable name to value, "
                    f"not {type(env).__name__}"
                )
            if ETL_CONFIG_VARIABLE in env:
                raise ConfigError(
                    f"{self.uri}: ETL {name!r}: environments.{environment}.job_variables.env "
                    f"may not set {ETL_CONFIG_VARIABLE}; the deployer records it from the "
                    "validated declaration"
                )


def _bound_params_type(pipeline: type[ETLPipeline[Any]]) -> type[msgspec.Struct] | None:
    for klass in pipeline.__mro__:
        for base in vars(klass).get("__orig_bases__", ()):
            if typing.get_origin(base) is not ETLPipeline:
                continue
            args = typing.get_args(base)
            if args and _is_struct_type(args[0]):
                return args[0]
    return None


def _is_struct_type(obj: Any) -> typing.TypeGuard[type[msgspec.Struct]]:
    return isinstance(obj, type) and issubclass(obj, msgspec.Struct)


__all__ = ["ETLDeclaration", "load_declaration", "read_declarations"]
