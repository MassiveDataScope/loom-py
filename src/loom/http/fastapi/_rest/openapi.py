"""OpenAPI schema helpers for FastAPI route binding.

Builds request/response schema fragments from Loom UseCase contracts while
keeping runtime execution transport-agnostic.
"""

from __future__ import annotations

import inspect
from http import HTTPStatus
from typing import Any

import msgspec

from loom.core.command.introspection import CommandFields
from loom.core.engine.plan import ExecutionPlan
from loom.core.model import pydantic_type
from loom.core.model._json_schema import DEFS, DEFS_PREFIX, REF
from loom.core.model.inference import Annotation
from loom.core.stores.repository.query import QuerySpec
from loom.http._asgi import LOCATION_HEADER
from loom.rest._compiler import CompiledRoute, QueryField
from loom.rest._constants import QueryParam

JsonSchema = dict[str, Any]

_LOCATION_HEADER_SCHEMA: JsonSchema = {
    LOCATION_HEADER: {
        "description": "URI of the created resource, when the use case gives one.",
        "schema": {"type": "string", "format": "uri-reference"},
    }
}

_PARAM_IN_QUERY = "query"
_PARAM_NAME = "name"
_PARAM_IN = "in"
_PARAM_REQUIRED = "required"
_PARAM_SCHEMA = "schema"
_PARAM_DESCRIPTION = "description"

QUERY_SPEC_PARAMETER_NAMES: tuple[str, ...] = (
    QueryParam.PAGE,
    QueryParam.LIMIT,
    QueryParam.PAGINATION,
    QueryParam.AFTER,
    QueryParam.CURSOR,
    QueryParam.SORT,
    QueryParam.DIRECTION,
)

_COMPONENT_REF_PREFIX = "#/components/schemas/"
_DISCRIMINATOR = "discriminator"
_MAPPING = "mapping"


class RouteOpenAPI:
    """Bind one compiled route to OpenAPI, sharing components across routes."""

    def __init__(
        self, route: CompiledRoute, components: dict[str, JsonSchema] | None = None
    ) -> None:
        self._route = route
        self._schemas = _SchemaComponents(components)

    def documentation(self) -> dict[str, Any]:
        """The ``add_api_route`` arguments that describe the route."""
        summary, description = self.summary_and_description()
        request_body = self.request_body()
        responses = self.success_responses()
        parameters = self.query_parameters()

        extra: JsonSchema = {}
        if request_body is not None:
            extra["requestBody"] = request_body
        if parameters:
            extra["parameters"] = parameters
        return {
            "summary": summary,
            "description": description,
            "responses": responses,
            "openapi_extra": extra or None,
        }

    def summary_and_description(self) -> tuple[str | None, str | None]:
        """Resolve OpenAPI summary/description from route metadata or UseCase docs."""
        summary = self._route.route.summary.strip()
        description = self._route.route.description.strip()
        if summary or description:
            return summary or None, description or None

        uc_doc = inspect.getdoc(self._route.route.use_case) or ""
        cleaned_lines = tuple(line.strip() for line in uc_doc.splitlines() if line.strip())
        if not cleaned_lines:
            return None, None

        auto_summary, *rest = cleaned_lines
        auto_description = "\n".join(rest) if rest else None
        return auto_summary, auto_description

    def request_body(self) -> JsonSchema | None:
        """Return the input body schema when the use case has a resolvable Input() binding."""
        plan = getattr(self._route.route.use_case, "__execution_plan__", None)
        if not isinstance(plan, ExecutionPlan) or plan.input_binding is None:
            return None

        request_schema = self._schemas.command_request(plan.input_binding.command_type)
        if request_schema is None:
            return None

        return {
            "required": True,
            "content": {
                "application/json": {
                    "schema": request_schema,
                }
            },
        }

    def success_responses(self) -> dict[int | str, JsonSchema]:
        """Return schemas by status, including 201 when the use case may return Created."""
        responses: dict[int | str, JsonSchema] = {}
        success = self._response_entry(self._route.result_type)
        if success is not None:
            responses[self._route.route.status_code] = success
        if self._route.created_type is not None:
            created = self._response_entry(self._route.created_type)
            if created is not None:
                responses[HTTPStatus.CREATED.value] = {
                    **created,
                    "headers": _LOCATION_HEADER_SCHEMA,
                }
        return responses

    def query_parameters(self) -> list[JsonSchema]:
        """Return QuerySpec or declared Query() parameters, plus profile when exposed."""
        execute = self._route.signature
        params: list[JsonSchema] = []

        if any(
            Annotation(parameter.annotation).admits(QuerySpec) for parameter in execute.parameters
        ):
            params.extend(self._query_spec_parameters())

        params.extend(self._declared_query_parameter(field) for field in self._route.query_fields)

        if execute.annotates(QueryParam.PROFILE) and self._route.effective_expose_profile:
            profile_param: JsonSchema = {
                _PARAM_NAME: QueryParam.PROFILE,
                _PARAM_IN: _PARAM_IN_QUERY,
                _PARAM_REQUIRED: False,
                _PARAM_SCHEMA: {"type": "string"},
                _PARAM_DESCRIPTION: "Projection profile used by repository mappings.",
            }
            allowed = self._route.effective_allowed_profiles
            if allowed:
                profile_param[_PARAM_SCHEMA]["enum"] = list(allowed)
            params.append(profile_param)

        return params

    def _declared_query_parameter(self, field: QueryField) -> JsonSchema:
        schema = {key: value for key, value in field.schema.items() if key != "title"}
        description = schema.pop(_PARAM_DESCRIPTION, None)
        parameter: JsonSchema = {
            _PARAM_NAME: field.name,
            _PARAM_IN: _PARAM_IN_QUERY,
            _PARAM_REQUIRED: field.required,
            _PARAM_SCHEMA: self._schemas.register(schema),
        }
        if description is not None:
            parameter[_PARAM_DESCRIPTION] = description
        return parameter

    def _query_spec_parameters(self) -> list[JsonSchema]:
        mode_values = [mode.value for mode in self._route.accepted_pagination_modes]
        return [
            {
                _PARAM_NAME: QueryParam.PAGE,
                _PARAM_IN: _PARAM_IN_QUERY,
                _PARAM_REQUIRED: False,
                _PARAM_SCHEMA: {"type": "integer", "minimum": 1, "default": 1},
                _PARAM_DESCRIPTION: "Offset page number.",
            },
            {
                _PARAM_NAME: QueryParam.LIMIT,
                _PARAM_IN: _PARAM_IN_QUERY,
                _PARAM_REQUIRED: False,
                _PARAM_SCHEMA: {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": self._route.effective_max_limit,
                    "default": self._route.default_limit,
                },
                _PARAM_DESCRIPTION: "Maximum rows per page.",
            },
            {
                _PARAM_NAME: QueryParam.PAGINATION,
                _PARAM_IN: _PARAM_IN_QUERY,
                _PARAM_REQUIRED: False,
                _PARAM_SCHEMA: {
                    "type": "string",
                    "enum": mode_values,
                    "default": self._route.effective_pagination_mode.value,
                },
                _PARAM_DESCRIPTION: "Pagination strategy.",
            },
            {
                _PARAM_NAME: QueryParam.AFTER,
                _PARAM_IN: _PARAM_IN_QUERY,
                _PARAM_REQUIRED: False,
                _PARAM_SCHEMA: {"type": "string"},
                _PARAM_DESCRIPTION: "Cursor token for cursor pagination.",
            },
            {
                _PARAM_NAME: QueryParam.CURSOR,
                _PARAM_IN: _PARAM_IN_QUERY,
                _PARAM_REQUIRED: False,
                _PARAM_SCHEMA: {"type": "string"},
                _PARAM_DESCRIPTION: "Alias for 'after'.",
            },
            {
                _PARAM_NAME: QueryParam.SORT,
                _PARAM_IN: _PARAM_IN_QUERY,
                _PARAM_REQUIRED: False,
                _PARAM_SCHEMA: {"type": "string"},
                _PARAM_DESCRIPTION: "Field used for ordering.",
            },
            {
                _PARAM_NAME: QueryParam.DIRECTION,
                _PARAM_IN: _PARAM_IN_QUERY,
                _PARAM_REQUIRED: False,
                _PARAM_SCHEMA: {"type": "string", "enum": ["ASC", "DESC"], "default": "ASC"},
                _PARAM_DESCRIPTION: "Sort direction.",
            },
        ]

    def _response_entry(self, result_type: Any) -> JsonSchema | None:
        if result_type is Any:
            return None
        response_schema = self._schemas.schema_for(result_type)
        if response_schema is None:
            return None
        return {"content": {"application/json": {"schema": response_schema}}}


class _SchemaComponents:
    """Render schema fragments and collect component definitions they reference."""

    def __init__(self, components: dict[str, JsonSchema] | None) -> None:
        self._components = components

    def command_request(self, command_type: type[Any]) -> JsonSchema | None:
        """Project the command fields accepted in a REST request body."""
        if not isinstance(command_type, type):
            return None
        if issubclass(command_type, msgspec.Struct):
            public_struct = self._public_command_struct(command_type)
            return self.schema_for(public_struct)

        return self.schema_for(command_type)

    @staticmethod
    def _public_command_struct(command_type: type[Any]) -> type[Any]:
        struct_fields = {field.name: field for field in msgspec.structs.fields(command_type)}
        fields = CommandFields.of(command_type)
        excluded = fields.by_name.keys() - fields.input.keys()
        patch_fields = fields.patch

        definitions: list[tuple[Any, ...]] = []
        for name, sf in struct_fields.items():
            if name in excluded:
                continue

            annotation = Annotation(sf.type).without(msgspec.UnsetType)
            if name in patch_fields:
                definitions.append((name, annotation | None, None))
                continue

            if sf.default is msgspec.NODEFAULT:
                definitions.append((name, annotation))
                continue

            definitions.append((name, annotation, sf.default))

        use_camel = any(field.encode_name != field.name for field in struct_fields.values())
        return msgspec.defstruct(
            f"{command_type.__name__}Request",
            definitions,
            kw_only=True,
            rename="camel" if use_camel else None,
        )

    def schema_for(self, annotation: Any) -> JsonSchema | None:
        """Render a type as JSON Schema and register its component definitions."""
        union = Annotation(annotation).members
        if union is not None:
            schemas = [self.schema_for(member) for member in union]
            if any(schema is None for schema in schemas):
                return None
            members = [schema for schema in schemas if schema is not None]
            if len(members) == 1:
                return members[0]
            return {"anyOf": members}

        raw = self._rendered_schema(annotation)
        if raw is None:
            return None
        return self.register(raw)

    def register(self, raw: JsonSchema) -> JsonSchema:
        """Extract local definitions and rewrite their references when collecting components."""
        if self._components is None:
            return raw

        defs = raw.get(DEFS)
        if isinstance(defs, dict):
            for name, def_schema in defs.items():
                self._components[name] = self._rewrite_to_component_refs(def_schema)
        rewritten: JsonSchema = self._rewrite_to_component_refs(raw)
        return rewritten

    @staticmethod
    def _rendered_schema(annotation: Any) -> JsonSchema | None:
        """The schema msgspec renders for *annotation*, else pydantic's, else ``None``.

        msgspec renders ``Any`` as ``{}``, so an empty msgspec schema falls through
        to pydantic too.
        """
        try:
            rendered = msgspec.json.schema(annotation)
        except (TypeError, ValueError):
            rendered = None
        if rendered:
            return rendered
        try:
            return dict(pydantic_type(annotation).schema())
        except Exception:
            return None

    def _rewrite_to_component_refs(self, node: Any) -> Any:
        """Rewrite ``#/$defs/X`` references to ``#/components/schemas/X`` recursively.

        Strips ``$defs`` keys and rewrites every ``$ref`` value and every
        ``discriminator.mapping`` value that points to a local definition so the
        resulting fragment is valid at the OpenAPI document root where
        ``#/components/schemas/`` is resolvable.
        """
        if isinstance(node, list):
            return [self._rewrite_to_component_refs(item) for item in node]
        if not isinstance(node, dict):
            return node
        result: dict[str, Any] = {}
        for k, v in node.items():
            if k == DEFS:
                continue
            if k == REF and isinstance(v, str):
                result[k] = self._to_component_ref(v)
            elif k == _DISCRIMINATOR and isinstance(v, dict):
                result[k] = self._rewrite_discriminator(v)
            else:
                result[k] = self._rewrite_to_component_refs(v)
        return result

    def _rewrite_discriminator(self, discriminator: JsonSchema) -> JsonSchema:
        rewritten: JsonSchema = self._rewrite_to_component_refs(discriminator)
        mapping = rewritten.get(_MAPPING)
        if isinstance(mapping, dict):
            rewritten[_MAPPING] = {
                tag: self._to_component_ref(ref) if isinstance(ref, str) else ref
                for tag, ref in mapping.items()
            }
        return rewritten

    @staticmethod
    def _to_component_ref(ref: str) -> str:
        """Rebase a local definition reference to the document components."""
        if ref.startswith(DEFS_PREFIX):
            return _COMPONENT_REF_PREFIX + ref.removeprefix(DEFS_PREFIX)
        return ref
