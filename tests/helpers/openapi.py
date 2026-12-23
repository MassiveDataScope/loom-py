"""Readers of what a FastAPI application serves: its routes and its OpenAPI document.

:class:`AppSurface` reads the route table; :class:`OpenApiDocument` reads the
published document by path and operation, following ``$ref`` into the
components, so a test asks for an operation instead of drilling into JSON.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from fastapi import FastAPI
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from starlette.routing import Route

from loom.rest.model import RestInterface
from loom.testing import LambdaTestClient

COMPONENT_REF = "#/components/schemas/"
"""Where a published ``$ref`` points: the document's schema components."""

_JSON = "application/json"
_DISCRIMINATOR = "discriminator"
_MAPPING = "mapping"


@dataclass(frozen=True, slots=True)
class OpenApiDocument:
    """The OpenAPI document an application publishes."""

    raw: Mapping[str, Any]

    @classmethod
    def served_by(cls, client: TestClient) -> OpenApiDocument:
        """Read the document *client*'s application serves at ``/openapi.json``."""
        return cls(client.get("/openapi.json").json())

    @property
    def paths(self) -> Mapping[str, Any]:
        """Every published path, with its operations."""
        return self._walk(self.raw, "paths")

    def operation(self, path: str, method: str = "get") -> Mapping[str, Any]:
        """The operation published for *method* on *path*."""
        return self._walk(self.paths, path, method)

    def responses(self, path: str, method: str = "get") -> Mapping[str, Any]:
        """The responses of one operation, keyed by status."""
        return self._walk(self.operation(path, method), "responses")

    def response_schema(
        self, path: str, method: str = "get", status: str = "200"
    ) -> Mapping[str, Any]:
        """The JSON body schema of one response, as published (a ``$ref`` stays a ``$ref``)."""
        return self._walk(self.responses(path, method), status, "content", _JSON, "schema")

    def request_schema(self, path: str, method: str = "post") -> Mapping[str, Any]:
        """The JSON request body schema of one operation, as published."""
        return self._walk(self.operation(path, method), "requestBody", "content", _JSON, "schema")

    def parameters(self, path: str, method: str = "get") -> Sequence[Mapping[str, Any]]:
        """The parameters of one operation, in published order."""
        parameters: Sequence[Mapping[str, Any]] = self.operation(path, method)["parameters"]
        return parameters

    def parameter(self, path: str, name: str, method: str = "get") -> Mapping[str, Any]:
        """The single parameter *name* of one operation.

        Raises:
            ValueError: When the operation publishes no parameter or several of that name.
        """
        (found,) = [p for p in self.parameters(path, method) if p["name"] == name]
        return found

    def component(self, name: str) -> Mapping[str, Any]:
        """The schema component *name*."""
        return self._walk(self.raw, "components", "schemas", name)

    def resolved(self, schema: Mapping[str, Any]) -> Mapping[str, Any]:
        """*schema* itself, or the component its ``$ref`` names."""
        reference = str(schema.get("$ref", ""))
        if reference.startswith(COMPONENT_REF):
            return self.component(reference.removeprefix(COMPONENT_REF))
        return schema

    def body_schema(self, path: str, method: str) -> Mapping[str, Any]:
        """The body an operation exchanges, resolved: a POST's request, else its 200 response."""
        if method == "post":
            return self.resolved(self.request_schema(path, method))
        return self.resolved(self.response_schema(path, method))

    def discriminator_mapping(self, path: str, method: str, field: str) -> Mapping[str, str]:
        """The tag-to-schema mapping of the tagged union *field* of one operation's body.

        The union is the field itself when it is tagged, else its first tagged
        ``anyOf`` member, as when the field is optional.
        """
        field_schema = self.body_schema(path, method)["properties"][field]
        options = [field_schema, *field_schema.get("anyOf", [])]
        union = next(option for option in options if _DISCRIMINATOR in option)
        mapping: Mapping[str, str] = union[_DISCRIMINATOR][_MAPPING]
        return mapping

    def references(self) -> list[str]:
        """Every ``$ref`` value and every discriminator mapping value in the document."""
        return list(self._references_in(self.raw))

    def unresolved(self, references: Iterable[str]) -> list[str]:
        """The *references* that name no node of this document."""
        return [reference for reference in references if not self._resolves(reference)]

    def _resolves(self, reference: str) -> bool:
        if not reference.startswith("#/"):
            return False
        node: Any = self.raw
        for token in reference.removeprefix("#/").split("/"):
            if not isinstance(node, Mapping) or token not in node:
                return False
            node = node[token]
        return True

    @classmethod
    def _references_in(cls, node: Any) -> Iterator[str]:
        if isinstance(node, list):
            for item in node:
                yield from cls._references_in(item)
        if not isinstance(node, Mapping):
            return
        for key, value in node.items():
            if key == "$ref" and isinstance(value, str):
                yield value
            if key == _DISCRIMINATOR and isinstance(value, Mapping):
                yield from value.get(_MAPPING, {}).values()
            yield from cls._references_in(value)

    @staticmethod
    def _walk(node: Mapping[str, Any], *keys: str) -> Mapping[str, Any]:
        """The object reached from *node* by following *keys*, one level each."""
        for key in keys:
            node = node[key]
        return node


_PATH_PARAMETER = re.compile(r"\{[^}]+\}")


@dataclass(frozen=True, slots=True)
class AppSurface:
    """The route table of one FastAPI application."""

    app: FastAPI

    def paths(self) -> set[str]:
        """The path of every route the application mounted."""
        return {str(getattr(route, "path", "")) for route in self.app.routes}

    def paths_under(self, prefix: str) -> set[str]:
        """The mounted paths starting with *prefix*."""
        return {path for path in self.paths() if path.startswith(prefix)}

    def operations(self) -> set[tuple[str, frozenset[str]]]:
        """Every API route as its path and the methods it answers."""
        return {
            (route.path, frozenset(route.methods or ()))
            for route in self.app.router.routes
            if isinstance(route, APIRoute)
        }

    def openapi(self) -> OpenApiDocument:
        """The OpenAPI document the application generates."""
        return OpenApiDocument(self.app.openapi())

    def requests(
        self, parameter: str, *, schema_only: bool = False, with_head: bool = False
    ) -> list[tuple[str, str]]:
        """Every method of every route, each path parameter replaced by *parameter*, sorted.

        Methods accumulate per path, so two routes on one path keep both. *schema_only*
        keeps the API routes the schema documents; *with_head* adds ``HEAD`` beside ``GET``.
        """
        served: dict[str, set[str]] = {}
        for route in self.app.routes:
            if self._is_walked(route, schema_only=schema_only):
                served.setdefault(route.path, set()).update(route.methods or {"GET"})
        walked = {
            (method, _PATH_PARAMETER.sub(parameter, path))
            for path, methods in served.items()
            for method in methods
        }
        heads = {("HEAD", path) for method, path in walked if with_head and method == "GET"}
        return sorted(walked | heads)

    def answers(
        self,
        client: TestClient | LambdaTestClient,
        parameter: str,
        *,
        schema_only: bool = False,
        with_head: bool = False,
    ) -> dict[tuple[str, str], int]:
        """The status *client* answers to each of :meth:`requests`, sent without credentials."""
        return {
            request: client.request(*request).status_code
            for request in self.requests(parameter, schema_only=schema_only, with_head=with_head)
        }

    def opened(
        self, client: TestClient | LambdaTestClient, parameter: str
    ) -> dict[tuple[str, str], int]:
        """Each of :meth:`answers` that is not ``401``."""
        return {
            request: status
            for request, status in self.answers(client, parameter).items()
            if status != 401
        }

    @staticmethod
    def _is_walked(route: object, *, schema_only: bool) -> bool:
        if schema_only:
            return isinstance(route, APIRoute) and route.include_in_schema
        return isinstance(route, Route)


class InterfaceDocument(Protocol):
    """Reads the OpenAPI document of an app mounting one interface."""

    def __call__(self, interface: type[RestInterface[Any]]) -> OpenApiDocument:
        """Mount *interface* and return the document the app serves."""
        ...
