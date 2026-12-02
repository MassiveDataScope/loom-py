"""Pydantic-backed command adapter for FastAPI request parsing."""

from __future__ import annotations

from typing import Any, TypeVar, cast

import msgspec
import pydantic
from pydantic.fields import FieldInfo

from loom.core.command.base import Command
from loom.core.command.introspection import CommandFields
from loom.core.model.inference import Annotation

CommandT = TypeVar("CommandT", bound=Command)


class PydanticCommandParser:
    """Implements ``CommandParser[dict]`` using Pydantic for validation.

    Builds a Pydantic ``BaseModel`` from a Command's input fields (excluding
    ``internal`` and ``calculated`` fields) and uses it to validate raw dicts.

    Example::

        adapter = PydanticCommandParser()
        adapter.register(CreateUser, UpdateUser)
        cmd, fields_set = adapter.parse(CreateUser, {"email": "a@b.com", "name": "Jo"})
    """

    def __init__(self) -> None:
        self._cache: dict[type, type[pydantic.BaseModel]] = {}

    def register(self, *command_classes: type) -> None:
        """Eagerly compile schemas for the given command classes.

        Call at application startup to avoid lazy compilation on first request.

        Args:
            command_classes: Command subclasses to pre-compile.
        """
        for cls in command_classes:
            self.compile_schema(cls)

    def compile_schema(self, command_cls: type) -> type[pydantic.BaseModel]:
        """Build a Pydantic BaseModel from a Command's input fields.

        Args:
            command_cls: A Command subclass.

        Returns:
            A Pydantic BaseModel subclass with fields matching the
            command's input fields.
        """
        cached = self._cache.get(command_cls)
        if cached is not None:
            return cached

        struct_fields = {f.name: f for f in msgspec.structs.fields(command_cls)}
        fields = CommandFields.of(command_cls)
        excluded = fields.calculated.keys() | fields.internal.keys()
        patch_fields = fields.patch

        field_definitions: dict[str, Any] = {}
        for name, sf in struct_fields.items():
            if name in excluded:
                continue

            annotation = Annotation(sf.type).without(msgspec.UnsetType)
            default = sf.default if sf.default is not msgspec.NODEFAULT else ...
            if name in patch_fields:
                default = None
            if sf.encode_name != name:
                default = pydantic.Field(
                    default, validation_alias=self._validation_alias(sf, annotation)
                )
            field_definitions[name] = (annotation, default)

        model = cast(
            type[pydantic.BaseModel],
            pydantic.create_model(
                f"{command_cls.__name__}Schema",
                **field_definitions,
            ),
        )
        self._cache[command_cls] = model
        return model

    @staticmethod
    def _validation_alias(
        field: msgspec.structs.FieldInfo, annotation: Any
    ) -> pydantic.AliasChoices:
        """Keep declared aliases in order and add the two field spellings as fallbacks."""
        existing = FieldInfo.from_annotation(
            Annotation(annotation).without_optional
        ).validation_alias
        if existing is None:
            return pydantic.AliasChoices(field.name, field.encode_name)
        choices = existing.choices if isinstance(existing, pydantic.AliasChoices) else [existing]
        fallbacks = [name for name in (field.name, field.encode_name) if name not in choices]
        return pydantic.AliasChoices(*choices, *fallbacks)

    def parse(
        self, command_cls: type[CommandT], raw: dict[str, Any]
    ) -> tuple[CommandT, frozenset[str]]:
        """Validate raw dict via Pydantic and convert to a Command instance.

        Args:
            command_cls: The Command subclass to instantiate.
            raw: The raw input dictionary.

        Returns:
            A tuple of (command_instance, fields_set) where fields_set
            contains the names of fields present in the raw input.

        Raises:
            pydantic.ValidationError: If ``raw`` fails validation against
                the compiled pydantic schema.
            BoundaryValidationError: If ``from_payload`` rejects the
                validated payload while converting it to *command_cls*.
        """
        schema = self.compile_schema(command_cls)
        validated = schema.model_validate(raw)

        payload = validated.model_dump(mode="python", exclude_unset=True)
        return command_cls.from_payload(payload)
