"""The ``aws:`` section as the default of every ``AwsClientConfig`` a section holds."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, get_args, get_origin

import msgspec

from loom.core.connections.aws.config import AwsClientConfig
from loom.core.model.inference import Annotation

if TYPE_CHECKING:
    from loom.core.config.context import ConfigContext


class AwsInheritance:
    """Fills, key by key, every ``AwsClientConfig`` field written in a section from ``aws:``.

    A field typed :class:`AwsClientConfig` or a subclass, at any depth of
    structs, optional fields, lists and mappings, takes what it does not set
    from the section, exactly as the store plugins and the SQS transport do
    through :meth:`AwsClientConfig.inherit_from`. A field that is not written
    keeps its default.

    Args:
        section: Returns the ``aws:`` section, empty when there is none; called
            only when a field takes from it.
    """

    def __init__(self, section: Callable[[], Mapping[str, Any]]) -> None:
        self._section = section

    @classmethod
    def resolved(cls, ctx: ConfigContext) -> AwsInheritance:
        """The inheritance from the ``aws:`` section of *ctx*, its placeholders resolved.

        Data with no AWS client settings does not need the placeholders to resolve.
        """
        from loom.core.config.keys import ConfigSection

        return cls(lambda: ctx.section_or_default(ConfigSection.AWS, dict, {}))

    @classmethod
    def as_written(cls, ctx: ConfigContext) -> AwsInheritance:
        """The inheritance from the ``aws:`` section of *ctx* as written, resolving nothing."""
        from loom.core.config.keys import ConfigSection

        written = ctx.raw(ConfigSection.AWS, {})
        return cls(lambda: written if isinstance(written, dict) else {})

    def apply(self, target: Any, written: Any, path: str) -> Any:
        """Return *written*, the data of a *target*, with every AWS client field filled in.

        Args:
            target: The type *written* decodes into.
            written: The section data; anything *target* does not describe is returned as is.
            path: Dotted path of *written*, for the messages.

        Returns:
            The data, a copy where a field was filled in.

        Raises:
            ConfigError: As :meth:`AwsClientConfig.inherit_from`.
        """
        stripped = Annotation(target).column_base.annotation
        if stripped is not target:
            return self.apply(stripped, written, path)
        origin = get_origin(target)
        if origin is list and isinstance(written, list):
            (item,) = get_args(target)
            return [
                self.apply(item, value, f"{path}.{index}") for index, value in enumerate(written)
            ]
        if origin is dict and isinstance(written, dict):
            _, value_type = get_args(target)
            return {
                key: self.apply(value_type, value, f"{path}.{key}")
                for key, value in written.items()
            }
        if isinstance(target, type) and issubclass(target, msgspec.Struct):
            return self._apply_to_struct(target, written, path)
        return written

    def _apply_to_struct(self, target: type[msgspec.Struct], written: Any, path: str) -> Any:
        if not isinstance(written, dict):
            return written
        if issubclass(target, AwsClientConfig):
            return target.inherit_from(self._section(), written, path)
        fields = {field.encode_name: field.type for field in msgspec.structs.fields(target)}
        return {
            key: self.apply(fields[key], value, f"{path}.{key}") if key in fields else value
            for key, value in written.items()
        }


__all__ = ["AwsInheritance"]
