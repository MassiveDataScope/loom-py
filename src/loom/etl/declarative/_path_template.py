"""Placeholders in the paths of file sources and targets."""

from __future__ import annotations

import string
from dataclasses import dataclass
from typing import Any

from loom.core.errors import InvalidValue

__all__ = ["PathTemplate"]


@dataclass(frozen=True, slots=True)
class PathTemplate:
    """A file path or URI whose ``{field}`` placeholders name params of the run.

    Placeholders use :meth:`str.format` semantics, so attribute access
    (``{run_date.month}``) and format specs (``{run_date:%Y%m%d}``) are
    supported. Literal braces are escaped by doubling (``{{`` / ``}}``).

    Args:
        text: File path or URI, possibly containing placeholders.

    Example::

        PathTemplate("s3://sales/{run_date:%Y%m%d}.csv").resolve(params)
    """

    text: str

    @property
    def fields(self) -> tuple[str, ...]:
        """The root params fields the placeholders name, once each, in order of appearance.

        Raises:
            InvalidValue: When a placeholder is positional (``{}`` / ``{0}``) —
                only named params fields can be resolved.
        """
        fields: dict[str, None] = {}
        for _literal, field_name, _spec, _conv in string.Formatter().parse(self.text):
            if field_name is None:
                continue
            root = field_name.split(".")[0].split("[")[0]
            if root == "" or root.isdigit():
                raise InvalidValue(
                    "File path template uses a positional placeholder; "
                    "only named placeholders matching params fields are supported "
                    "(e.g. '{run_date}')."
                )
            fields[root] = None
        return tuple(fields)

    def resolve(self, params_instance: Any) -> str:
        """The path with every placeholder replaced by its value in *params_instance*.

        Args:
            params_instance: Concrete params for the current run; each root
                placeholder must be an attribute of it.

        Returns:
            The resolved path. A path without placeholders is returned unchanged.

        Raises:
            InvalidValue: When a placeholder has no matching attribute on the
                params instance, or *params_instance* is ``None`` while the
                path contains placeholders.
        """
        fields = self.fields
        if not fields:
            return self.text
        if params_instance is None:
            raise InvalidValue(
                "File path template requires params to resolve "
                f"{list(fields)!r}, but no params instance was provided."
            )
        missing = [name for name in fields if not hasattr(params_instance, name)]
        if missing:
            available = sorted(name for name in dir(params_instance) if not name.startswith("_"))
            raise InvalidValue(
                "File path template references unknown params "
                f"field(s) {missing!r}. Available fields: {available!r}."
            )
        return self.text.format(**{name: getattr(params_instance, name) for name in fields})
