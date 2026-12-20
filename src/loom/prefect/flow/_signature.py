"""Build a Prefect flow's parameter signature from a ``msgspec.Struct``.

Prefect 3 displays a typed parameter form in the UI for each flow run.
For loom ETLs the parameter set is described by the pipeline's
``ParamsT`` ``msgspec.Struct``, so the factory synthesises an
``inspect.Signature`` that mirrors its fields.
"""

from __future__ import annotations

import inspect
from collections.abc import Sequence
from typing import Any, Final, get_type_hints

import msgspec

from loom.core.errors import InvalidValue

ENV_SOURCE: Final = "the run's env parameter"
"""How a run's ``env`` parameter is named when it disagrees with the process."""


def signature_from_params_type(
    params_type: type[msgspec.Struct],
) -> list[inspect.Parameter]:
    """Return one ``inspect.Parameter`` per field of *params_type*.

    All fields are emitted as keyword-only without defaults so Prefect's
    form forces the operator to fill them (or accept the defaults that
    the YAML pre-binds at deploy time).

    Args:
        params_type: ``msgspec.Struct`` describing the ETL's parameters.

    Returns:
        Ordered list of parameters matching the struct's field order.
    """
    hints = get_type_hints(params_type)
    return [
        inspect.Parameter(
            name=field.name,
            kind=inspect.Parameter.KEYWORD_ONLY,
            default=inspect.Parameter.empty,
            annotation=hints.get(field.name, Any),
        )
        for field in msgspec.structs.fields(params_type)
    ]


def synthesise_flow_signature(
    params_type: type[msgspec.Struct],
    *,
    extra_parameters: Sequence[inspect.Parameter] = (),
) -> inspect.Signature:
    """Build the flow signature: user params + ``env`` + factory-specific extras.

    Every loom flow exposes ``env``, an
    :class:`~loom.core.environment.Environment` value: ``None`` by default,
    so the run resolves it like any loom process (``LOOM_ENV``, else
    production), and set by the deployment to the environment it was
    deployed for; each factory appends its own extras
    (``run_key``/``processes`` for ``etl_flow``, ``start_from`` for
    ``backfill_flow``, none for ``maintenance_flow``).

    Args:
        params_type: ``msgspec.Struct`` describing the ETL's parameters.
        extra_parameters: Keyword-only parameters appended after ``env``.

    Returns:
        The synthesised ``inspect.Signature``.

    Raises:
        InvalidValue: When *params_type* has a field named like a parameter of the flow.
    """
    env = inspect.Parameter(
        "env", inspect.Parameter.KEYWORD_ONLY, default=None, annotation=str | None
    )
    own = [env, *extra_parameters]
    fields = signature_from_params_type(params_type)
    reserved = {parameter.name for parameter in own}
    taken = [field.name for field in fields if field.name in reserved]
    if taken:
        raise InvalidValue(
            f"{params_type.__qualname__} has fields named like parameters of the flow: "
            f"{', '.join(taken)}; rename them"
        )
    return inspect.Signature(
        parameters=[*fields, *own],
        return_annotation=None,
    )


__all__ = [
    "signature_from_params_type",
    "synthesise_flow_signature",
]
