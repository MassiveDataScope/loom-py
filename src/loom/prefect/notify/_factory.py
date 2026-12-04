"""Factory that maps the YAML ``notifications:`` block to Notifier instances."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import Any

from loom.core.model.redaction import Dsn
from loom.prefect.notify._format import NotifyFilter
from loom.prefect.notify._port import Notifier
from loom.prefect.notify._slack import SlackNotifier
from loom.prefect.notify._sns import SnsNotifier


def _build_slack(cfg: dict[str, Any]) -> Notifier | None:
    webhook = str(cfg.get("webhook_url") or "").strip()
    if not webhook:
        return None
    return SlackNotifier(
        webhook_url=Dsn(webhook),
        channel=cfg.get("channel"),
        notify_filter=NotifyFilter.from_mapping(cfg),
    )


def _build_sns(cfg: dict[str, Any], aws: Mapping[str, Any] | None = None) -> Notifier | None:
    topic_arn = (cfg.get("topic_arn") or "").strip()
    if not topic_arn:
        return None
    return SnsNotifier(
        topic_arn=topic_arn,
        aws=aws,
        notify_filter=NotifyFilter.from_mapping(cfg),
    )


_BUILDERS: dict[str, Callable[[dict[str, Any]], Notifier | None]] = {
    "slack": _build_slack,
    "sns": _build_sns,
}


def build_notifiers(
    block: Iterable[dict[str, Any]] | None, *, aws: Mapping[str, Any] | None = None
) -> tuple[Notifier, ...]:
    """Parse the YAML ``notifications:`` list into Notifier instances.

    Args:
        block: List of dicts from the YAML. ``None`` or empty returns ``()``.
        aws: The ``aws:`` section of the YAML, which the built-in ``sns``
            notifier's client inherits.

    Returns:
        Tuple of constructed notifiers.

    Raises:
        ValueError: When an entry omits ``kind``, references an unknown
            notifier kind, or sets ``on_failure``, ``on_completion`` or
            ``on_crashed`` to something other than a boolean.
    """
    if not block:
        return ()
    out: list[Notifier] = []
    for entry in block:
        kind = entry.get("kind")
        if not kind:
            raise ValueError("notifications: every entry must declare 'kind'")
        builder = _BUILDERS.get(kind)
        if builder is None:
            raise ValueError(
                f"notifications: unknown notifier kind {kind!r}. Available: {sorted(_BUILDERS)}"
            )
        instance = _build_sns(entry, aws) if builder is _build_sns else builder(entry)
        if instance is not None:
            out.append(instance)
    return tuple(out)


def register_notifier(kind: str, builder: Callable[[dict[str, Any]], Notifier | None]) -> None:
    """Register a new notifier kind for ``build_notifiers``.

    Args:
        kind: Identifier used in YAML ``kind:`` field.
        builder: Callable that turns a config dict into a Notifier.
    """
    _BUILDERS[kind] = builder


__all__ = ["build_notifiers", "register_notifier"]
