"""Data-driven self-description core (US7).

``loom.core.introspection`` is the neutral half of the feature: it knows how
to assemble one JSON-encodable document out of an application identity plus a
set of *references* to pillar contributors.  It resolves those references by
``importlib`` at call time, which is exactly what keeps ``loom.core`` free of
any pillar import (principle I, FR-050, SC-013) — the last test of this module
guards that containment in a clean interpreter.
"""

from __future__ import annotations

import sys
import types
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from loom.core.introspection import (
    AppIntrospection,
    ContributorRef,
    IntrospectionError,
)
from loom.testing import make
from tests.helpers.imports import import_delta

_MODULE_NAME = "tests.unit.core.introspection._describe_contributors"

_APP_NAME = "introspection-demo"
_APP_VERSION = "3.2.1"


def _echo(subject: Any, /) -> dict[str, Any]:
    """Contributor projecting its subject into a builtin mapping."""
    return {"seen": subject}


@pytest.fixture
def contributor_module() -> Iterator[str]:
    """Register an importable module exposing one callable and one plain value."""
    module = types.ModuleType(_MODULE_NAME)
    module.echo = _echo
    module.not_callable = "plain value"
    sys.modules[_MODULE_NAME] = module
    try:
        yield _MODULE_NAME
    finally:
        sys.modules.pop(_MODULE_NAME, None)


class TestDescriptionWithoutContributors:
    """An application that contributes nothing still describes itself."""

    def test_publishes_only_the_identity_when_there_are_no_contributors(self) -> None:
        """The identity section is the whole document when no pillar contributes."""
        app = make(AppIntrospection, name=_APP_NAME, version=_APP_VERSION, contributors=())

        assert app.describe() == {"app": {"name": _APP_NAME, "version": _APP_VERSION}}


class TestContributorResolution:
    """A contributor is a string until ``AppIntrospection.describe`` is actually called."""

    def test_describes_the_subject_under_its_section(self, contributor_module: str) -> None:
        ref = make(
            ContributorRef,
            section="agents",
            contributor=f"{contributor_module}:echo",
            subject=("alpha", "beta"),
        )
        app = make(AppIntrospection, name=_APP_NAME, version=_APP_VERSION, contributors=(ref,))

        assert app.describe() == {
            "app": {"name": _APP_NAME, "version": _APP_VERSION},
            "agents": {"seen": ("alpha", "beta")},
        }


class TestInvalidContributors:
    """Every unusable reference is reported as an ``IntrospectionError``."""

    @pytest.mark.parametrize(
        ("contributor", "message"),
        [
            pytest.param(
                "loom.core.introspection",
                "cannot be resolved: a reference is not in module:symbol form",
                id="malformed",
            ),
            pytest.param(
                "loom.core.introspection_absent_module:describe",
                "cannot be resolved: No module named 'loom.core.introspection_absent_module'",
                id="module",
            ),
            pytest.param("{module}:absent", "cannot be resolved: .*'absent'", id="attribute"),
            pytest.param("{module}:not_callable", "is not callable", id="not-callable"),
        ],
    )
    def test_an_unusable_reference_is_refused_with_its_reason(
        self, contributor_module: str, contributor: str, message: str
    ) -> None:
        ref = make(
            ContributorRef,
            section="agents",
            contributor=contributor.format(module=contributor_module),
            subject=(),
        )

        introspection = make(AppIntrospection, contributors=(ref,))
        with pytest.raises(IntrospectionError, match=message):
            introspection.describe()

    def test_an_attribute_error_while_the_module_imports_is_reported_as_unresolved(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        (tmp_path / "broken_contributor.py").write_text(
            "raise AttributeError('broken at import')\n"
        )
        monkeypatch.syspath_prepend(str(tmp_path))
        ref = make(
            ContributorRef, section="agents", contributor="broken_contributor:describe", subject=()
        )

        introspection = make(AppIntrospection, contributors=(ref,))
        with pytest.raises(IntrospectionError, match="cannot be resolved") as raised:
            introspection.describe()

        assert isinstance(raised.value.__cause__, AttributeError)

    @pytest.mark.parametrize(
        ("section", "copies", "message"),
        [
            ("agents", 2, "declared by more than one contributor"),
            ("app", 1, "reserved for the application identity"),
        ],
        ids=["duplicate", "reserved-app"],
    )
    def test_a_section_that_would_overwrite_another_is_refused(
        self, contributor_module: str, section: str, copies: int, message: str
    ) -> None:
        ref = make(
            ContributorRef, section=section, contributor=f"{contributor_module}:echo", subject=()
        )
        app = make(AppIntrospection, contributors=(ref,) * copies)

        with pytest.raises(IntrospectionError, match=message):
            app.describe()


_FORBIDDEN_ROOTS: tuple[str, ...] = (
    "loom.ai",
    "loom.rest",
    "loom.streaming",
    "loom.etl",
)

_FORBIDDEN_THIRD_PARTY: tuple[str, ...] = ("fastapi", "pydantic")


class TestImportContainment:
    """Importing the core package must not drag a single pillar in (principle I)."""

    def test_importing_introspection_pulls_in_no_pillar(self) -> None:
        """No ``loom.ai`` / ``loom.rest`` / ``loom.streaming`` / ``loom.etl`` module appears."""
        assert import_delta("loom.core.introspection").under(*_FORBIDDEN_ROOTS) == frozenset()

    def test_importing_introspection_does_not_pull_in_fastapi_or_pydantic(self) -> None:
        """The REST stack is not a dependency of describing an application."""
        leaked = sorted(
            import_delta("loom.core.introspection").third_party & set(_FORBIDDEN_THIRD_PARTY)
        )

        assert leaked == []
