"""CheckCatalog: the deploy checks of a loom-py checkout, read with ast."""

from __future__ import annotations

import textwrap
from pathlib import Path

import pytest

from loom_devtools.index_build.check_catalog import CatalogedCheck, CheckCatalog, CheckLevel
from loom_devtools.index_build.source import LoomSource

REPOSITORY = Path(__file__).resolve().parents[3]

CURRENT_CHECK_IDS = [
    "loom.audit.W001",
    "loom.config.W001",
    "loom.cursors.E001",
    "loom.discovery.W001",
    "loom.logger.E001",
    "loom.logger.E002",
    "loom.rest.E001",
    "loom.rest.E002",
    "loom.rest.E003",
    "loom.rest.E004",
    "loom.rest.E005",
    "loom.rest.W001",
    "loom.rest.W002",
]
"""Every check id of this repository, from its ``*_CHECK`` constants.

``loom.cursors.E001`` is ``CURSOR_SIGNING_CHECK``; ``_AUDIT_SHAPE_CHECK``
(``audit.shape``) is not an id. A new check in loom updates this list.
"""

_CHECKS_MODULE = '''
import re
from typing import Final

CHECK_ID: Final = re.compile(r"[a-z][a-z0-9_]*(?:\\.[a-z][a-z0-9_]*)*\\.[EW]\\d{3}")
"""Shape of a check id."""
'''


class _Checkout:
    """A throwaway checkout: ``src/loom`` with ``core/checks.py``, and ``docs``."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.write("src/loom/__init__.py")
        self.write("src/loom/core/__init__.py")
        self.write("src/loom/core/checks.py", _CHECKS_MODULE)

    def write(self, relative: str, text: str = "") -> None:
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(textwrap.dedent(text), encoding="utf-8")

    def checks(self) -> dict[str, CatalogedCheck]:
        return {check.id: check for check in CheckCatalog.read(self.root).checks}


@pytest.fixture
def checkout(tmp_path: Path) -> _Checkout:
    """A loom package with ``core/checks.py`` and nothing else."""
    return _Checkout(tmp_path)


@pytest.fixture(scope="module")
def real_checks() -> dict[str, CatalogedCheck]:
    """The checks of this repository."""
    return {check.id: check for check in CheckCatalog.read(REPOSITORY).checks}


class TestCheckCatalogIds:
    def test_reads_literal_and_area_f_string_ids(self, checkout: _Checkout) -> None:
        checkout.write(
            "src/loom/web/checks.py",
            '''
            _AREA = "loom.web"

            LOGIN_CHECK = f"{_AREA}.E001"
            """Id of the check refusing an anonymous API."""

            DOCS_CHECK = "loom.web.W001"
            ''',
        )

        checks = checkout.checks()

        assert {check_id: check.summary for check_id, check in checks.items()} == {
            "loom.web.E001": "Id of the check refusing an anonymous API.",
            "loom.web.W001": None,
        }

    def test_drops_constants_that_are_not_check_ids(self, checkout: _Checkout) -> None:
        checkout.write(
            "src/loom/stores/integrity.py",
            '''
            """An id in a docstring is not a check: ``loom.doc.W001``."""

            _AUDIT_SHAPE_CHECK = "audit.shape"
            DYNAMIC_CHECK = f"{area()}.E001"
            NOT_A_CONSTANT = "loom.other.E001"


            def register(name: str) -> None: ...


            register(_AUDIT_SHAPE_CHECK)
            ''',
        )

        checks = checkout.checks()

        assert checks == {}

    def test_takes_the_level_and_the_area_from_the_id(self, checkout: _Checkout) -> None:
        checkout.write("src/loom/web/checks.py", 'A_CHECK = "loom.web.api.E001"\n')

        check = checkout.checks()["loom.web.api.E001"]

        assert (check.level, check.area) == (CheckLevel.ERROR, "loom.web.api")


class TestCheckCatalogRegistration:
    def test_a_check_belongs_to_the_module_that_registers_it(self, checkout: _Checkout) -> None:
        checkout.write(
            "src/loom/cursor/__init__.py",
            '''
            SIGNING_CHECK = "loom.cursors.E001"
            """Id of the signing check."""
            ''',
        )
        checkout.write(
            "src/loom/cursor/checks.py",
            '''
            """Deploy check of cursors: unsigned tokens."""

            from . import SIGNING_CHECK as SIGNED

            CHECKS = CheckSet()


            @CHECKS.register(SIGNED)
            def _signed(config: object) -> None: ...
            ''',
        )

        check = checkout.checks()["loom.cursors.E001"]

        assert (check.module, check.constant, check.summary, check.area_summary) == (
            "loom.cursor.checks",
            "loom.cursor.SIGNING_CHECK",
            "Id of the signing check.",
            "Deploy check of cursors: unsigned tokens.",
        )

    def test_reads_deploy_check_and_register_run_check(self, checkout: _Checkout) -> None:
        checkout.write(
            "src/loom/area/ids.py",
            'DEPLOYED_CHECK = "loom.area.W001"\nRUN_CHECK = "loom.area.W002"\n',
        )
        checkout.write(
            "src/loom/area/checks.py",
            """
            from loom.area.ids import DEPLOYED_CHECK, RUN_CHECK


            @deploy_check(DEPLOYED_CHECK)
            def _deployed() -> None: ...


            CHECKS.register_run_check(RUN_CHECK)(lambda: None)
            """,
        )

        checks = checkout.checks()

        assert {check_id: check.module for check_id, check in checks.items()} == {
            "loom.area.W001": "loom.area.checks",
            "loom.area.W002": "loom.area.checks",
        }

    def test_an_unregistered_check_belongs_to_the_module_that_defines_it(
        self, checkout: _Checkout
    ) -> None:
        checkout.write("src/loom/area/ids.py", 'LONELY_CHECK = "loom.area.E001"\n')

        check = checkout.checks()["loom.area.E001"]

        assert check.module == "loom.area.ids"


class TestCheckCatalogSource:
    def test_refuses_a_checkout_whose_checks_module_has_no_id_pattern(
        self, checkout: _Checkout
    ) -> None:
        checkout.write("src/loom/core/checks.py", "CHECK_ID = build_pattern()\n")

        with pytest.raises(ValueError, match=r"loom\.core\.checks defines no static CHECK_ID"):
            CheckCatalog.read(checkout.root)

    def test_reads_the_checks_of_an_already_parsed_source(
        self, checkout: _Checkout, tmp_path_factory: pytest.TempPathFactory
    ) -> None:
        checkout.write("src/loom/web/checks.py", 'A_CHECK = "loom.web.E001"\n')
        elsewhere = _Checkout(tmp_path_factory.mktemp("elsewhere"))

        catalog = CheckCatalog.read(elsewhere.root, LoomSource.read(checkout.root))

        assert [check.id for check in catalog.checks] == ["loom.web.E001"]


class TestCheckCatalogDocs:
    def test_points_to_the_first_docs_section_citing_the_id(self, checkout: _Checkout) -> None:
        checkout.write("src/loom/web/checks.py", 'A_CHECK = "loom.web.E001"\n')
        checkout.write(
            "docs/b-guide.md",
            """
            # Guide

            ## Deploy checks: the `web` area

            ```bash
            # run them
            loom check --deploy
            ```

            `loom.web.E001` refuses it.
            """,
        )
        checkout.write("docs/c-later.md", "# Later\n\nloom.web.E001 again.\n")
        checkout.write("docs/a-first.md", "# Unrelated\n\nNothing here.\n")

        check = checkout.checks()["loom.web.E001"]

        assert check.docs_slug == "b-guide.md#deploy-checks-the-web-area"

    def test_has_no_docs_slug_when_no_section_cites_the_id(self, checkout: _Checkout) -> None:
        checkout.write("src/loom/web/checks.py", 'A_CHECK = "loom.web.E001"\n')
        checkout.write("docs/guide.md", "# Guide\n\nloom.web.E0011 is another id.\n")

        check = checkout.checks()["loom.web.E001"]

        assert check.docs_slug is None


class TestCheckCatalogOnThisRepository:
    def test_lists_every_current_check_id(self, real_checks: dict[str, CatalogedCheck]) -> None:
        assert sorted(real_checks) == CURRENT_CHECK_IDS

    def test_the_cursor_check_is_registered_outside_its_defining_module(
        self, real_checks: dict[str, CatalogedCheck]
    ) -> None:
        cursor = real_checks["loom.cursors.E001"]

        assert (cursor.constant, cursor.module, cursor.level) == (
            "loom.core.stores.repository.cursor.CURSOR_SIGNING_CHECK",
            "loom.core.stores.repository.checks",
            CheckLevel.ERROR,
        )

    def test_reads_the_rest_area_from_its_f_strings(
        self, real_checks: dict[str, CatalogedCheck]
    ) -> None:
        public_write = real_checks["loom.rest.W002"]

        assert (public_write.module, public_write.level, public_write.summary) == (
            "loom.rest.checks",
            CheckLevel.WARNING,
            "Id of the check warning that a served route changes state without credentials.",
        )

    def test_points_to_the_docs(self, real_checks: dict[str, CatalogedCheck]) -> None:
        audience = real_checks["loom.rest.E002"]

        assert audience.docs_slug == "rest/identity.md#hardening-rules"
