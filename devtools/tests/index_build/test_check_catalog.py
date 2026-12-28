"""CheckCatalog: the deploy checks of a loom-py checkout, read with ast."""

from __future__ import annotations

import textwrap
from pathlib import Path

import pytest

from loom_devtools.index_build.check_catalog import CatalogedCheck, CheckCatalog, CheckLevel
from loom_devtools.index_build.docs_corpus import DocsCorpus, DocSection
from loom_devtools.index_build.source import LoomSource

REPOSITORY = Path(__file__).resolve().parents[3]

CURRENT_CHECK_IDS = [
    "loom.audit.W001",
    "loom.config.W001",
    "loom.config.W002",
    "loom.cursors.E001",
    "loom.cursors.E002",
    "loom.discovery.W001",
    "loom.etl.E001",
    "loom.etl.W001",
    "loom.logger.E001",
    "loom.logger.E002",
    "loom.rest.E001",
    "loom.rest.E002",
    "loom.rest.E003",
    "loom.rest.E004",
    "loom.rest.E005",
    "loom.rest.E006",
    "loom.rest.W001",
    "loom.rest.W002",
    "loom.rest.W003",
    "loom.rest.W004",
    "loom.rest.W005",
    "loom.schema.E001",
    "loom.schema.E002",
    "loom.schema.E003",
    "loom.secrets.E002",
    "loom.secrets.E003",
    "loom.secrets.E004",
    "loom.secrets.W001",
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


_NO_DOCS = DocsCorpus(())


class _Checkout:
    """A throwaway checkout: ``src/loom`` with ``core/checks.py``."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.write("src/loom/__init__.py")
        self.write("src/loom/core/__init__.py")
        self.write("src/loom/core/checks.py", _CHECKS_MODULE)

    def write(self, relative: str, text: str = "") -> None:
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(textwrap.dedent(text), encoding="utf-8")

    def checks(self, docs: DocsCorpus = _NO_DOCS) -> dict[str, CatalogedCheck]:
        catalog = CheckCatalog.read(LoomSource.read(self.root), docs)
        return {check.id: check for check in catalog.checks}


def _docs(*pages: tuple[str, str, str]) -> DocsCorpus:
    """A corpus of one section per ``(slug, heading, body)``, in the order given."""
    return DocsCorpus(
        tuple(DocSection(slug, heading, heading, 2, body) for slug, heading, body in pages)
    )


@pytest.fixture
def checkout(tmp_path: Path) -> _Checkout:
    """A loom package with ``core/checks.py`` and nothing else."""
    return _Checkout(tmp_path)


@pytest.fixture(scope="module")
def real_checks() -> dict[str, CatalogedCheck]:
    """The checks of this repository."""
    catalog = CheckCatalog.read(LoomSource.read(REPOSITORY), DocsCorpus.read(REPOSITORY / "docs"))
    return {check.id: check for check in catalog.checks}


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
            checkout.checks()


class TestCheckCatalogDocs:
    def test_points_to_the_first_section_citing_the_id(self, checkout: _Checkout) -> None:
        checkout.write("src/loom/web/checks.py", 'A_CHECK = "loom.web.E001"\n')
        docs = _docs(
            ("guides/a.md#unrelated", "Unrelated", "Nothing here."),
            ("guides/b.md#deploy-checks", "Deploy checks", "`loom.web.E001` refuses it."),
            ("guides/c.md#later", "Later", "loom.web.E001 again."),
        )

        check = checkout.checks(docs)["loom.web.E001"]

        assert check.docs_slug == "guides/b.md#deploy-checks"

    def test_a_heading_naming_the_id_cites_it(self, checkout: _Checkout) -> None:
        checkout.write("src/loom/web/checks.py", 'A_CHECK = "loom.web.E001"\n')
        docs = _docs(("reference/checks.md#loomwebe001", "loom.web.E001", "Refuses it."))

        check = checkout.checks(docs)["loom.web.E001"]

        assert check.docs_slug == "reference/checks.md#loomwebe001"

    @pytest.mark.parametrize(
        ("preferred", "other"),
        [
            ("getting-started/rest.md", "guides/rest.md"),
            ("guides/rest.md", "reference/cli.md"),
            ("reference/cli.md", "rest/identity.md"),
            ("rest/identity.md", "architecture/adr/0005-checks.md"),
        ],
        ids=[
            "getting started before guides",
            "guides before reference",
            "reference before area pages",
            "area pages before decision records",
        ],
    )
    def test_prefers_a_kind_of_page_whatever_the_path_order(
        self, checkout: _Checkout, preferred: str, other: str
    ) -> None:
        checkout.write("src/loom/web/checks.py", 'A_CHECK = "loom.web.E001"\n')
        docs = _docs(
            (f"{other}#checks", "Checks", "loom.web.E001"),
            (f"{preferred}#checks", "Checks", "loom.web.E001"),
        )

        check = checkout.checks(docs)["loom.web.E001"]

        assert check.docs_slug == f"{preferred}#checks"

    def test_has_no_docs_slug_when_no_section_cites_the_id(self, checkout: _Checkout) -> None:
        checkout.write("src/loom/web/checks.py", 'A_CHECK = "loom.web.E001"\n')
        docs = _docs(("guides/guide.md#guide", "Guide", "loom.web.E0011 is another id."))

        check = checkout.checks(docs)["loom.web.E001"]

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

    @pytest.mark.parametrize(
        ("check_id", "docs_slug"),
        [
            ("loom.rest.E002", "rest/identity.md#hardening-rules"),
            ("loom.cursors.E001", "getting-started/composition.md#workers-without-models"),
        ],
        ids=["an area page", "a getting-started page before the decision record"],
    )
    def test_points_to_the_docs(
        self, real_checks: dict[str, CatalogedCheck], check_id: str, docs_slug: str
    ) -> None:
        check = real_checks[check_id]

        assert check.docs_slug == docs_slug
