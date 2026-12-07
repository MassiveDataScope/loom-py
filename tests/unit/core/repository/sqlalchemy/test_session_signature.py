"""A session-scoped method advertises its caller-facing signature."""

import sys
from inspect import Parameter, signature
from typing import TYPE_CHECKING

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from loom.stores.sqlalchemy.repository import with_session_scope

from ._doubles import _AuditRows

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession as InjectedSession


class TestSessionSignature:
    @pytest.mark.skipif(sys.version_info < (3, 14), reason="requires deferred annotations")
    async def test_a_return_annotation_can_reference_the_class_being_defined(
        self, audit_rows: _AuditRows
    ) -> None:
        class Repo(_AuditRows):
            @with_session_scope(write=False)
            async def load(self, session: AsyncSession) -> Repo:  # noqa: F821
                return self

        repo = Repo(
            audit_rows.session_manager, audit_rows.model, cursor_codec=audit_rows.cursor_codec
        )

        assert await repo.load() is repo

    @pytest.mark.skipif(sys.version_info < (3, 14), reason="requires deferred annotations")
    async def test_the_injected_session_annotation_can_be_type_checking_only(
        self, audit_rows: _AuditRows
    ) -> None:
        class Repo(_AuditRows):
            @with_session_scope(write=False)
            async def load(self, session: InjectedSession) -> bool:
                return session is self.session_manager.active_session

        repo = Repo(
            audit_rows.session_manager, audit_rows.model, cursor_codec=audit_rows.cursor_codec
        )

        assert await repo.load() is True

    async def test_the_original_receiver_coexists_with_keywords_named_self(
        self, audit_rows: _AuditRows
    ) -> None:
        class Repo(_AuditRows):
            @with_session_scope(write=False)
            async def load(repo, session: AsyncSession, /, **self: bool) -> dict[str, bool]:
                return self

        repo = Repo(
            audit_rows.session_manager, audit_rows.model, cursor_codec=audit_rows.cursor_codec
        )

        assert (tuple(signature(Repo.load).parameters.values()), await repo.load(self=True)) == (
            (
                Parameter("repo", Parameter.POSITIONAL_ONLY),
                Parameter("self", Parameter.VAR_KEYWORD, annotation=bool),
            ),
            {"self": True},
        )
