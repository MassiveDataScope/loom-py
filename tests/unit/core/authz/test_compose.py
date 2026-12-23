"""Composition of a fixed base catalog with custom roles under a ceiling (T021, FR-031)."""

from __future__ import annotations

from dataclasses import replace

import pytest

from loom.core.authz import (
    CompositionRules,
    Grant,
    Permission,
    RoleCatalog,
    RoleSpec,
    Scope,
    SubjectGrants,
)
from loom.testing import make

READ = make(Permission, name="catalog.read")
QUERY = make(Permission, name="query.run")
OPERATE = make(Permission, name="etl.operate")
MANAGE = make(Permission, name="members.manage")
ALL = (READ, QUERY, OPERATE, MANAGE)

BASE = RoleCatalog.from_specs(
    ALL,
    {
        "viewer": make(RoleSpec, permissions=frozenset({"catalog.read"})),
        "admin": make(
            RoleSpec,
            permissions=frozenset({"query.run", "etl.operate", "members.manage"}),
            extends=("viewer",),
        ),
        "platform": make(RoleSpec, permissions=frozenset()),
    },
)


class TestRoleComposition:
    def test_every_rule_is_required_and_the_ceiling_is_never_none(
        self, composition_rules: CompositionRules
    ) -> None:
        with pytest.raises(TypeError):
            CompositionRules(custom_prefix="custom:", may_extend_base=True)  # type: ignore[call-arg]
        with pytest.raises(ValueError, match="ceiling"):
            replace(composition_rules, ceiling=None)

    def test_a_custom_role_is_named_by_prefix_namespace_and_name(
        self, composition_rules: CompositionRules
    ) -> None:
        custom = {
            "analyst": make(RoleSpec, permissions=frozenset({"query.run"}), extends=("viewer",))
        }

        catalog = RoleCatalog.compose(BASE, custom, composition_rules, namespace="acme")

        assert catalog.role("custom:acme/analyst").permissions == {READ, QUERY}
        assert catalog.role("admin") is BASE.role("admin")

    def test_a_permission_above_the_ceiling_is_rejected(
        self, composition_rules: CompositionRules
    ) -> None:
        custom = {"boss": make(RoleSpec, permissions=frozenset({"members.manage"}))}

        with pytest.raises(ValueError, match="above the ceiling"):
            RoleCatalog.compose(BASE, custom, composition_rules, namespace="acme")

    def test_an_inherited_permission_above_the_ceiling_is_rejected_too(
        self, composition_rules: CompositionRules
    ) -> None:
        custom = {"shadow": make(RoleSpec, extends=("admin",))}

        with pytest.raises(ValueError, match="above the ceiling"):
            RoleCatalog.compose(BASE, custom, composition_rules, namespace="acme")

    def test_a_custom_role_cannot_take_a_base_name(
        self, composition_rules: CompositionRules
    ) -> None:
        base = RoleCatalog.from_specs(
            ALL, {"custom:acme/viewer": make(RoleSpec, permissions=frozenset({"catalog.read"}))}
        )
        custom = {"viewer": make(RoleSpec, permissions=frozenset({"catalog.read"}))}

        with pytest.raises(ValueError, match="name of a base role"):
            RoleCatalog.compose(base, custom, composition_rules, namespace="acme")

    def test_a_non_extensible_base_role_cannot_be_extended(
        self, composition_rules: CompositionRules
    ) -> None:
        custom = {"ops": make(RoleSpec, extends=("platform",))}

        with pytest.raises(ValueError, match="not extensible"):
            RoleCatalog.compose(BASE, custom, composition_rules, namespace="acme")

    def test_extending_base_roles_can_be_disabled_entirely(
        self, composition_rules: CompositionRules
    ) -> None:
        custom = {"analyst": make(RoleSpec, extends=("viewer",))}

        restricted_rules = replace(composition_rules, may_extend_base=False)

        with pytest.raises(ValueError, match="may not extend base roles"):
            RoleCatalog.compose(BASE, custom, restricted_rules, namespace="acme")

    def test_the_same_custom_name_in_two_namespaces_yields_two_roles(
        self, composition_rules: CompositionRules
    ) -> None:
        custom = {"analyst": make(RoleSpec, permissions=frozenset({"query.run"}))}

        acme = RoleCatalog.compose(BASE, custom, composition_rules, namespace="acme")
        globex = RoleCatalog.compose(BASE, custom, composition_rules, namespace="globex")

        assert "custom:acme/analyst" in {role.name for role in acme.roles}
        assert "custom:globex/analyst" in {role.name for role in globex.roles}
        assert acme.permissions_of("custom:globex/analyst") is None

    @pytest.mark.parametrize("namespace", ["", "a/b"])
    def test_an_empty_or_slashed_namespace_is_rejected(
        self, namespace: str, composition_rules: CompositionRules
    ) -> None:
        custom = {"analyst": make(RoleSpec, permissions=frozenset({"query.run"}))}

        with pytest.raises(ValueError, match="namespace"):
            RoleCatalog.compose(BASE, custom, composition_rules, namespace=namespace)

    @pytest.mark.parametrize("name", ["", "a/b"])
    def test_an_empty_or_slashed_custom_name_is_rejected(
        self, name: str, composition_rules: CompositionRules
    ) -> None:
        custom = {name: make(RoleSpec, permissions=frozenset({"query.run"}))}

        with pytest.raises(ValueError, match="custom role name"):
            RoleCatalog.compose(BASE, custom, composition_rules, namespace="acme")

    def test_the_digest_changes_with_a_custom_role(
        self, composition_rules: CompositionRules
    ) -> None:
        custom = {"analyst": make(RoleSpec, permissions=frozenset({"query.run"}))}

        composed = RoleCatalog.compose(BASE, custom, composition_rules, namespace="acme")

        assert composed.digest() != BASE.digest()
        assert (
            RoleCatalog.compose(BASE, {}, composition_rules, namespace="acme").digest()
            == BASE.digest()
        )

    def test_a_grant_on_a_removed_custom_role_is_inert(
        self, composition_rules: CompositionRules
    ) -> None:
        grant = make(
            Grant, subject="ana", role="custom:acme/analyst", scope=make(Scope, path=("acme",))
        )
        with_role = RoleCatalog.compose(
            BASE,
            {"analyst": make(RoleSpec, permissions=frozenset({"query.run"}))},
            composition_rules,
            namespace="acme",
        )
        without_role = RoleCatalog.compose(BASE, {}, composition_rules, namespace="acme")

        assert SubjectGrants(with_role, [grant]).decide(QUERY, make(Scope, path=("acme", "sales")))
        assert not SubjectGrants(without_role, [grant]).decide(
            QUERY, make(Scope, path=("acme", "sales"))
        )

    def test_holders_of_an_edited_custom_role_are_rechecked_with_can_grant(
        self, composition_rules: CompositionRules
    ) -> None:
        """P3: widening a custom role must be allowed for every holder as a fresh grant."""
        granter = [make(Grant, subject="ana", role="admin", scope=make(Scope, path=("acme",)))]
        widened = RoleCatalog.compose(
            BASE,
            {"analyst": make(RoleSpec, permissions=frozenset({"query.run", "etl.operate"}))},
            composition_rules,
            namespace="acme",
        )
        holder_scope = make(Scope, path=("acme", "sales"))

        check = SubjectGrants(widened, granter).can_grant(
            "custom:acme/analyst", holder_scope, delegate=MANAGE
        )

        assert check
        outsider = [make(Grant, subject="bob", role="admin", scope=make(Scope, path=("globex",)))]
        assert not SubjectGrants(widened, outsider).can_grant(
            "custom:acme/analyst", holder_scope, delegate=MANAGE
        )
