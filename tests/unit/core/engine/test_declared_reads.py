"""A use case that reads a field, column or parameter that does not exist is refused at start-up."""

from __future__ import annotations

from datetime import time
from enum import StrEnum
from typing import Annotated, Any

import msgspec
import pytest

from loom.core.command import Command, Computed, Patch
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.errors import CompilationError
from loom.core.model import BaseModel, ColumnField, LoomFrozenStruct
from loom.core.use_case import Compute, Exists, F, Input, Load, Rule, UseCase
from loom.core.use_case.field_ref import FieldRef

from .conftest import DeclareUseCase


class Address(LoomFrozenStruct, frozen=True):
    city: str


class Plan(StrEnum):
    FREE = "free"


class Signup(Command, frozen=True):
    email: str
    nickname: Patch[str | None]
    address: Address | None = None
    labels: dict[str, str] = {}
    slug: Computed[str] = ""
    plan: Plan = Plan.FREE
    city: Annotated[str, msgspec.Meta(max_length=80)] = ""
    call_at: time | None = None

    @property
    def domain(self) -> str:
        return self.email.partition("@")[2]


class Member(BaseModel):
    __tablename__ = "declared_reads_members"
    id: int = ColumnField(primary_key=True)
    email: str = ColumnField()


class TestDeclaredReads:
    @pytest.mark.parametrize(
        ("lookup", "message"),
        [
            pytest.param(
                Exists(Member, from_command="mail", against="email"),
                r"Exists\(\) Member: F\(Signup\)\.mail: Signup has no field 'mail'",
                id="exists-command-field",
            ),
            pytest.param(
                Exists(Member, from_command="email", against="mail"),
                r"Exists\(\) Member: against='mail' is not a column of Member",
                id="exists-column",
            ),
            pytest.param(
                Load(Member, from_command="mail", against="email"),
                r"Load\(\) Member: F\(Signup\)\.mail: Signup has no field 'mail'",
                id="load-command-field",
            ),
            pytest.param(
                Load(Member, from_command="email", against="mail"),
                r"Load\(\) Member: against='mail' is not a column of Member",
                id="load-column",
            ),
        ],
    )
    def test_a_lookup_of_a_missing_name_is_refused(self, lookup: Any, message: str) -> None:
        class FindMember(UseCase[Any, None]):
            async def execute(self, command: Signup = Input(), found: Any = lookup) -> None:
                return None

        with pytest.raises(CompilationError, match=message):
            UseCaseCompiler().compile(FindMember)

    @pytest.mark.parametrize(
        ("rule", "message"),
        [
            pytest.param(
                Rule.check(F(Signup).mail, via=str), "Signup has no field 'mail'", id="check"
            ),
            pytest.param(
                Rule.require_present(F(Signup).mail), "Signup has no field 'mail'", id="required"
            ),
            pytest.param(
                Rule.check(F(Signup).email, via=str).when_present(
                    F(Signup).nickname | F(Signup).mail
                ),
                "Signup has no field 'mail'",
                id="predicate",
            ),
            pytest.param(
                Rule.check(F(Signup).address.town, via=str),
                r"F\(Signup\)\.address\.town: Address has no field 'town'",
                id="nested",
            ),
            pytest.param(
                Rule.check(F(Signup).email.host, via=str),
                r"F\(Signup\)\.email\.host: str has no field 'host'",
                id="below-a-plain-value",
            ),
            pytest.param(
                Rule.require_present(F(Signup).mail).from_command(),
                "Signup has no field 'mail'",
                id="required-with-the-command",
            ),
            pytest.param(
                Rule.check(F(Signup).email, via=str).from_params("tenant"),
                r"from_params\('tenant'\): execute has no parameter 'tenant'",
                id="parameter",
            ),
        ],
    )
    def test_a_rule_reading_a_missing_name_is_refused(
        self, declare_use_case: DeclareUseCase, rule: Rule, message: str
    ) -> None:
        use_case = declare_use_case(Signup, rules=(rule,))

        with pytest.raises(CompilationError, match=rf"\.rules: .*{message}"):
            UseCaseCompiler().compile(use_case)

    @pytest.mark.parametrize(
        ("compute", "message"),
        [
            pytest.param(
                Compute.set(F(Signup).slog).from_command(F(Signup).email),
                r"Compute\.set: Signup has no field 'slog'",
                id="target",
            ),
            pytest.param(
                Compute.set(F(Signup).domain).from_command(F(Signup).email),
                r"Compute\.set: Signup has no field 'domain'",
                id="target-property",
            ),
            pytest.param(
                Compute.set(F(Signup).address.slug).from_command(F(Signup).email),
                r"Compute\.set: Signup has no field 'address\.slug'",
                id="nested-target",
            ),
            pytest.param(
                Compute.set(F(Signup).slug).from_command(F(Signup).mail),
                "Signup has no field 'mail'",
                id="source",
            ),
        ],
    )
    def test_a_compute_naming_a_missing_field_is_refused(
        self, declare_use_case: DeclareUseCase, compute: Any, message: str
    ) -> None:
        use_case = declare_use_case(Signup, computes=(compute,))

        with pytest.raises(CompilationError, match=rf"\.computes: .*{message}"):
            UseCaseCompiler().compile(use_case)

    @pytest.mark.parametrize("declared", ["rules", "computes"])
    def test_steps_without_an_input_are_refused(self, declared: str) -> None:
        class CloseMonth(UseCase[Any, None]):
            async def execute(self, month: int) -> None:
                return None

        setattr(CloseMonth, declared, (Rule.check(F(Signup).email, via=str),))

        with pytest.raises(CompilationError, match=f"declares {declared} but execute has no Input"):
            UseCaseCompiler().compile(CloseMonth)

    @pytest.mark.parametrize(
        "rule",
        [
            pytest.param(Rule.check(F(Signup).domain, via=str), id="property"),
            pytest.param(Rule.check(F(Signup).address.city, via=str), id="optional-struct"),
            pytest.param(Rule.check(F(Signup).labels.tier, via=str), id="dict-key"),
            pytest.param(Rule.check(F(Signup).plan.value, via=str), id="enum-value"),
            pytest.param(Rule.require_present(F(Signup).nickname), id="patch"),
            pytest.param(Rule.check(F(Signup).email, via=str).from_params("member_id"), id="param"),
        ],
    )
    def test_a_rule_reading_what_exists_compiles(
        self, declare_use_case: DeclareUseCase, rule: Rule
    ) -> None:
        plan = UseCaseCompiler().compile(declare_use_case(Signup, rules=(rule,)))

        assert plan.rule_steps[0].fn is rule

    @pytest.mark.parametrize(
        ("reference", "message"),
        [
            pytest.param(F(Signup).city.typo, "str has no field 'typo'", id="annotated"),
            pytest.param(F(Signup).call_at.typo, "time has no field 'typo'", id="time"),
            pytest.param(F(Signup).mro, "Signup has no field 'mro'", id="metaclass-name"),
        ],
    )
    def test_a_name_no_instance_holds_is_refused(
        self, declare_use_case: DeclareUseCase, reference: FieldRef, message: str
    ) -> None:
        rule = Rule.check(reference, via=str)

        with pytest.raises(CompilationError, match=message):
            UseCaseCompiler().compile(declare_use_case(Signup, rules=(rule,)))
