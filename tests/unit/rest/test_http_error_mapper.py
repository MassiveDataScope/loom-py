"""``HttpErrorMapper`` maps a ``CodedError`` to a framework-neutral reply."""

from __future__ import annotations

import copy
import dataclasses
import pickle
from collections.abc import Iterator, Mapping
from http import HTTPStatus
from typing import Any

import pytest

from loom.core.errors import (
    BoundaryValidationError,
    CodedError,
    Conflict,
    Forbidden,
    InsufficientAuthentication,
    NotFound,
    PostCommitError,
    RateLimited,
    RuleViolationError,
    RuleViolationsError,
    ScopeOwnershipError,
    StoresNotCommittedError,
    SystemError,
    Unauthenticated,
    UnitOfWorkInsideScope,
)
from loom.core.errors.codes import ErrorCode
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.sql import SqlExecutionError
from loom.core.stores.uow.coordinator import Committed, InvocationOutcome
from loom.core.tracing import get_trace_id
from loom.etl import Format, UnsupportedFormatError
from loom.http.asgi import ErrorField, HttpErrorResponse
from loom.rest.auth import AuthenticationUnavailable
from loom.rest.errors import HttpErrorMapper
from loom.testing import make
from tests.unit.rest.conftest import DetailReader

_LEAKY = "store 'orders' (postgresql://db.internal:5432/orders)"


class TestHttpErrorMapper:
    def test_not_found_maps_to_404(self) -> None:
        response = HttpErrorMapper().response_for(NotFound("User", id=1))
        assert response.status == 404

    def test_forbidden_maps_to_403(self) -> None:
        response = HttpErrorMapper().response_for(Forbidden())
        assert response.status == 403

    def test_a_plain_forbidden_body_has_no_reason_or_missing(
        self, response_detail: DetailReader
    ) -> None:
        detail = response_detail(HttpErrorMapper().response_for(Forbidden()))
        assert set(detail) == {"code", "message", "trace_id"}

    def test_forbidden_carries_its_reason_and_missing_permissions(
        self, response_detail: DetailReader
    ) -> None:
        response = HttpErrorMapper().response_for(
            Forbidden("Needs MFA", reason="mfa_required", missing=["grants.manage"])
        )
        detail = response_detail(response)
        assert response.status == 403
        assert (detail["code"], detail["reason"], detail["missing"]) == (
            "forbidden",
            "mfa_required",
            ["grants.manage"],
        )

    def test_a_forbidden_with_only_a_reason_has_no_missing(
        self, response_detail: DetailReader
    ) -> None:
        detail = response_detail(
            HttpErrorMapper().response_for(Forbidden("x", reason="mfa_required"))
        )
        assert detail["reason"] == "mfa_required"
        assert "missing" not in detail

    def test_a_forbidden_with_only_missing_has_no_reason(
        self, response_detail: DetailReader
    ) -> None:
        detail = response_detail(HttpErrorMapper().response_for(Forbidden("x", missing=["a.b"])))
        assert detail["missing"] == ["a.b"]
        assert "reason" not in detail

    @pytest.mark.parametrize(
        "error",
        [Unauthenticated(), CodedError("Step up.", code="insufficient_authentication")],
        ids=["unauthenticated", "custom-insufficient-authentication"],
    )
    def test_a_401_carries_the_plain_bearer_challenge(self, error: CodedError) -> None:
        response = HttpErrorMapper().response_for(error)
        assert (response.status, response.headers) == (401, (("WWW-Authenticate", "Bearer"),))

    def test_insufficient_authentication_challenges_a_step_up(
        self, response_detail: DetailReader
    ) -> None:
        """RFC 9470 §3: the 401 names the error and what the next token must meet."""
        error = InsufficientAuthentication(
            "Recent multi-factor authentication required.",
            max_age=300,
            acr_values=("urn:mfa", "phr"),
        )

        response = HttpErrorMapper().response_for(error)

        assert (response.status, response_detail(response)["code"]) == (
            401,
            "insufficient_authentication",
        )
        assert response.headers == (
            (
                "WWW-Authenticate",
                'Bearer error="insufficient_user_authentication", '
                'error_description="Recent multi-factor authentication required.", '
                'max_age="300", acr_values="urn:mfa phr"',
            ),
        )

    @pytest.mark.parametrize(
        ("message", "description"),
        [
            ('Say "again"\r\nnow', "Say again now"),
            ("Autenticación reciente", "Autenticaci n reciente"),
            ("\r\n", "A different authentication level is required"),
            ("a" * 300, "a" * 256),
        ],
        ids=["quotes-crlf", "non-ascii", "nothing-left", "capped"],
    )
    def test_a_step_up_description_keeps_only_what_the_header_allows(
        self, message: str, description: str
    ) -> None:
        response = HttpErrorMapper().response_for(InsufficientAuthentication(message))

        assert response.headers == (
            (
                "WWW-Authenticate",
                'Bearer error="insufficient_user_authentication", '
                f'error_description="{description}"',
            ),
        )

    def test_non_401_errors_carry_no_challenge(self) -> None:
        response = HttpErrorMapper().response_for(Forbidden())
        assert response.headers == ()

    def test_authentication_unavailable_maps_to_503_without_a_challenge(
        self, response_detail: DetailReader
    ) -> None:
        response = HttpErrorMapper().response_for(
            AuthenticationUnavailable("issuer keys unreachable")
        )
        assert (response.status, response_detail(response)["code"], response.headers) == (
            503,
            ErrorCode.SERVICE_UNAVAILABLE,
            (),
        )

    @pytest.mark.parametrize(
        "error",
        [
            ScopeOwnershipError("closed"),
            UnitOfWorkInsideScope.entering(object()),
            StoresNotCommittedError.from_outcome(
                make(InvocationOutcome, stores=(make(Committed, key=DEFAULT_STORE),))
            ),
        ],
        ids=["foreign-task", "uow-inside-scope", "stores-not-committed"],
    )
    def test_an_invocation_scope_error_maps_to_500_with_its_code(
        self, response_detail: DetailReader, error: CodedError
    ) -> None:
        response = HttpErrorMapper().response_for(error)
        assert (response.status, response_detail(response)["code"]) == (500, error.code)

    def test_conflict_maps_to_409(self) -> None:
        response = HttpErrorMapper().response_for(Conflict("duplicate"))
        assert response.status == 409

    @pytest.mark.parametrize("committed", [True, False], ids=["committed", "not-committed"])
    def test_a_post_commit_error_answers_the_fixed_500_marked_with_its_commit(
        self, response_detail: DetailReader, committed: bool
    ) -> None:
        error = PostCommitError(committed=committed, failures=(ConnectionError(_LEAKY),))

        response = HttpErrorMapper().response_for(error)

        assert (response.status, response_detail(response)) == (
            500,
            {
                ErrorField.CODE: ErrorCode.POST_COMMIT_FAILURE,
                ErrorField.MESSAGE: "An unexpected error occurred",
                ErrorField.TRACE_ID: get_trace_id(),
                ErrorField.COMMITTED: committed,
            },
        )

    def test_an_unsupported_format_maps_to_400(self) -> None:
        response = HttpErrorMapper().response_for(
            UnsupportedFormatError(Format.XLSX, (Format.CSV,))
        )
        assert response.status == 400

    def test_rule_violations_maps_to_422(self) -> None:
        violations = RuleViolationsError([RuleViolationError("email", "invalid")])
        response = HttpErrorMapper().response_for(violations)
        assert response.status == 422

    def test_rule_violations_detail_includes_violations(
        self, response_detail: DetailReader
    ) -> None:
        violations = RuleViolationsError(
            [RuleViolationError("email", "invalid"), RuleViolationError("name", "too short")]
        )
        detail = response_detail(HttpErrorMapper().response_for(violations))
        assert "violations" in detail
        assert len(detail["violations"]) == 2
        assert detail["violations"][0] == {"field": "email", "message": "invalid"}

    def test_rule_violation_body_carries_its_field(self, response_detail: DetailReader) -> None:
        response = HttpErrorMapper().response_for(
            RuleViolationError("tenant", "malformed tenant header")
        )
        assert response.status == HTTPStatus.UNPROCESSABLE_ENTITY
        assert response_detail(response) == {
            ErrorField.CODE: ErrorCode.RULE_VIOLATION,
            ErrorField.MESSAGE: "malformed tenant header",
            ErrorField.FIELD: "tenant",
            ErrorField.TRACE_ID: get_trace_id(),
        }

    def test_a_rejected_sql_statement_answers_the_sql_field(
        self, response_detail: DetailReader
    ) -> None:
        detail = response_detail(
            HttpErrorMapper().response_for(SqlExecutionError("42601 syntax error"))
        )
        assert detail[ErrorField.FIELD] == "sql"

    @pytest.mark.parametrize(
        "error",
        [
            NotFound("User", id=1),
            Forbidden(),
            Unauthenticated(),
            Conflict("duplicate"),
            RuleViolationsError([RuleViolationError("email", "invalid")]),
            BoundaryValidationError("bad body", (("fullName", "Expected `str`"),)),
            PostCommitError(committed=True, failures=(ConnectionError("broker down"),)),
        ],
        ids=lambda error: type(error).__name__,
    )
    def test_no_other_error_body_gains_a_top_level_field(
        self, response_detail: DetailReader, error: CodedError
    ) -> None:
        assert ErrorField.FIELD not in response_detail(HttpErrorMapper().response_for(error))

    def test_boundary_validation_maps_to_422_with_violations(
        self, response_detail: DetailReader
    ) -> None:
        error = BoundaryValidationError("bad body", (("fullName", "Expected `str`, got `int`"),))
        response = HttpErrorMapper().response_for(error)
        detail = response_detail(response)
        assert response.status == 422
        assert detail["code"] == ErrorCode.BOUNDARY_VALIDATION
        assert detail["violations"] == [
            {"field": "fullName", "message": "Expected `str`, got `int`"}
        ]

    def test_rate_limited_maps_to_429_with_retry_after(self, response_detail: DetailReader) -> None:
        response = HttpErrorMapper().response_for(RateLimited(1.2))
        assert (response.status, response_detail(response)["code"], response.headers) == (
            429,
            ErrorCode.RATE_LIMITED,
            (("Retry-After", "2"),),
        )

    def test_another_error_coded_rate_limited_maps_to_429_without_retry_after(self) -> None:
        response = HttpErrorMapper().response_for(CodedError("slow down", code="rate_limited"))
        assert (response.status, response.headers) == (429, ())

    def test_query_validation_maps_to_400_with_its_violations(
        self, response_detail: DetailReader
    ) -> None:
        error = BoundaryValidationError(
            "Expected `int` <= 200 - at `$.limit`",
            (("limit", "Expected `int` <= 200"),),
            code=ErrorCode.QUERY_VALIDATION,
        )

        response = HttpErrorMapper().response_for(error)

        assert (
            response.status,
            response_detail(response)["code"],
            response_detail(response)["violations"],
        ) == (
            400,
            "query_validation",
            [{"field": "limit", "message": "Expected `int` <= 200"}],
        )

    @pytest.mark.parametrize(
        ("code", "status", "message"),
        [
            ("system_error", 500, "An unexpected error occurred"),
            ("service_unavailable", 503, "The service is temporarily unavailable"),
            ("unknown_custom", 500, "An unexpected error occurred"),
        ],
        ids=["system-error", "service-unavailable", "unknown"],
    )
    def test_a_5xx_body_hides_the_message(
        self, response_detail: DetailReader, code: str, status: int, message: str
    ) -> None:
        response = HttpErrorMapper().response_for(SystemError(_LEAKY, code=code))
        assert (response.status, response_detail(response)) == (
            status,
            {"code": code, "message": message, "trace_id": get_trace_id()},
        )

    def test_detail_contains_code_and_message(self, response_detail: DetailReader) -> None:
        detail = response_detail(HttpErrorMapper().response_for(NotFound("Order", id=42)))
        assert detail["code"] == ErrorCode.NOT_FOUND
        assert "42" in detail["message"]


class TestResponseFor:
    def test_retry_after_is_read_after_materializing_public_detail(self) -> None:
        class _QuotaLimited(RateLimited, Mapping[str, str]):
            def public_detail(self) -> Mapping[str, str]:
                return self

            def __iter__(self) -> Iterator[str]:
                return iter(("quota",))

            def __len__(self) -> int:
                return 1

            def __getitem__(self, key: str) -> str:
                if key != "quota":
                    raise KeyError(key)
                self.retry_after = 9
                return "orders"

        response = HttpErrorMapper().response_for(_QuotaLimited(1))

        assert response.headers == (("Retry-After", "9"),)

    def test_mapping_snapshots_the_top_level_public_field_bindings(self) -> None:
        class _Hinted(CodedError):
            def __init__(self) -> None:
                super().__init__("hinted", code=ErrorCode.CONFLICT)
                self.detail_fields = {"hint": {"attempt": 1}}

            def public_detail(self) -> dict[str, Any]:
                return self.detail_fields

        error = _Hinted()
        response = HttpErrorMapper().response_for(error)
        error.detail_fields["hint"] = {"attempt": 2}

        assert response.fields == (("hint", {"attempt": 1}),)

    def test_the_typed_fields_precede_the_public_ones(self) -> None:
        class _Hinted(NotFound):
            def public_detail(self) -> dict[str, Any]:
                return {"hint": "retry"}

        response = HttpErrorMapper().response_for(_Hinted("User", id=1))

        assert [key for key, _ in response.fields] == [ErrorField.ENTITY, ErrorField.ID, "hint"]

    def test_the_code_is_read_before_the_application_hook_runs(self) -> None:
        class _Recoding(CodedError):
            def __init__(self) -> None:
                super().__init__("recoded", code=ErrorCode.CONFLICT)

            def public_detail(self) -> dict[str, Any]:
                self.code = "changed_by_the_hook"
                return {}

        response = HttpErrorMapper().response_for(_Recoding())

        assert response.code == ErrorCode.CONFLICT


class TestHttpErrorResponseIsAValue:
    @pytest.mark.parametrize("key", ["code", "message", "trace_id"], ids=str)
    def test_construction_rejects_reserved_fields(self, key: str) -> None:
        with pytest.raises(ValueError, match=key):
            HttpErrorResponse(HTTPStatus.FORBIDDEN, "forbidden", "denied", fields=((key, "x"),))

    @pytest.mark.parametrize("missing", [[], ["a"]], ids=["hashable-fields", "list-field"])
    def test_responses_are_unhashable(self, missing: list[str]) -> None:
        response = HttpErrorMapper().response_for(Forbidden(missing=missing))
        with pytest.raises(TypeError, match="unhashable"):
            hash(response)

    @pytest.mark.parametrize(
        "response",
        [
            HttpErrorResponse.malformed_body(),
            HttpErrorMapper().response_for(RateLimited(1.2)),
            HttpErrorMapper().response_for(NotFound("User", id=1)),
        ],
        ids=["malformed-body", "rate-limited", "not-found"],
    )
    def test_it_copies_pickles_and_converts_to_a_dict(self, response: HttpErrorResponse) -> None:
        assert copy.deepcopy(response) == response
        assert pickle.loads(pickle.dumps(response)) == response
        assert dataclasses.asdict(response)["code"] == response.code
