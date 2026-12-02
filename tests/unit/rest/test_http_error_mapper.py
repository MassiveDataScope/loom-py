"""``HttpErrorMapper`` maps a ``CodedError`` to a framework-neutral reply."""

from __future__ import annotations

from enum import StrEnum
from http import HTTPStatus
from typing import Any, cast

import pytest
from fastapi import HTTPException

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
from loom.rest.fastapi._errors import http_exception_of
from loom.testing import make
from tests.helpers.asgi import exception_for

_LEAKY = "store 'orders' (postgresql://db.internal:5432/orders)"
_SERVER_CODES = [code for code, status in HttpErrorMapper._STATUS.items() if status >= 500]


def _detail(exc: HTTPException) -> dict[str, Any]:
    """Return the structured error body the mapper always attaches."""
    assert isinstance(exc.detail, dict)
    return cast(dict[str, Any], exc.detail)


class TestHttpErrorMapper:
    def test_not_found_maps_to_404(self) -> None:
        exc = exception_for(NotFound("User", id=1))
        assert exc.status_code == 404

    def test_forbidden_maps_to_403(self) -> None:
        exc = exception_for(Forbidden())
        assert exc.status_code == 403

    def test_a_plain_forbidden_body_has_no_reason_or_missing(self) -> None:
        """A refusal without reason or missing answers only code, message and trace_id."""
        detail = _detail(exception_for(Forbidden()))
        assert set(detail) == {"code", "message", "trace_id"}

    def test_forbidden_carries_its_reason_and_missing_permissions(self) -> None:
        exc = exception_for(
            Forbidden("Needs MFA", reason="mfa_required", missing=["grants.manage"])
        )
        detail = _detail(exc)
        assert exc.status_code == 403
        assert (detail["code"], detail["reason"], detail["missing"]) == (
            "forbidden",
            "mfa_required",
            ["grants.manage"],
        )

    def test_a_forbidden_with_only_a_reason_has_no_missing(self) -> None:
        detail = _detail(exception_for(Forbidden("x", reason="mfa_required")))
        assert detail["reason"] == "mfa_required"
        assert "missing" not in detail

    def test_a_forbidden_with_only_missing_has_no_reason(self) -> None:
        detail = _detail(exception_for(Forbidden("x", missing=["a.b"])))
        assert detail["missing"] == ["a.b"]
        assert "reason" not in detail

    @pytest.mark.parametrize(
        "error",
        [Unauthenticated(), CodedError("Step up.", code="insufficient_authentication")],
        ids=["unauthenticated", "custom-insufficient-authentication"],
    )
    def test_a_401_carries_the_plain_bearer_challenge(self, error: CodedError) -> None:
        """RFC 9110 §11.6.1: a 401 without a challenge is not a valid response."""
        exc = exception_for(error)
        assert (exc.status_code, exc.headers) == (401, {"WWW-Authenticate": "Bearer"})

    def test_insufficient_authentication_challenges_a_step_up(self) -> None:
        """RFC 9470 §3: the 401 names the error and what the next token must meet."""
        error = InsufficientAuthentication(
            "Recent multi-factor authentication required.",
            max_age=300,
            acr_values=("urn:mfa", "phr"),
        )

        exc = exception_for(error)

        assert (exc.status_code, _detail(exc)["code"]) == (401, "insufficient_authentication")
        assert exc.headers == {
            "WWW-Authenticate": 'Bearer error="insufficient_user_authentication", '
            'error_description="Recent multi-factor authentication required.", '
            'max_age="300", acr_values="urn:mfa phr"'
        }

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
        exc = exception_for(InsufficientAuthentication(message))

        assert exc.headers == {
            "WWW-Authenticate": 'Bearer error="insufficient_user_authentication", '
            f'error_description="{description}"'
        }

    def test_non_401_errors_carry_no_challenge(self) -> None:
        """Only a 401 challenges the caller; a 403 is final."""
        exc = exception_for(Forbidden())
        assert exc.headers is None

    def test_authentication_unavailable_maps_to_503_without_a_challenge(self) -> None:
        """An outage is not a credential fault, so the 503 challenges no one."""
        exc = exception_for(AuthenticationUnavailable("issuer keys unreachable"))
        assert (exc.status_code, _detail(exc)["code"], exc.headers) == (
            503,
            ErrorCode.SERVICE_UNAVAILABLE,
            None,
        )

    @pytest.mark.parametrize(
        "error",
        [
            ScopeOwnershipError("closed"),
            UnitOfWorkInsideScope.entering(object()),
            StoresNotCommittedError.from_outcome(InvocationOutcome((Committed(DEFAULT_STORE),))),
        ],
        ids=["foreign-task", "uow-inside-scope", "stores-not-committed"],
    )
    def test_an_invocation_scope_error_maps_to_500_with_its_code(self, error: CodedError) -> None:
        exc = exception_for(error)
        assert (exc.status_code, _detail(exc)["code"]) == (500, error.code)

    def test_conflict_maps_to_409(self) -> None:
        exc = exception_for(Conflict("duplicate"))
        assert exc.status_code == 409

    @pytest.mark.parametrize("committed", [True, False], ids=["committed", "not-committed"])
    def test_a_post_commit_error_answers_the_fixed_500_marked_with_its_commit(
        self, committed: bool
    ) -> None:
        """FR-003/A1: the client learns whether a retry would repeat the write."""
        error = PostCommitError(committed=committed, failures=(ConnectionError(_LEAKY),))

        exc = exception_for(error)

        assert (exc.status_code, _detail(exc)) == (
            500,
            {
                ErrorField.CODE: ErrorCode.POST_COMMIT_FAILURE,
                ErrorField.MESSAGE: "An unexpected error occurred",
                ErrorField.TRACE_ID: get_trace_id(),
                ErrorField.COMMITTED: committed,
            },
        )

    def test_an_unsupported_format_maps_to_400(self) -> None:
        """A declaration mistake in an ETL exposed over REST is a caller error."""
        exc = exception_for(UnsupportedFormatError(Format.XLSX, (Format.CSV,)))
        assert exc.status_code == 400

    def test_rule_violations_maps_to_422(self) -> None:
        violations = RuleViolationsError([RuleViolationError("email", "invalid")])
        exc = exception_for(violations)
        assert exc.status_code == 422

    def test_rule_violations_detail_includes_violations(self) -> None:
        violations = RuleViolationsError(
            [RuleViolationError("email", "invalid"), RuleViolationError("name", "too short")]
        )
        detail = _detail(exception_for(violations))
        assert "violations" in detail
        assert len(detail["violations"]) == 2
        assert detail["violations"][0] == {"field": "email", "message": "invalid"}

    def test_rule_violation_body_carries_its_field(self) -> None:
        """Two 422s from different fields are told apart by key, not by message text."""
        exc = exception_for(RuleViolationError("tenant", "malformed tenant header"))
        assert exc.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert _detail(exc) == {
            ErrorField.CODE: ErrorCode.RULE_VIOLATION,
            ErrorField.MESSAGE: "malformed tenant header",
            ErrorField.FIELD: "tenant",
            ErrorField.TRACE_ID: get_trace_id(),
        }

    def test_a_rejected_sql_statement_answers_the_sql_field(self) -> None:
        detail = _detail(exception_for(SqlExecutionError("42601 syntax error")))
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
    def test_no_other_error_body_gains_a_top_level_field(self, error: CodedError) -> None:
        assert ErrorField.FIELD not in _detail(exception_for(error))

    def test_boundary_validation_maps_to_422_with_violations(self) -> None:
        error = BoundaryValidationError("bad body", (("fullName", "Expected `str`, got `int`"),))
        exc = exception_for(error)
        detail = _detail(exc)
        assert exc.status_code == 422
        assert detail["code"] == ErrorCode.BOUNDARY_VALIDATION
        assert detail["violations"] == [
            {"field": "fullName", "message": "Expected `str`, got `int`"}
        ]

    def test_rate_limited_maps_to_429_with_retry_after(self) -> None:
        exc = exception_for(RateLimited(1.2))
        assert (exc.status_code, _detail(exc)["code"], exc.headers) == (
            429,
            ErrorCode.RATE_LIMITED,
            {"Retry-After": "2"},
        )

    def test_another_error_coded_rate_limited_maps_to_429_without_retry_after(self) -> None:
        exc = exception_for(CodedError("slow down", code="rate_limited"))
        assert (exc.status_code, exc.headers) == (429, None)

    def test_query_validation_maps_to_400_with_its_violations(self) -> None:
        error = BoundaryValidationError(
            "Expected `int` <= 200 - at `$.limit`",
            (("limit", "Expected `int` <= 200"),),
            code=ErrorCode.QUERY_VALIDATION,
        )

        exc = exception_for(error)

        assert (exc.status_code, _detail(exc)["code"], _detail(exc)["violations"]) == (
            400,
            "query_validation",
            [{"field": "limit", "message": "Expected `int` <= 200"}],
        )

    @pytest.mark.parametrize("code", [*_SERVER_CODES, "unknown_custom"])
    def test_a_5xx_body_hides_the_message(self, code: ErrorCode) -> None:
        error = SystemError(_LEAKY, code=code)

        detail = _detail(exception_for(error))

        unavailable = code == ErrorCode.SERVICE_UNAVAILABLE
        assert detail == {
            ErrorField.CODE: code,
            ErrorField.MESSAGE: "The service is temporarily unavailable"
            if unavailable
            else "An unexpected error occurred",
            ErrorField.TRACE_ID: get_trace_id(),
        }

    def test_unknown_code_defaults_to_500(self) -> None:
        class _AppCode(StrEnum):
            UNKNOWN_CUSTOM = "unknown_custom"

        class _CustomError(CodedError):
            pass

        err = _CustomError("oops", code=_AppCode.UNKNOWN_CUSTOM)
        exc = exception_for(err)
        assert exc.status_code == 500

    def test_detail_contains_code_and_message(self) -> None:
        detail = _detail(exception_for(NotFound("Order", id=42)))
        assert detail["code"] == ErrorCode.NOT_FOUND
        assert "42" in detail["message"]


class TestResponseFor:
    def test_the_reply_carries_its_headers_as_ordered_pairs(self) -> None:
        response = HttpErrorMapper().response_for(RateLimited(1.2))

        assert (response.status, response.headers) == (
            HTTPStatus.TOO_MANY_REQUESTS,
            (("Retry-After", "2"),),
        )

    def test_the_fields_are_a_read_only_snapshot_taken_when_mapping(self) -> None:
        class _Hinted(CodedError):
            def __init__(self) -> None:
                super().__init__("hinted", code=ErrorCode.CONFLICT)
                self.hint = {"attempt": 1}

            def public_detail(self) -> dict[str, Any]:
                return {"hint": self.hint}

        error = _Hinted()
        response = HttpErrorMapper().response_for(error)
        error.hint = {"attempt": 2}

        assert dict(response.fields) == {"hint": {"attempt": 1}}
        with pytest.raises(TypeError):
            response.fields["extra"] = 1  # type: ignore[index]

    def test_the_typed_fields_precede_the_public_ones(self) -> None:
        class _Hinted(NotFound):
            def public_detail(self) -> dict[str, Any]:
                return {"hint": "retry"}

        response = HttpErrorMapper().response_for(_Hinted("User", id=1))

        assert list(response.fields) == [ErrorField.ENTITY, ErrorField.ID, "hint"]


class TestHttpExceptionOf:
    def test_a_reply_without_headers_gives_an_exception_with_none(self) -> None:
        response = make(
            HttpErrorResponse, status=HTTPStatus.NOT_FOUND, code="not_found", headers=()
        )

        assert http_exception_of(response).headers is None

    def test_the_reply_headers_become_a_dict(self) -> None:
        response = make(
            HttpErrorResponse,
            status=HTTPStatus.UNAUTHORIZED,
            headers=(("WWW-Authenticate", "Bearer"),),
        )

        exc = http_exception_of(response)

        assert (exc.status_code, exc.headers) == (401, {"WWW-Authenticate": "Bearer"})

    def test_the_detail_is_the_one_the_reply_builds(self) -> None:
        response = make(HttpErrorResponse, code="conflict", message="locked", fields={"hint": 1})

        assert http_exception_of(response).detail == {
            ErrorField.CODE: "conflict",
            ErrorField.MESSAGE: "locked",
            ErrorField.TRACE_ID: get_trace_id(),
            "hint": 1,
        }
