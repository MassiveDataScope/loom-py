"""``HttpErrorMapper`` maps a ``CodedError`` to a framework-neutral reply."""

from __future__ import annotations

import copy
import dataclasses
import importlib
import logging
import pickle
from collections.abc import Mapping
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
from loom.etl import Format, UnsupportedFormatError
from loom.http.asgi import ErrorField, HttpErrorResponse
from loom.http.auth.errors import AuthenticationUnavailable
from loom.http.errors import HttpErrorMapper
from loom.http.event import HttpEvent, HttpKey
from loom.testing import make
from tests.helpers.asgi import TRACE_ID
from tests.helpers.loggers import CapturedLog
from tests.unit.http.error_doubles import (
    FAILED_QUERY,
    FIXED_500,
    LEAKY,
    QUERY_MESSAGE,
    DeclaredError,
    HiddenUpstream,
    MissingAndRefused,
    NonMappingDetail,
    OverridesEntity,
    OverridesMessage,
    QueryFailed,
    QuotaLimited,
    RaisingDetail,
    Recoding,
    ReservedRaisingDetail,
    ShiftingDetail,
)

_LEAKY = "store 'orders' (postgresql://db.internal:5432/orders)"

pytestmark = pytest.mark.usefixtures("trace_id")


class TestHttpErrorMapper:
    def test_not_found_maps_to_404(self, mapper: HttpErrorMapper) -> None:
        response = mapper.response_for(NotFound("User", id=1))
        assert response.status == 404

    def test_forbidden_maps_to_403(self, mapper: HttpErrorMapper) -> None:
        response = mapper.response_for(Forbidden())
        assert response.status == 403

    def test_a_plain_forbidden_body_has_no_reason_or_missing(self, mapper: HttpErrorMapper) -> None:
        detail = mapper.response_for(Forbidden()).detail()
        assert set(detail) == {"code", "message", "trace_id"}

    def test_forbidden_carries_its_reason_and_missing_permissions(
        self, mapper: HttpErrorMapper
    ) -> None:
        response = mapper.response_for(
            Forbidden("Needs MFA", reason="mfa_required", missing=["grants.manage"])
        )
        detail = response.detail()
        assert response.status == 403
        assert (detail["code"], detail["reason"], detail["missing"]) == (
            "forbidden",
            "mfa_required",
            ["grants.manage"],
        )

    def test_a_forbidden_with_only_a_reason_has_no_missing(self, mapper: HttpErrorMapper) -> None:
        detail = mapper.response_for(Forbidden("x", reason="mfa_required")).detail()
        assert detail["reason"] == "mfa_required"
        assert "missing" not in detail

    def test_a_forbidden_with_only_missing_has_no_reason(self, mapper: HttpErrorMapper) -> None:
        detail = mapper.response_for(Forbidden("x", missing=["a.b"])).detail()
        assert detail["missing"] == ["a.b"]
        assert "reason" not in detail

    @pytest.mark.parametrize(
        "error",
        [Unauthenticated(), CodedError("Step up.", code="insufficient_authentication")],
        ids=["unauthenticated", "custom-insufficient-authentication"],
    )
    def test_a_401_carries_the_plain_bearer_challenge(
        self, error: CodedError, mapper: HttpErrorMapper
    ) -> None:
        response = mapper.response_for(error)
        assert (response.status, response.headers) == (401, (("WWW-Authenticate", "Bearer"),))

    def test_insufficient_authentication_challenges_a_step_up(
        self, mapper: HttpErrorMapper
    ) -> None:
        """RFC 9470 §3: the 401 names the error and what the next token must meet."""
        error = InsufficientAuthentication(
            "Recent multi-factor authentication required.",
            max_age=300,
            acr_values=("urn:mfa", "phr"),
        )

        response = mapper.response_for(error)

        assert (response.status, response.detail()["code"]) == (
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
        self, message: str, description: str, mapper: HttpErrorMapper
    ) -> None:
        response = mapper.response_for(InsufficientAuthentication(message))

        assert response.headers == (
            (
                "WWW-Authenticate",
                'Bearer error="insufficient_user_authentication", '
                f'error_description="{description}"',
            ),
        )

    def test_non_401_errors_carry_no_challenge(self, mapper: HttpErrorMapper) -> None:
        response = mapper.response_for(Forbidden())
        assert response.headers == ()

    def test_authentication_unavailable_maps_to_503_without_a_challenge(
        self, mapper: HttpErrorMapper
    ) -> None:
        response = mapper.response_for(AuthenticationUnavailable("issuer keys unreachable"))
        assert (response.status, response.detail()["code"], response.headers) == (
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
        self, error: CodedError, mapper: HttpErrorMapper
    ) -> None:
        response = mapper.response_for(error)
        assert (response.status, response.detail()["code"]) == (500, error.code)

    def test_conflict_maps_to_409(self, mapper: HttpErrorMapper) -> None:
        response = mapper.response_for(Conflict("duplicate"))
        assert response.status == 409

    @pytest.mark.parametrize("committed", [True, False], ids=["committed", "not-committed"])
    def test_a_post_commit_error_answers_the_fixed_500_marked_with_its_commit(
        self, committed: bool, mapper: HttpErrorMapper
    ) -> None:
        error = PostCommitError(committed=committed, failures=(ConnectionError(_LEAKY),))

        response = mapper.response_for(error)

        assert (response.status, response.detail()) == (
            500,
            {
                ErrorField.CODE: ErrorCode.POST_COMMIT_FAILURE,
                ErrorField.MESSAGE: "An unexpected error occurred",
                ErrorField.TRACE_ID: TRACE_ID,
                ErrorField.COMMITTED: committed,
            },
        )

    def test_an_unsupported_format_maps_to_400(self, mapper: HttpErrorMapper) -> None:
        response = mapper.response_for(UnsupportedFormatError(Format.XLSX, (Format.CSV,)))
        assert response.status == 400

    def test_rule_violations_maps_to_422(self, mapper: HttpErrorMapper) -> None:
        violations = RuleViolationsError([RuleViolationError("email", "invalid")])
        response = mapper.response_for(violations)
        assert response.status == 422

    def test_rule_violations_detail_includes_violations(self, mapper: HttpErrorMapper) -> None:
        violations = RuleViolationsError(
            [RuleViolationError("email", "invalid"), RuleViolationError("name", "too short")]
        )
        detail = mapper.response_for(violations).detail()
        assert "violations" in detail
        assert len(detail["violations"]) == 2
        assert detail["violations"][0] == {"field": "email", "message": "invalid"}

    def test_rule_violation_body_carries_its_field(self, mapper: HttpErrorMapper) -> None:
        response = mapper.response_for(RuleViolationError("tenant", "malformed tenant header"))
        assert response.status == HTTPStatus.UNPROCESSABLE_ENTITY
        assert response.detail() == {
            ErrorField.CODE: ErrorCode.RULE_VIOLATION,
            ErrorField.MESSAGE: "malformed tenant header",
            ErrorField.FIELD: "tenant",
            ErrorField.TRACE_ID: TRACE_ID,
        }

    def test_a_rejected_sql_statement_answers_the_sql_field(self, mapper: HttpErrorMapper) -> None:
        detail = mapper.response_for(SqlExecutionError("42601 syntax error")).detail()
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
        self, error: CodedError, mapper: HttpErrorMapper
    ) -> None:
        assert ErrorField.FIELD not in mapper.response_for(error).detail()

    def test_boundary_validation_maps_to_422_with_violations(self, mapper: HttpErrorMapper) -> None:
        error = BoundaryValidationError("bad body", (("fullName", "Expected `str`, got `int`"),))
        response = mapper.response_for(error)
        detail = response.detail()
        assert response.status == 422
        assert detail["code"] == ErrorCode.BOUNDARY_VALIDATION
        assert detail["violations"] == [
            {"field": "fullName", "message": "Expected `str`, got `int`"}
        ]

    def test_rate_limited_maps_to_429_with_retry_after(self, mapper: HttpErrorMapper) -> None:
        response = mapper.response_for(RateLimited(1.2))
        assert (response.status, response.detail()["code"], response.headers) == (
            429,
            ErrorCode.RATE_LIMITED,
            (("Retry-After", "2"),),
        )

    def test_another_error_coded_rate_limited_maps_to_429_without_retry_after(
        self, mapper: HttpErrorMapper
    ) -> None:
        response = mapper.response_for(CodedError("slow down", code="rate_limited"))
        assert (response.status, response.headers) == (429, ())

    def test_query_validation_maps_to_400_with_its_violations(
        self, mapper: HttpErrorMapper
    ) -> None:
        error = BoundaryValidationError(
            "Expected `int` <= 200 - at `$.limit`",
            (("limit", "Expected `int` <= 200"),),
            code=ErrorCode.QUERY_VALIDATION,
        )

        response = mapper.response_for(error)

        assert (
            response.status,
            response.detail()["code"],
            response.detail()["violations"],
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
        self, code: str, status: int, message: str, mapper: HttpErrorMapper
    ) -> None:
        response = mapper.response_for(SystemError(_LEAKY, code=code))
        assert (response.status, response.detail()) == (
            status,
            {"code": code, "message": message, "trace_id": TRACE_ID},
        )

    def test_detail_contains_code_and_message(self, mapper: HttpErrorMapper) -> None:
        detail = mapper.response_for(NotFound("Order", id=42)).detail()
        assert detail["code"] == ErrorCode.NOT_FOUND
        assert "42" in detail["message"]


class TestResponseFor:
    def test_retry_after_is_read_after_materializing_public_detail(
        self, mapper: HttpErrorMapper
    ) -> None:
        response = mapper.response_for(QuotaLimited(1))

        assert response.headers == (("Retry-After", "9"),)

    def test_mapping_snapshots_the_top_level_public_field_bindings(
        self, mapper: HttpErrorMapper
    ) -> None:
        class _Hinted(CodedError):
            def __init__(self) -> None:
                super().__init__("hinted", code=ErrorCode.CONFLICT)
                self.detail_fields = {"hint": {"attempt": 1}}

            def public_detail(self) -> dict[str, Any]:
                return self.detail_fields

        error = _Hinted()
        response = mapper.response_for(error)
        error.detail_fields["hint"] = {"attempt": 2}

        assert response.fields == (("hint", {"attempt": 1}),)

    def test_the_typed_fields_precede_the_public_ones(self, mapper: HttpErrorMapper) -> None:
        class _Hinted(NotFound):
            def public_detail(self) -> dict[str, Any]:
                return {"hint": "retry"}

        response = mapper.response_for(_Hinted("User", id=1))

        assert [key for key, _ in response.fields] == [ErrorField.ENTITY, ErrorField.ID, "hint"]

    def test_the_code_is_read_before_the_application_hook_runs(
        self, mapper: HttpErrorMapper
    ) -> None:
        response = mapper.response_for(Recoding())

        assert response.code == ErrorCode.CONFLICT


class TestHttpErrorResponseIsAValue:
    @pytest.mark.parametrize("key", ["code", "message", "trace_id"], ids=str)
    def test_construction_rejects_reserved_fields(self, key: str) -> None:
        with pytest.raises(ValueError, match=key):
            HttpErrorResponse(HTTPStatus.FORBIDDEN, "forbidden", "denied", fields=((key, "x"),))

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


class TestDeclaredPublicErrorBody:
    def test_the_detail_is_keyed_by_error_field(self, mapper: HttpErrorMapper) -> None:
        """Every key of a mapped detail is an ``ErrorField`` member."""
        detail = mapper.response_for(NotFound("User", id=1)).detail()

        assert {type(key) for key in detail} == {ErrorField}

    @pytest.mark.parametrize("module", ["loom.http.errors", "loom.rest.constants"])
    def test_error_field_is_gone_from_its_former_homes(self, module: str) -> None:
        """``ErrorField`` lives in ``loom.http.asgi`` alone; no REST module re-exports it."""
        assert not hasattr(importlib.import_module(module), "ErrorField")

    def test_a_query_failure_answers_502_with_exactly_its_public_fields(
        self, mapper: HttpErrorMapper
    ) -> None:
        """The real case: 502, the error's own text, and the failed query name."""
        response = mapper.response_for(QueryFailed())

        assert response.status == HTTPStatus.BAD_GATEWAY
        assert response.detail() == {
            "code": "bad_gateway",
            "message": QUERY_MESSAGE,
            "failed": FAILED_QUERY,
            "trace_id": TRACE_ID,
        }

    def test_a_5xx_keeps_the_fixed_message_when_public_message_is_off(
        self, mapper: HttpErrorMapper
    ) -> None:
        """Extra fields are public; the message is not, unless the error opts in."""
        response = mapper.response_for(HiddenUpstream())

        assert response.status == HTTPStatus.BAD_GATEWAY
        assert response.detail() == {
            "code": "bad_gateway",
            "message": FIXED_500,
            "failed": FAILED_QUERY,
            "trace_id": TRACE_ID,
        }

    def test_a_5xx_shows_its_own_message_when_public_message_is_on(
        self, mapper: HttpErrorMapper
    ) -> None:
        error = HiddenUpstream()
        error.public_message = True

        detail = mapper.response_for(error).detail()

        assert detail["message"] == LEAKY

    def test_a_public_field_the_mapper_did_not_set_is_kept(self, mapper: HttpErrorMapper) -> None:
        """``entity`` is loom's only when this response already carries it."""

        class _NamesTheQuery(SystemError):
            def __init__(self) -> None:
                super().__init__("down")

            def public_detail(self) -> Mapping[str, Any]:
                return {"entity": "Query"}

        detail = mapper.response_for(_NamesTheQuery()).detail()

        assert detail == {
            "code": "system_error",
            "message": FIXED_500,
            "trace_id": TRACE_ID,
            "entity": "Query",
        }

    def test_a_truthy_non_bool_public_message_keeps_the_fixed_5xx_message(
        self, mapper: HttpErrorMapper
    ) -> None:
        error = DeclaredError(HTTPStatus.BAD_GATEWAY, public_message="no")

        assert mapper.response_for(error).detail()["message"] == FIXED_500


class TestMisdeclaredHttpStatus:
    @staticmethod
    def _assert_internal_fallback(response: HttpErrorResponse, expected_code: str) -> None:
        assert (response.status, response.headers, response.detail()) == (
            500,
            (),
            {"code": expected_code, "message": FIXED_500, "trace_id": TRACE_ID},
        )

    @pytest.mark.parametrize(
        ("error", "error_class", "code"),
        [
            (OverridesMessage(), "OverridesMessage", "system_error"),
            (OverridesEntity("User", id=1), "OverridesEntity", "not_found"),
            (MissingAndRefused(), "MissingAndRefused", "not_found"),
        ],
        ids=["message", "entity", "second-typed-field"],
    )
    def test_a_public_detail_that_overrides_a_mapper_field_answers_500(
        self,
        error: CodedError,
        error_class: str,
        code: str,
        mapper: HttpErrorMapper,
        misdeclaration_log: CapturedLog,
    ) -> None:
        """A colliding key is logged and dropped; the client gets the fixed 500."""
        response = mapper.response_for(error)

        self._assert_internal_fallback(response, code)
        assert misdeclaration_log.messages == [HttpEvent.HTTP_ERROR_MISDECLARED]
        assert misdeclaration_log.levels(HttpEvent.HTTP_ERROR_MISDECLARED) == [logging.ERROR]
        assert None not in misdeclaration_log.exception_types(HttpEvent.HTTP_ERROR_MISDECLARED)
        assert misdeclaration_log.named(HttpEvent.HTTP_ERROR_MISDECLARED) == [
            {HttpKey.ERROR_CLASS: error_class}
        ]
        [raised] = misdeclaration_log.exception_messages(HttpEvent.HTTP_ERROR_MISDECLARED)
        assert "public_detail" in raised
        assert "leaked-field-value" not in f"{misdeclaration_log.rendered_text} {raised}"
        assert "leaked-message-host" not in f"{misdeclaration_log.rendered_text} {raised}"

    def test_a_reserved_key_is_refused_before_its_value_is_read(
        self, mapper: HttpErrorMapper
    ) -> None:
        response = mapper.response_for(ReservedRaisingDetail())

        self._assert_internal_fallback(response, "conflict")

    def test_a_public_detail_is_read_once(self, mapper: HttpErrorMapper) -> None:
        """The checked keys are the sent keys, even if the mapping changes between reads."""
        response = mapper.response_for(ShiftingDetail())

        assert response.fields == (("hint", "visible"),)

    @pytest.mark.parametrize(
        ("error", "error_class"),
        [(RaisingDetail(), "RaisingDetail"), (NonMappingDetail(), "NonMappingDetail")],
        ids=["raises", "not-a-mapping"],
    )
    def test_a_broken_public_detail_answers_the_internal_error(
        self,
        error: CodedError,
        error_class: str,
        mapper: HttpErrorMapper,
        misdeclaration_log: CapturedLog,
    ) -> None:
        response = mapper.response_for(error)

        self._assert_internal_fallback(response, "conflict")
        assert misdeclaration_log.messages == [HttpEvent.HTTP_ERROR_MISDECLARED]
        assert misdeclaration_log.levels(HttpEvent.HTTP_ERROR_MISDECLARED) == [logging.ERROR]
        assert None not in misdeclaration_log.exception_types(HttpEvent.HTTP_ERROR_MISDECLARED)
        assert misdeclaration_log.named(HttpEvent.HTTP_ERROR_MISDECLARED) == [
            {HttpKey.ERROR_CLASS: error_class}
        ]
        [raised] = misdeclaration_log.exception_messages(HttpEvent.HTTP_ERROR_MISDECLARED)
        assert "public_detail" in raised
        assert "secret-raise-value" not in f"{misdeclaration_log.rendered_text} {raised}"

    @pytest.mark.parametrize(
        "status",
        [200, 308, 499, 600, 700, True, "502", 502.0],
        ids=["200", "308", "499", "600", "700", "bool", "str", "float"],
    )
    def test_an_invalid_http_status_answers_the_internal_error(
        self, status: object, mapper: HttpErrorMapper, misdeclaration_log: CapturedLog
    ) -> None:
        error = DeclaredError(
            status,
            message="secret-status-host",
            public_message=True,
            detail={"failed": "secret-status-field"},
        )

        response = mapper.response_for(error)

        self._assert_internal_fallback(response, "system_error")
        assert misdeclaration_log.messages == [HttpEvent.HTTP_ERROR_MISDECLARED]
        assert misdeclaration_log.levels(HttpEvent.HTTP_ERROR_MISDECLARED) == [logging.ERROR]
        assert None not in misdeclaration_log.exception_types(HttpEvent.HTTP_ERROR_MISDECLARED)
        assert misdeclaration_log.named(HttpEvent.HTTP_ERROR_MISDECLARED) == [
            {HttpKey.ERROR_CLASS: "DeclaredError"}
        ]
        [raised] = misdeclaration_log.exception_messages(HttpEvent.HTTP_ERROR_MISDECLARED)
        assert "http_status" in raised
        assert "secret-status-host" not in f"{misdeclaration_log.rendered_text} {raised}"
        assert "secret-status-field" not in f"{misdeclaration_log.rendered_text} {raised}"


class TestDeclaredStatusAcceptance:
    def test_a_bare_status_int_is_accepted(self, mapper: HttpErrorMapper) -> None:
        """``http_status = 502`` type-checks as ``int`` and is ``HTTPStatus.BAD_GATEWAY``."""
        response = mapper.response_for(DeclaredError(502, message="no"))

        assert response.status is HTTPStatus.BAD_GATEWAY
        assert response.detail() == {
            "code": ErrorCode.SYSTEM_ERROR,
            "message": FIXED_500,
            "trace_id": TRACE_ID,
        }

    def test_a_bare_401_is_the_unauthorized_status(self, mapper: HttpErrorMapper) -> None:
        """Normalising matters: the challenge compares with ``is``, not equality."""
        response = mapper.response_for(DeclaredError(401, message="sign in"))

        assert response.status is HTTPStatus.UNAUTHORIZED
        assert response.headers == (("WWW-Authenticate", "Bearer"),)
        assert response.detail()["message"] == "sign in"

    @pytest.mark.parametrize("status", [400, 451, 511])
    def test_the_registered_4xx_and_5xx_bounds_are_accepted(
        self, status: int, mapper: HttpErrorMapper
    ) -> None:
        error = DeclaredError(status, message="bound")

        assert mapper.response_for(error).status is HTTPStatus(status)

    def test_an_instance_may_declare_the_status_and_the_public_message(
        self, mapper: HttpErrorMapper
    ) -> None:
        error = SystemError(QUERY_MESSAGE, code=ErrorCode.SYSTEM_ERROR)
        error.http_status = HTTPStatus.BAD_GATEWAY
        error.public_message = True

        response = mapper.response_for(error)

        assert response.status == HTTPStatus.BAD_GATEWAY
        assert response.detail()["message"] == QUERY_MESSAGE
