"""The router bounds a page, and refuses an unusable query, with the standard 400."""

from __future__ import annotations

from http import HTTPStatus

import pytest
from fastapi.testclient import TestClient

from tests.unit.http.fastapi.rest.doubles import ItemsClient

_LIST_PATH = "/items/"


class TestQueryBounds:
    def test_an_oversized_limit_is_clamped_to_the_configured_maximum(
        self, items_client: ItemsClient
    ) -> None:
        """One request must never be able to ask for the whole table."""
        response = items_client(max_limit=200).get(f"{_LIST_PATH}?limit=100000000")
        assert response.json()["limit"] == 200

    def test_a_limit_within_the_maximum_is_honoured(self, items_client: ItemsClient) -> None:
        """Clamping is a ceiling, not a fixed page size."""
        response = items_client(max_limit=200).get(f"{_LIST_PATH}?limit=25")
        assert response.json()["limit"] == 25

    @pytest.mark.parametrize(
        ("max_limit", "expected"),
        [(20, (20, 20)), (200, (200, 50))],
        ids=["below-default", "above-default"],
    )
    def test_the_published_limit_schema_matches_what_the_router_applies(
        self, max_limit: int, expected: tuple[int, int], items_client: ItemsClient
    ) -> None:
        """A client reading the OpenAPI must see the ceiling and default it gets."""
        client = items_client(max_limit=max_limit)
        operation = client.get("/openapi.json").json()["paths"][_LIST_PATH]["get"]
        schema = next(p["schema"] for p in operation["parameters"] if p["name"] == "limit")
        applied = (
            client.get(f"{_LIST_PATH}?limit=100000000").json()["limit"],
            client.get(_LIST_PATH).json()["limit"],
        )
        published = (schema["maximum"], schema["default"])
        assert published == expected
        assert applied == expected

    @pytest.mark.parametrize(
        "query",
        ["limit=abc", "page=abc", "limit=0", "page=0", "page=-3"],
        ids=["limit-nan", "page-nan", "limit-zero", "page-zero", "page-negative"],
    )
    def test_an_unusable_pagination_parameter_answers_400(
        self, query: str, items_client: ItemsClient
    ) -> None:
        """A client error must read as one instead of exploding into a 500."""
        response = items_client().get(f"{_LIST_PATH}?{query}")
        assert response.status_code == 400

    def test_the_400_carries_the_standard_error_body(self, items_client: ItemsClient) -> None:
        """Validation refusals are normalised like every other framework error."""
        detail = items_client().get(f"{_LIST_PATH}?limit=abc").json()["detail"]
        assert (detail["code"], "trace_id" in detail) == ("bad_request", True)

    @pytest.mark.parametrize(
        ("query", "message"),
        [
            ("pagination=sideways", "Invalid pagination mode: 'sideways'."),
            ("sort=id&direction=sideways", "direction must be 'ASC' or 'DESC'."),
            ("__eq=1", "Invalid filter field: '__eq'."),
        ],
        ids=["pagination-mode", "sort-direction", "filter-without-field"],
    )
    def test_an_unusable_query_parameter_answers_the_standard_400(
        self, query: str, message: str, items_client: ItemsClient
    ) -> None:
        """Each query-parsing refusal is a 400 with the standard body and its own message."""
        response = items_client().get(f"{_LIST_PATH}?{query}")
        detail = response.json()["detail"]
        assert response.status_code == HTTPStatus.BAD_REQUEST
        assert (detail["code"], detail["message"]) == ("bad_request", message)


class TestFastApiRequestValidation:
    def test_a_missing_body_is_a_violation_of_the_body_itself(
        self, validated_body_client: TestClient
    ) -> None:
        """A failure located at the body root names ``body``, not an empty field."""
        response = validated_body_client.post("/payload")
        detail = response.json()["detail"]
        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        assert detail["code"] == "rule_violations"
        assert [violation["field"] for violation in detail["violations"]] == ["body"]
