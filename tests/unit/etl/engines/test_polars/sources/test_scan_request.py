"""Check the database scans against the same operations on eager Polars frames."""

from __future__ import annotations

import logging
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import polars as pl
import pytest
from polars.testing import assert_frame_equal
from polyfactory import Use

from loom.etl.engines.polars.sources._dynamodb import _ParallelSegmentScanner
from loom.etl.engines.polars.sources._scan_request import ScanRequest
from loom.etl.event import ETLEvent, ETLKey
from loom.testing import SampleFactory, make
from tests.unit.etl.engines.test_polars.sources._doubles import CONTENTION_TIMEOUT

if TYPE_CHECKING:
    from collections.abc import Callable

    from polars._typing import EngineType

    from tests.unit.etl.engines.test_polars.sources._doubles import FailedSegmentStart
    from tests.unit.etl.engines.test_polars.sources.conftest import SegmentContention, SourceScan

_OPEN = pl.col("status") == "open"
_PARAMS = SimpleNamespace(status="open")
_OTHER = pl.DataFrame({"id": [5, 4, 2], "rank": [1, 2, 3]})


class _ScanRequestFactory(SampleFactory[ScanRequest]):
    """Supply the Polars expression without passing it to Polyfactory's truth check."""

    __set_as_default_factory_for_type__ = True
    predicate = Use(lambda: _OPEN)
    n_rows = None


class TestScanRequest:
    def test_filters_on_a_column_excluded_from_the_output(self) -> None:
        request = make(ScanRequest, with_columns=["id"])
        frame = pl.DataFrame({"id": [1, 2], "status": ["closed", "open"]})

        rows = request.shape(frame)

        assert rows.to_dicts() == [{"id": 2}]


@pytest.mark.parametrize("engine", ["in-memory", "streaming"], ids=["in-memory", "streaming"])
class ScanContract:
    @pytest.mark.parametrize(
        ("operation", "limit"),
        [
            pytest.param(lambda rows: rows.filter(_OPEN), None, id="P1-filter"),
            pytest.param(
                lambda rows: rows.filter(pl.col("status") == _PARAMS.status),
                None,
                id="P2-parameter",
            ),
            pytest.param(lambda rows: rows.head(2).filter(_OPEN), None, id="P3-head-filter"),
            pytest.param(lambda rows: rows.filter(_OPEN).head(2), None, id="P4-filter-head"),
            pytest.param(
                lambda rows: rows.head(4).filter(_OPEN).head(1), None, id="P5-two-batches"
            ),
            pytest.param(lambda rows: rows.filter(_OPEN).select("id"), None, id="P6-filter-select"),
            pytest.param(
                lambda rows: rows.select("id", "status").filter(_OPEN),
                None,
                id="P6-select-filter",
            ),
            pytest.param(lambda rows: rows.sort("amount").head(2), None, id="P7-sort-head"),
            pytest.param(
                lambda rows: rows.filter(_OPEN).sort("amount").head(1),
                None,
                id="P7-filter-sort-head",
            ),
            pytest.param(
                lambda rows: rows.join(type(rows)(_OTHER), on="id").filter(_OPEN).sort("id"),
                None,
                id="P8-join-filter",
            ),
            pytest.param(
                lambda rows: rows.filter(_OPEN).group_by("status").agg(pl.col("amount").sum()),
                None,
                id="P9-filter-group",
            ),
            pytest.param(lambda rows: rows.filter(_OPEN), 3, id="P10-spec-limit"),
            pytest.param(lambda rows: rows.head(5).filter(_OPEN), 3, id="P10-spec-limit-smaller"),
            pytest.param(
                lambda rows: rows.head(2).filter(pl.col("id") == 3), 3, id="P10-head-smaller"
            ),
        ],
    )
    def test_matches_eager_polars(
        self,
        scan: SourceScan,
        engine: EngineType,
        operation: Callable,
        limit: int | None,
    ) -> None:
        expected = operation(scan.read(limit).collect())

        result = operation(scan.read(limit)).collect(engine=engine)

        assert_frame_equal(result, expected)

    def test_top_k_matches_eager_polars(self, scan: SourceScan, engine: EngineType) -> None:
        expected = scan.read(None).collect().top_k(2, by="amount")

        result = scan.read(None).top_k(2, by="amount").collect(engine=engine)

        assert_frame_equal(result, expected, check_row_order=False)

    def test_head_before_filter_limits_the_request(
        self, scan: SourceScan, engine: EngineType
    ) -> None:
        frame = scan.read(None).head(2).filter(_OPEN)

        frame.collect(engine=engine)

        assert scan.request_limits() == (2,)

    def test_head_after_filter_keeps_the_unlimited_page_size(
        self, scan: SourceScan, engine: EngineType
    ) -> None:
        frame = scan.read(None).filter(_OPEN).head(2)

        frame.collect(engine=engine)

        assert scan.request_limits()[0] == scan.unlimited_page_limit

    def test_completed_read_counts_raw_rows_across_batches(
        self,
        scan: SourceScan,
        engine: EngineType,
        completed_read: Callable[[], dict[str, Any]],
    ) -> None:
        frame = scan.read(None).head(4).filter(_OPEN).head(1)

        frame.collect(engine=engine)

        assert completed_read()[ETLKey.ROWS] == 4


class TestCompletedRead:
    @pytest.mark.parametrize("scan", ["mongo"], indirect=True, ids=["mongo"])
    def test_skips_the_late_end_of_another_read(
        self, scan: SourceScan, completed_read: Callable[[], dict[str, Any]]
    ) -> None:
        late = {ETLKey.TABLE: "orders", ETLKey.ROWS: 4}
        logging.getLogger("loom.etl").info(ETLEvent.SOURCE_READ_COMPLETED, extra=late)

        scan.read(None).collect()

        assert completed_read()[ETLKey.ROWS] == 6


@pytest.mark.parametrize("scan", ["mongo"], indirect=True, ids=["mongo"])
class TestMongoScan(ScanContract):
    """Cover MongoDB cursor scans."""

    @pytest.mark.usefixtures("zero_scan_budget")
    def test_zero_callback_budget_skips_find(
        self,
        scan: SourceScan,
        engine: EngineType,
        completed_read: Callable[[], dict[str, Any]],
    ) -> None:
        frame = scan.read(1)

        rows = frame.collect(engine=engine)

        read_rows = completed_read()[ETLKey.ROWS]
        assert (rows.to_dicts(), scan.request_limits(), read_rows) == ([], (), 0)


@pytest.mark.parametrize("scan", ["dynamo"], indirect=True, ids=["dynamo"])
class TestDynamoDBScan(ScanContract):
    """Cover DynamoDB paginated scans."""


class TestSegmentedDynamoDBBudget:
    def test_head_limits_driver_to_one_scan(self, segmented_scan: SourceScan) -> None:
        frame = segmented_scan.read(None).head(1)

        rows = frame.collect()

        assert (segmented_scan.request_limits(), rows["id"].to_list()) == ((1,), [1])

    def test_spec_limit_caps_tail_rows(self, segmented_scan: SourceScan) -> None:
        frame = segmented_scan.read(1)

        rows = frame.collect()

        assert rows["id"].to_list() == [1]

    def test_short_page_releases_unused_reservation(self, segmented_scan: SourceScan) -> None:
        frame = segmented_scan.read(7)

        rows = frame.collect()

        assert (segmented_scan.request_limits(), sorted(rows["id"].to_list())) == (
            (7, 4),
            [1, 1, 2, 2, 3, 3],
        )


class TestParallelSegmentScanner:
    def test_startup_failure_joins_the_running_segment(
        self, failed_segment_start: FailedSegmentStart
    ) -> None:
        client, submitted, error = failed_segment_start

        with pytest.raises(RuntimeError, match=str(error)) as raised:
            _ParallelSegmentScanner(client, {"Limit": 1}, 2, budget_changed=client.condition)

        (worker,) = submitted
        assert (raised.value, client.condition.woken.is_set(), worker.done(), client.calls) == (
            error,
            True,
            True,
            1,
        )

    def test_in_flight_reservation_caps_driver_requests(
        self, segment_contention: SegmentContention
    ) -> None:
        scanner, client, _, _ = segment_contention
        client.release.set()

        rows = list(scanner)

        assert (client.request_limits, [row["id"] for row in rows]) == ([1], [1])

    def test_close_wakes_waiting_segment_while_scan_is_in_flight(
        self, segment_contention: SegmentContention
    ) -> None:
        scanner, _, condition, closer = segment_contention

        closer.submit(scanner.close)

        assert condition.woken.wait(CONTENTION_TIMEOUT)
