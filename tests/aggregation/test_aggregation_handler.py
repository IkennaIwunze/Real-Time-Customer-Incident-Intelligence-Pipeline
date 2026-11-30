"""
Tests for the aggregation Lambda handler.

Tests cover all helper functions (_get_env_var, _execute_query, _wait_for_query,
_wait_for_queries_parallel, _fetch_query_results) and the handler's end-to-end flow.
External dependencies (Athena, S3) are mocked per-test to prevent leakage.
"""
import json
import os
import sys
import time
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

os.environ.setdefault("AWS_DEFAULT_REGION", "eu-west-1")
os.environ.setdefault("AWS_ACCESS_KEY_ID", "test")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "test")
os.environ.setdefault("ATHENA_DATABASE", "test_db")
os.environ.setdefault("ATHENA_WORKGROUP", "primary")
os.environ.setdefault("ATHENA_RESULTS_BUCKET", "test-results-bucket")
os.environ.setdefault("GOLD_BUCKET", "test-gold-bucket")

from pathlib import Path

HANDLER_DIR = Path(__file__).resolve().parents[2] / "lambdas" / "aggregation"
print("HANDLER_DIR:", HANDLER_DIR, "exists:", (HANDLER_DIR / "handler.py").exists())
sys.path.insert(0, str(HANDLER_DIR))

from handler import (
    _execute_query,
    _fetch_query_results,
    _get_env_var,
    _wait_for_queries_parallel,
    _wait_for_query,
    athena_client,
    handler,
    s3_client,
    ATHENA_DATABASE,
    ATHENA_WORKGROUP,
)


# ---------------------------------------------------------------------------
# _get_env_var
# ---------------------------------------------------------------------------
class TestGetEnvVar:
    """Tests for the _get_env_var helper function."""

    def test_returns_existing_env_var(self):
        """Returns environment variable value when set."""
        os.environ["TEST_GET_ENV"] = "found_it"
        try:
            assert _get_env_var("TEST_GET_ENV") == "found_it"
        finally:
            del os.environ["TEST_GET_ENV"]

    def test_returns_default_when_missing(self):
        """Returns default value when env var is absent."""
        assert _get_env_var("TOTALLY_MISSING_VAR_12345", "fallback") == "fallback"

    def test_raises_when_missing_and_no_default(self):
        """Raises ValueError when env var is absent and no default given."""
        with pytest.raises(ValueError, match="TOTALLY_MISSING_VAR_12345"):
            _get_env_var("TOTALLY_MISSING_VAR_12345")


# ---------------------------------------------------------------------------
# _execute_query
# ---------------------------------------------------------------------------
class TestExecuteQuery:
    """Tests for the _execute_query helper function."""

    def test_submits_query_and_returns_id(self):
        """Query is submitted to Athena and execution ID is returned."""
        with patch.object(
            athena_client,
            "start_query_execution",
            return_value={"QueryExecutionId": "qid-abc"},
        ) as mock_start:
            result = _execute_query("SELECT 1", "test_query")

            assert result == "qid-abc"
            mock_start.assert_called_once()
            call_kwargs = mock_start.call_args[1]
            assert call_kwargs["QueryString"] == "SELECT 1"
            assert call_kwargs["QueryExecutionContext"]["Database"] == ATHENA_DATABASE
            assert call_kwargs["WorkGroup"] == ATHENA_WORKGROUP


# ---------------------------------------------------------------------------
# _wait_for_query
# ---------------------------------------------------------------------------
class TestWaitForQuery:
    """Tests for the _wait_for_query helper function."""

    def test_returns_true_on_success(self):
        """Returns True when Athena reports SUCCEEDED."""
        with patch.object(
            athena_client,
            "get_query_execution",
            return_value={"QueryExecution": {"Status": {"State": "SUCCEEDED"}}},
        ):
            assert _wait_for_query("qid-1", "test") is True

    def test_returns_false_on_failure(self):
        """Returns False when Athena reports FAILED."""
        with patch.object(
            athena_client,
            "get_query_execution",
            return_value={
                "QueryExecution": {
                    "Status": {"State": "FAILED", "StateChangeReason": "Syntax error"}
                }
            },
        ):
            assert _wait_for_query("qid-1", "test") is False

    def test_returns_false_on_cancelled(self):
        """Returns False when Athena reports CANCELLED."""
        with patch.object(
            athena_client,
            "get_query_execution",
            return_value={
                "QueryExecution": {
                    "Status": {"State": "CANCELLED", "StateChangeReason": "User cancelled"}
                }
            },
        ):
            assert _wait_for_query("qid-1", "test") is False

    def test_returns_false_on_timeout(self):
        """Returns False when query stays RUNNING past TIMEOUT_SECONDS.

        Uses a fake clock that only advances on time.sleep(), so logging's own
        time.time() calls don't exhaust the mock.
        """
        clock = MagicMock()
        # First call returns 0 (start), second call returns 0 (still in loop),
        # after sleep advances past timeout
        call_count = {"n": 0}

        def fake_time():
            call_count["n"] += 1
            # Return 0 for the first few calls, then return past-timeout value
            if call_count["n"] <= 2:
                return 0.0
            return 9999.0

        with patch.object(
            athena_client,
            "get_query_execution",
            return_value={"QueryExecution": {"Status": {"State": "RUNNING"}}},
        ), patch("handler.time.time", side_effect=fake_time), patch(
            "handler.time.sleep"
        ):
            assert _wait_for_query("qid-1", "test") is False


# ---------------------------------------------------------------------------
# _wait_for_queries_parallel
# ---------------------------------------------------------------------------
class TestWaitForQueriesParallel:
    """Tests for the _wait_for_queries_parallel helper function."""

    def test_all_succeed(self):
        """Returns True for all queries when all succeed."""
        with patch.object(
            athena_client,
            "get_query_execution",
            return_value={"QueryExecution": {"Status": {"State": "SUCCEEDED"}}},
        ):
            result = _wait_for_queries_parallel({"q1": "id1", "q2": "id2"})
            assert result == {"q1": True, "q2": True}

    def test_mixed_success_and_failure(self):
        """Returns correct status for each query."""
        responses = {
            "id1": {"QueryExecution": {"Status": {"State": "SUCCEEDED"}}},
            "id2": {
                "QueryExecution": {
                    "Status": {"State": "FAILED", "StateChangeReason": "Bad SQL"}
                }
            },
        }
        with patch.object(
            athena_client,
            "get_query_execution",
            side_effect=lambda QueryExecutionId: responses[QueryExecutionId],
        ):
            result = _wait_for_queries_parallel({"q1": "id1", "q2": "id2"})
            assert result["q1"] is True
            assert result["q2"] is False

    def test_marks_remaining_as_failed_on_timeout(self):
        """Queries still running at timeout are marked as failed."""
        call_count = {"n": 0}

        def fake_time():
            call_count["n"] += 1
            if call_count["n"] <= 2:
                return 0.0
            return 9999.0

        with patch.object(
            athena_client,
            "get_query_execution",
            return_value={"QueryExecution": {"Status": {"State": "RUNNING"}}},
        ), patch("handler.time.time", side_effect=fake_time), patch(
            "handler.time.sleep"
        ):
            result = _wait_for_queries_parallel({"q1": "id1", "q2": "id2"})
            assert result["q1"] is False
            assert result["q2"] is False

    def test_handles_api_exception(self):
        """API errors mark the query as failed without crashing."""
        with patch.object(
            athena_client,
            "get_query_execution",
            side_effect=Exception("Throttled"),
        ):
            result = _wait_for_queries_parallel({"q1": "id1"})
            assert result["q1"] is False


# ---------------------------------------------------------------------------
# _fetch_query_results
# ---------------------------------------------------------------------------
class TestFetchQueryResults:
    """Tests for the _fetch_query_results helper function."""

    def test_parses_rows_into_dicts(self):
        """Result rows are parsed into list of dicts with column headers."""
        with patch.object(
            athena_client,
            "get_query_results",
            return_value={
                "ResultSet": {
                    "Rows": [
                        {"Data": [{"VarCharValue": "id"}, {"VarCharValue": "name"}]},
                        {"Data": [{"VarCharValue": "1"}, {"VarCharValue": "Alice"}]},
                        {"Data": [{"VarCharValue": "2"}, {"VarCharValue": "Bob"}]},
                    ]
                }
            },
        ):
            results = _fetch_query_results("qid-1", "test")

            assert len(results) == 2
            assert results[0] == {"id": "1", "name": "Alice"}
            assert results[1] == {"id": "2", "name": "Bob"}

    def test_returns_empty_on_no_result_set(self):
        """Returns empty list when response has no ResultSet."""
        with patch.object(
            athena_client, "get_query_results", return_value={}
        ):
            assert _fetch_query_results("qid-1", "test") == []

    def test_returns_empty_on_no_rows(self):
        """Returns empty list when Rows is empty."""
        with patch.object(
            athena_client,
            "get_query_results",
            return_value={"ResultSet": {"Rows": []}},
        ):
            assert _fetch_query_results("qid-1", "test") == []

    def test_returns_empty_on_header_only(self):
        """Returns empty list when only header row is present (no data)."""
        with patch.object(
            athena_client,
            "get_query_results",
            return_value={
                "ResultSet": {
                    "Rows": [
                        {"Data": [{"VarCharValue": "id"}, {"VarCharValue": "name"}]},
                    ]
                }
            },
        ):
            results = _fetch_query_results("qid-1", "test")
            assert results == []

    def test_handles_null_values_in_rows(self):
        """Columns with missing VarCharValue default to empty string."""
        with patch.object(
            athena_client,
            "get_query_results",
            return_value={
                "ResultSet": {
                    "Rows": [
                        {"Data": [{"VarCharValue": "id"}, {"VarCharValue": "avg"}]},
                        {"Data": [{"VarCharValue": "1"}, {}]},
                    ]
                }
            },
        ):
            results = _fetch_query_results("qid-1", "test")

            assert len(results) == 1
            assert results[0] == {"id": "1", "avg": ""}

    def test_returns_empty_on_api_error(self):
        """Returns empty list when Athena API raises an exception."""
        with patch.object(
            athena_client,
            "get_query_results",
            side_effect=Exception("Access denied"),
        ):
            assert _fetch_query_results("qid-1", "test") == []



# ---------------------------------------------------------------------------
# handler (end-to-end)
# ---------------------------------------------------------------------------
S3_EVENT = {
    "Records": [
        {"s3": {"bucket": {"name": "bronze"}, "object": {"key": "bronze/tickets/file.parquet"}}}
    ]
}

SUCCEEDED = {"QueryExecution": {"Status": {"State": "SUCCEEDED"}}}
FAILED = {"QueryExecution": {"Status": {"State": "FAILED", "StateChangeReason": "boom"}}}


def _result(headers, *rows):
    """Build an Athena get_query_results response."""
    def line(values):
        return {"Data": [{"VarCharValue": v} if v is not None else {} for v in values]}
    return {"ResultSet": {"Rows": [line(headers)] + [line(r) for r in rows]}}


class FakeAthena:
    """Stands in for athena_client. Records every submitted query and answers by query type."""

    def __init__(self, fail_name=None, kpis=None):
        self.submitted = []          # SQL text, in submission order
        self.fail_name = fail_name   # a substring of the SQL whose query should FAIL
        self.kpis = kpis or _result(
            ["total_tickets", "open_tickets", "avg_resolution_time_hours", "critical_unresolved"],
            ["100", "40", "12.5", "3"],
        )

    def start_query_execution(self, QueryString, **kwargs):
        self.submitted.append(QueryString)
        return {"QueryExecutionId": str(len(self.submitted) - 1)}

    def get_query_execution(self, QueryExecutionId):
        sql = self.submitted[int(QueryExecutionId)]
        if self.fail_name and self.fail_name in sql:
            return FAILED
        return SUCCEEDED

    def get_query_results(self, QueryExecutionId):
        sql = self.submitted[int(QueryExecutionId)]
        if "total_tickets" in sql and "critical_unresolved" in sql:
            return self.kpis
        if "GROUP BY status" in sql:
            return _result(["status", "count"], ["Open", "60"], ["Resolved", "40"])
        if "ORDER BY submission_date DESC" in sql:
            return _result(["ticket_id"], ["T-1"], ["T-2"])
        if "priority_level IN" in sql:
            return _result(["ticket_id"], ["T-9"])
        return _result(["name", "count"], ["x", "1"])


@pytest.fixture
def aws():
    """Fake Athena and S3, with sleep disabled. Yields (fake_athena, put_object_mock)."""
    fake = FakeAthena()
    with patch.object(athena_client, "start_query_execution", side_effect=fake.start_query_execution), \
         patch.object(athena_client, "get_query_execution", side_effect=fake.get_query_execution), \
         patch.object(athena_client, "get_query_results", side_effect=fake.get_query_results), \
         patch.object(s3_client, "put_object", return_value={}) as put, \
         patch("handler.time.sleep"):
        yield fake, put


class TestHandler:
    """End-to-end tests for the aggregation handler function."""

    def test_returns_200_and_summary_on_success(self, aws):
        result = handler(S3_EVENT, MagicMock())

        assert result["statusCode"] == 200
        assert result["gold_location"] == f"s3://{os.environ['GOLD_BUCKET']}/gold/dashboard_data.json"
        assert result["metrics"]["total_tickets"] == 100
        assert result["metrics"]["open_tickets"] == 40
        assert result["metrics"]["recent_tickets_count"] == 2
        assert result["metrics"]["priority_queue_count"] == 1

    def test_runs_merge_first_then_seven_aggregation_queries(self, aws):
        fake, _ = aws
        handler(S3_EVENT, MagicMock())

        assert len(fake.submitted) == 8
        assert "MERGE INTO" in fake.submitted[0]
        assert all("MERGE INTO" not in sql for sql in fake.submitted[1:])

    def test_writes_dashboard_json_to_gold_bucket(self, aws):
        _, put = aws
        handler(S3_EVENT, MagicMock())

        put.assert_called_once()
        kwargs = put.call_args[1]
        assert kwargs["Bucket"] == os.environ["GOLD_BUCKET"]
        assert kwargs["Key"] == "gold/dashboard_data.json"
        assert kwargs["ContentType"] == "application/json"
        body = json.loads(kwargs["Body"])
        assert set(body) == {
            "timestamp", "kpis", "status_breakdown", "category_breakdown",
            "channel_breakdown", "country_breakdown", "priority_queue", "recent_tickets",
        }
        assert body["kpis"]["total_tickets"] == "100"
        assert body["status_breakdown"] == [
            {"status": "Open", "count": "60"},
            {"status": "Resolved", "count": "40"},
        ]

    def test_empty_tables_give_zero_metrics_instead_of_crashing(self, aws):
        """On an empty silver table SUM() is NULL, which Athena returns as a missing value."""
        fake, put = aws
        fake.kpis = _result(
            ["total_tickets", "open_tickets", "avg_resolution_time_hours", "critical_unresolved"],
            ["0", None, None, None],
        )
        result = handler(S3_EVENT, MagicMock())

        assert result["statusCode"] == 200
        assert result["metrics"]["total_tickets"] == 0
        assert result["metrics"]["open_tickets"] == 0
        put.assert_called_once()

    def test_merge_failure_raises_and_skips_everything_else(self, aws):
        fake, put = aws
        fake.fail_name = "MERGE INTO"

        with pytest.raises(RuntimeError, match="MERGE INTO"):
            handler(S3_EVENT, MagicMock())

        assert len(fake.submitted) == 1      # no aggregation queries were started
        put.assert_not_called()              # nothing written to gold

    def test_aggregation_query_failure_raises_and_writes_nothing(self, aws):
        fake, put = aws
        fake.fail_name = "GROUP BY ticket_channel"

        with pytest.raises(RuntimeError, match="channel_breakdown"):
            handler(S3_EVENT, MagicMock())

        put.assert_not_called()

    def test_unexpected_error_is_raised_not_swallowed(self, aws):
        with patch.object(athena_client, "start_query_execution", side_effect=Exception("Unexpected")):
            with pytest.raises(Exception, match="Unexpected"):
                handler(S3_EVENT, MagicMock())

    def test_s3_write_failure_raises(self, aws):
        _, put = aws
        put.side_effect = Exception("AccessDenied")

        with pytest.raises(Exception, match="AccessDenied"):
            handler(S3_EVENT, MagicMock())