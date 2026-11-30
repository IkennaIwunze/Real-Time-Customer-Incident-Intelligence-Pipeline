"""
Tests for the serving Lambda handler.

Tests cover all helper functions (_get_env_var, _text, _fetch_dashboard_data,
_write_to_redis) and the handler's end-to-end flow. External dependencies
(S3, Redis) are mocked per-test to prevent leakage.
"""
import json
import os
import sys
from unittest.mock import MagicMock, patch

import pytest

# The handler reads these when it is imported
os.environ.setdefault("AWS_DEFAULT_REGION", "eu-west-1")
os.environ.setdefault("AWS_ACCESS_KEY_ID", "test")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "test")
os.environ.setdefault("GOLD_BUCKET", "test-gold-bucket")
os.environ.setdefault("REDIS_HOST", "test-redis")

# Add lambdas directory to path for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "lambdas", "serving"))


def make_redis_mock():
    """A mock Redis client whose pipeline works as `with client.pipeline(...) as pipe`.

    The handler uses the pipeline as a context manager, and `with` hands back whatever
    __enter__ returns. Without the two lines below that would be a different mock from
    pipe_mock, so every call the handler made would be invisible to the tests.
    """
    redis_mock = MagicMock()
    pipe_mock = MagicMock()
    pipe_mock.__enter__.return_value = pipe_mock
    pipe_mock.__exit__.return_value = False
    redis_mock.pipeline.return_value = pipe_mock
    return redis_mock, pipe_mock


def s3_response(data):
    """What s3_client.get_object returns: the body is bytes, as in real S3."""
    return {"Body": MagicMock(read=MagicMock(return_value=json.dumps(data).encode("utf-8")))}


def gold_data(**overrides):
    data = {
        "timestamp": "2026-11-19T00:00:00Z",
        "kpis": {},
        "recent_tickets": [],
        "priority_queue": [],
        "status_breakdown": [],
        "category_breakdown": [],
        "channel_breakdown": [],
        "country_breakdown": [],
    }
    data.update(overrides)
    return data


# ---------------------------------------------------------------------------
# _get_env_var
# ---------------------------------------------------------------------------
class TestGetEnvVar:
    """Tests for the _get_env_var helper function."""

    def test_returns_existing_env_var(self):
        """Returns environment variable value when set."""
        os.environ["TEST_GET_ENV_VAR"] = "found"
        try:
            from handler import _get_env_var

            assert _get_env_var("TEST_GET_ENV_VAR") == "found"
        finally:
            del os.environ["TEST_GET_ENV_VAR"]

    def test_returns_default_when_missing(self):
        """Returns default value when env var is absent."""
        from handler import _get_env_var

        assert _get_env_var("MISSING_VAR_12345", "default_val") == "default_val"

    def test_raises_when_missing_and_no_default(self):
        """Raises ValueError when env var is absent and no default."""
        from handler import _get_env_var

        with pytest.raises(ValueError, match="MISSING_VAR_12345"):
            _get_env_var("MISSING_VAR_12345")


# ---------------------------------------------------------------------------
# _text helper
# ---------------------------------------------------------------------------
class TestTextHelper:
    """Tests for the _text helper function that coerces values to strings."""

    def test_string_input(self):
        """String input is returned as-is."""
        from handler import _text

        assert _text("hello") == "hello"

    def test_integer_input(self):
        """Integer is converted to string."""
        from handler import _text

        assert _text(123) == "123"

    def test_float_input(self):
        """Float is converted to string."""
        from handler import _text

        assert _text(12.34) == "12.34"

    def test_none_input(self):
        """None input returns empty string (critical: not 'None')."""
        from handler import _text

        assert _text(None) == ""
        assert _text(None) != "None"  # Verify it's not the string "None"

    def test_zero_input(self):
        """Zero is converted to string."""
        from handler import _text

        assert _text(0) == "0"
        assert _text(0.0) == "0.0"


# ---------------------------------------------------------------------------
# _fetch_dashboard_data
# ---------------------------------------------------------------------------
class TestFetchDashboardData:
    """Tests for the _fetch_dashboard_data helper function."""

    def test_fetches_and_parses_json(self):
        """S3 object is fetched and JSON is parsed."""
        from handler import _fetch_dashboard_data

        with patch("handler.s3_client") as s3:
            s3.get_object.return_value = s3_response({"test": "data"})

            result = _fetch_dashboard_data()

        assert result == {"test": "data"}
        s3.get_object.assert_called_once_with(
            Bucket=os.environ["GOLD_BUCKET"], Key="gold/dashboard_data.json"
        )

    def test_raises_on_s3_error(self):
        """Exception is raised when S3 fetch fails."""
        from handler import _fetch_dashboard_data

        with patch("handler.s3_client") as s3:
            s3.get_object.side_effect = Exception("S3 error")
            with pytest.raises(Exception, match="S3 error"):
                _fetch_dashboard_data()


# ---------------------------------------------------------------------------
# _write_to_redis
# ---------------------------------------------------------------------------
class TestWriteToRedis:
    """Tests for _write_to_redis, which queues every write on one transaction pipeline."""

    def test_writes_kpis_as_hash(self):
        redis_mock, pipe = make_redis_mock()
        from handler import _write_to_redis

        _write_to_redis(redis_mock, gold_data(kpis={"total_tickets": "100", "open_tickets": "25"}))

        pipe.delete.assert_any_call("metrics:kpi")
        pipe.hset.assert_any_call(
            "metrics:kpi", mapping={"total_tickets": "100", "open_tickets": "25"}
        )

    def test_null_values_converted_to_empty_string_not_none(self):
        redis_mock, pipe = make_redis_mock()
        from handler import _write_to_redis

        _write_to_redis(
            redis_mock,
            gold_data(
                kpis={"avg_resolution_time_hours": None, "total_tickets": "100"},
                category_breakdown=[
                    {"issue_category": "Technical", "count": "10", "avg_resolution_time_hours": None}
                ],
            ),
        )

        kpi_call = [c for c in pipe.hset.call_args_list if c[0][0] == "metrics:kpi"][0]
        assert kpi_call[1]["mapping"]["avg_resolution_time_hours"] == ""

        category_call = [c for c in pipe.hset.call_args_list if c[0][0] == "analytics:category"][0]
        detail = json.loads(category_call[1]["mapping"]["Technical"])
        assert detail == {"count": "10", "avg_resolution_time_hours": ""}

    def test_empty_sections_delete_keys(self):
        """Every key is deleted first, so an empty section clears stale data."""
        redis_mock, pipe = make_redis_mock()
        from handler import _write_to_redis

        _write_to_redis(redis_mock, gold_data())

        deleted = {c[0][0] for c in pipe.delete.call_args_list}
        assert deleted == {
            "metrics:kpi", "tickets:recent", "tickets:priority_queue",
            "analytics:status", "analytics:category", "analytics:channel", "analytics:country",
        }
        pipe.hset.assert_not_called()   # nothing to write back

    def test_writes_json_for_list_sections(self):
        redis_mock, pipe = make_redis_mock()
        from handler import _write_to_redis

        _write_to_redis(
            redis_mock,
            gold_data(recent_tickets=[{"id": 1}, {"id": 2}], priority_queue=[{"id": 3}]),
        )

        pipe.set.assert_any_call("tickets:recent", json.dumps([{"id": 1}, {"id": 2}]))
        pipe.set.assert_any_call("tickets:priority_queue", json.dumps([{"id": 3}]))

    def test_atomic_pipeline_execution(self):
        """One transaction pipeline, executed once, after everything is queued."""
        redis_mock, pipe = make_redis_mock()
        from handler import _write_to_redis

        _write_to_redis(redis_mock, gold_data(kpis={"total_tickets": "100"}, recent_tickets=[{"id": 1}]))

        redis_mock.pipeline.assert_called_once_with(transaction=True)
        pipe.execute.assert_called_once()
        redis_mock.set.assert_not_called()      # nothing bypassed the pipeline
        redis_mock.hset.assert_not_called()

    def test_writes_meta_last_updated(self):
        redis_mock, pipe = make_redis_mock()
        from handler import _write_to_redis

        _write_to_redis(redis_mock, gold_data(timestamp="2026-11-19T10:00:00Z"))

        pipe.set.assert_any_call("meta:last_updated", "2026-11-19T10:00:00Z")

    def test_meta_last_updated_falls_back_to_now_when_timestamp_missing(self):
        redis_mock, pipe = make_redis_mock()
        from handler import _write_to_redis

        _write_to_redis(redis_mock, gold_data(timestamp=None))

        written = [c for c in pipe.set.call_args_list if c[0][0] == "meta:last_updated"][0][0][1]
        assert written and written != "None"

    def test_keys_expire_after_ttl(self):
        redis_mock, pipe = make_redis_mock()
        from handler import _write_to_redis

        with patch("handler.REDIS_TTL_SECONDS", 3600):
            _write_to_redis(redis_mock, gold_data(kpis={"total_tickets": "1"}))

        pipe.expire.assert_any_call("metrics:kpi", 3600)
        pipe.expire.assert_any_call("meta:last_updated", 3600)

    def test_ttl_zero_means_no_expiry(self):
        """EXPIRE with 0 would delete the key at once, so it must never be sent."""
        redis_mock, pipe = make_redis_mock()
        from handler import _write_to_redis

        with patch("handler.REDIS_TTL_SECONDS", 0):
            _write_to_redis(redis_mock, gold_data(kpis={"total_tickets": "1"}, recent_tickets=[{"id": 1}]))

        pipe.expire.assert_not_called()

    def test_null_label_becomes_unknown(self):
        redis_mock, pipe = make_redis_mock()
        from handler import _write_to_redis

        _write_to_redis(redis_mock, gold_data(status_breakdown=[{"status": None, "count": "5"}]))

        pipe.hset.assert_any_call("analytics:status", mapping={"Unknown": "5"})


# ---------------------------------------------------------------------------
# handler (end-to-end)
# ---------------------------------------------------------------------------
class TestHandler:
    """End-to-end tests for the serving handler function."""

    @pytest.fixture
    def aws(self):
        """Fake S3 and Redis for one test. Yields (s3_mock, redis_mock, pipe_mock)."""
        redis_mock, pipe = make_redis_mock()
        with patch("handler.s3_client") as s3, patch("handler._get_redis_client", return_value=redis_mock):
            s3.get_object.return_value = s3_response(gold_data(kpis={"total_tickets": "100"}))
            yield s3, redis_mock, pipe

    def test_handler_returns_200_on_success(self, aws):
        from handler import handler

        result = handler({}, MagicMock())

        assert result["statusCode"] == 200
        assert result["message"] == "Dashboard data successfully written to Redis"
        assert result["timestamp"] == "2026-11-19T00:00:00Z"
        assert result["stats"]["metrics:kpi"] == 1
        assert result["stats"]["meta:last_updated"] == 1

    def test_handler_writes_what_it_read_from_s3(self, aws):
        _, _, pipe = aws
        from handler import handler

        handler({}, MagicMock())

        pipe.hset.assert_any_call("metrics:kpi", mapping={"total_tickets": "100"})
        pipe.execute.assert_called_once()

    def test_handler_raises_on_s3_error_and_never_touches_redis(self, aws):
        """Raising (not returning 500) lets Lambda retry the invocation."""
        s3, redis_mock, pipe = aws
        s3.get_object.side_effect = Exception("S3 access denied")
        from handler import handler

        with pytest.raises(Exception, match="S3 access denied"):
            handler({}, MagicMock())

        pipe.execute.assert_not_called()

    def test_handler_raises_and_closes_redis_when_pipeline_fails(self, aws):
        """The Redis connection is closed in `finally`, even when the write fails."""
        _, redis_mock, pipe = aws
        pipe.execute.side_effect = Exception("Redis fail")
        from handler import handler

        with pytest.raises(Exception, match="Redis fail"):
            handler({}, MagicMock())

        redis_mock.close.assert_called_once()

    def test_handler_closes_redis_on_success(self, aws):
        _, redis_mock, _ = aws
        from handler import handler

        handler({}, MagicMock())

        redis_mock.close.assert_called_once()