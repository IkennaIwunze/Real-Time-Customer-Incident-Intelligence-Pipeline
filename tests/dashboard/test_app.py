"""
Tests for the Streamlit dashboard.

The helper functions are tested directly. The page itself is run with Streamlit's
AppTest against a small in-memory stand-in for Redis, so no Redis server is needed.
"""
import json
import os
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

# Add dashboard directory to path for imports
DASHBOARD_DIR = Path(__file__).resolve().parents[2] / "dashboard"
sys.path.insert(0, str(DASHBOARD_DIR))


class TestToNumber:
    """Tests for the to_number helper function."""

    def test_converts_integer_string(self):
        """Integer string is converted to int."""
        from app import to_number

        assert to_number("123") == 123
        assert to_number("0") == 0
        assert to_number("-42") == -42

    def test_converts_float_string(self):
        """Float string is converted to float."""
        from app import to_number

        assert to_number("12.34") == 12.34
        assert to_number("0.5") == 0.5

    def test_returns_non_numeric_string(self):
        """Non-numeric string is returned as-is."""
        from app import to_number

        assert to_number("hello") == "hello"
        assert to_number("N/A") == "N/A"

    def test_returns_non_string(self):
        """Non-string input is returned as-is."""
        from app import to_number

        assert to_number(123) == 123
        assert to_number(None) is None

    def test_integer_detection(self):
        """Whole numbers are returned as int, not float."""
        from app import to_number

        result = to_number("100.0")
        assert isinstance(result, int)
        assert result == 100

        result = to_number("100.5")
        assert isinstance(result, float)
        assert result == 100.5


class TestCountsSeries:
    """Tests for the counts_series helper function."""

    def test_creates_numeric_series(self):
        """Hash mapping is converted to numeric Series."""
        import pandas as pd
        from app import counts_series

        mapping = {"Open": "100", "Resolved": "50", "Closed": "25"}
        series = counts_series(mapping)

        assert isinstance(series, pd.Series)
        assert len(series) == 3
        assert series["Open"] == 100
        assert series["Resolved"] == 50
        assert series["Closed"] == 25

    def test_sorts_descending(self):
        """Series is sorted by count in descending order."""
        import pandas as pd
        from app import counts_series

        mapping = {"Low": "10", "High": "100", "Medium": "50"}
        series = counts_series(mapping)

        values = series.tolist()
        assert values == sorted(values, reverse=True)


class TestFormatKpi:
    """Tests for the format_kpi helper function."""

    def test_formats_integer(self):
        """Integer values are formatted with commas."""
        from app import format_kpi

        assert format_kpi("total_tickets", "1000") == "1,000"
        assert format_kpi("open_tickets", "1000000") == "1,000,000"

    def test_formats_float(self):
        """Float values are formatted with one decimal."""
        from app import format_kpi

        assert format_kpi("some_value", "24.5") == "24.5"
        assert format_kpi("some_value", "123.456") == "123.5"

    def test_handles_empty_string(self):
        """Empty string returns 'n/a'."""
        from app import format_kpi

        assert format_kpi("total_tickets", "") == "n/a"

    def test_adds_hours_suffix(self):
        """Values with 'hours' in name get 'h' suffix."""
        from app import format_kpi

        assert format_kpi("avg_resolution_time_hours", "48") == "48h"


class TestReadHash:
    """Tests for the read_hash helper function."""

    def test_returns_empty_dict_on_no_data(self):
        """Empty hash returns empty dict."""
        import redis
        from app import read_hash

        redis_client = MagicMock(spec=redis.Redis)
        redis_client.hgetall = MagicMock(return_value=None)

        result = read_hash(redis_client, "metrics:kpi")
        assert result == {}

    def test_returns_parsed_hash(self):
        """Hash data is returned as dict."""
        import redis
        from app import read_hash

        redis_client = MagicMock(spec=redis.Redis)
        redis_client.hgetall = MagicMock(
            return_value={"total_tickets": "100", "open_tickets": "25"}
        )

        result = read_hash(redis_client, "metrics:kpi")
        assert result == {"total_tickets": "100", "open_tickets": "25"}


class TestReadJsonList:
    """Tests for the read_json_list helper function."""

    def test_returns_empty_list_on_no_data(self):
        """No data returns empty list."""
        import redis
        from app import read_json_list

        redis_client = MagicMock(spec=redis.Redis)
        redis_client.get = MagicMock(return_value=None)

        result = read_json_list(redis_client, "tickets:recent")
        assert result == []

    def test_returns_parsed_json(self):
        """JSON string is parsed to list."""
        import redis
        from app import read_json_list

        redis_client = MagicMock(spec=redis.Redis)
        redis_client.get = MagicMock(
            return_value=json.dumps([{"id": 1}, {"id": 2}])
        )

        result = read_json_list(redis_client, "tickets:recent")
        assert result == [{"id": 1}, {"id": 2}]

    def test_returns_empty_on_invalid_json(self):
        """Invalid JSON returns empty list."""
        import redis
        from app import read_json_list

        redis_client = MagicMock(spec=redis.Redis)
        redis_client.get = MagicMock(return_value="not json")

        result = read_json_list(redis_client, "tickets:recent")
        assert result == []

    def test_returns_empty_on_non_list(self):
        """Non-list JSON returns empty list."""
        import redis
        from app import read_json_list

        redis_client = MagicMock(spec=redis.Redis)
        redis_client.get = MagicMock(return_value='{"key": "value"}')

        result = read_json_list(redis_client, "tickets:recent")
        assert result == []


# ---------------------------------------------------------------------------
# The page itself
# ---------------------------------------------------------------------------
class FakeRedis:
    """Just the Redis calls the dashboard makes, backed by plain dicts."""

    def __init__(self, hashes=None, strings=None, down=False):
        self.hashes = hashes or {}
        self.strings = strings or {}
        self.down = down

    def ping(self):
        if self.down:
            raise ConnectionError("connection refused")
        return True

    def hgetall(self, key):
        return self.hashes.get(key, {})

    def get(self, key):
        return self.strings.get(key)


FULL_DATA = FakeRedis(
    hashes={
        "metrics:kpi": {
            "total_tickets": "1200",
            "open_tickets": "300",
            "avg_resolution_time_hours": "",
            "critical_unresolved": "7",
        },
        "analytics:status": {"Open": "300", "Resolved": "900"},
        "analytics:category": {
            "Billing": json.dumps({"count": "40", "avg_resolution_time_hours": "12.5"}),
            "Technical": json.dumps({"count": "60", "avg_resolution_time_hours": ""}),
        },
        "analytics:channel": {"Email": "70", "Phone": "30"},
        "analytics:country": {"Nigeria": "55", "Ghana": "45"},
    },
    strings={
        "tickets:recent": json.dumps([{"ticket_id": "TKT-1", "status": "Open"}]),
        "tickets:priority_queue": json.dumps([{"ticket_id": "TKT-2", "priority_level": "High"}]),
        "meta:last_updated": "2026-11-19T10:00:00Z",
    },
)


def run_page(fake):
    """Run dashboard/app.py once with `fake` standing in for Redis."""
    import streamlit as st
    from streamlit.testing.v1 import AppTest

    st.cache_resource.clear()   # get_redis() is cached, so a client from an earlier test would stick
    with patch("redis.Redis", return_value=fake):
        at = AppTest.from_file(str(DASHBOARD_DIR / "app.py"), default_timeout=30)
        at.run()
    return at


class TestPage:
    def test_renders_without_errors_when_data_exists(self):
        at = run_page(FULL_DATA)

        assert not at.exception
        assert not at.error
        assert not at.warning

    def test_shows_kpi_tiles_with_formatting(self):
        at = run_page(FULL_DATA)

        tiles = {m.label: m.value for m in at.metric}
        assert tiles["Total Tickets"] == "1,200"
        assert tiles["Open Tickets"] == "300"
        assert tiles["Avg Resolution Time Hours"] == "n/a"      # empty value, not "h" or "None"
        assert tiles["Critical Unresolved"] == "7"

    def test_shows_when_the_data_was_last_updated(self):
        at = run_page(FULL_DATA)

        assert any("2026-11-19T10:00:00Z" in c.value for c in at.caption)

    def test_shows_tabs_and_tables(self):
        at = run_page(FULL_DATA)

        assert [t.label for t in at.tabs] == ["Overview", "Priority queue", "Analytics"]
        assert len(at.dataframe) >= 3     # recent tickets, priority queue, category table

    def test_warns_when_redis_is_empty(self):
        at = run_page(FakeRedis())

        assert not at.exception
        assert any("no dashboard data" in w.value for w in at.warning)
        assert len(at.metric) == 0

    def test_shows_error_and_stops_when_redis_is_down(self):
        # The fake still holds data, so only st.stop() can keep the page from rendering it.
        at = run_page(FakeRedis(hashes=FULL_DATA.hashes, strings=FULL_DATA.strings, down=True))

        assert not at.exception
        assert any("Failed to connect to Redis" in e.value for e in at.error)
        assert len(at.metric) == 0       # st.stop() kept the rest of the page from rendering

    def test_survives_a_bad_category_value(self):
        broken = FakeRedis(
            hashes={"analytics:category": {"Billing": "not json"}},
            strings={"meta:last_updated": "x"},
        )
        at = run_page(broken)

        assert not at.exception


def test_importing_the_module_does_not_touch_redis():
    """Tests import the helpers; that must not try to connect to Redis."""
    sys.modules.pop("app", None)
    with patch("redis.Redis", side_effect=AssertionError("Redis should not be contacted on import")):
        import app  # noqa: F401