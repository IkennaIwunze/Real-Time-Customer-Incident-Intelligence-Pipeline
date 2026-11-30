"""
Tests for the ingestion Lambda handler.

These are unit tests that verify the handler logic without requiring actual
AWS services. External dependencies (Kafka, S3, Schema Registry) are mocked.
"""
import base64
import io
import json
import os
import sys
from unittest.mock import MagicMock, patch

import pytest

# Add lambdas directory to path for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "lambdas", "ingestion"))

# Test fixtures for mocking
SAMPLE_SCHEMA = {
    "type": "record",
    "name": "Ticket",
    "fields": [
        {"name": "ticket_id", "type": "string"},
        {"name": "customer_id", "type": "string"},
        {"name": "customer_name", "type": "string"},
        {"name": "customer_email", "type": "string"},
        {"name": "customer_country", "type": "string"},
        {"name": "agent_id", "type": ["null", "string"], "default": None},
        {"name": "agent_name", "type": ["null", "string"], "default": None},
        {"name": "ticket_subject", "type": "string"},
        {"name": "ticket_description", "type": "string"},
        {"name": "issue_category", "type": "string"},
        {"name": "priority_level", "type": "string"},
        {"name": "ticket_channel", "type": "string"},
        {"name": "status", "type": "string"},
        {"name": "submission_date", "type": "string"},
        {"name": "resolution_time_hours", "type": ["null", "double"], "default": None},
        {"name": "resolved_at", "type": ["null", "string"], "default": None},
    ]
}

SAMPLE_DEBEZIUM_RECORD = {
    "payload": {
        "before": None,
        "after": {
            "ticket_id": "TKT-00000001",
            "customer_id": "CUST-0001",
            "customer_name": "Alexander Wright",
            "customer_email": "alexander.wright@apextech.com",
            "customer_country": "United States",
            "agent_id": "AGT-0001",
            "agent_name": "Sarah Jenkins",
            "ticket_subject": "Application crashes on settings page",
            "ticket_description": "The application crashes every time I open the settings tab.",
            "issue_category": "Technical",
            "priority_level": "High",
            "ticket_channel": "Web Portal",
            "status": "Open",
            "submission_date": "2026-11-18T10:00:00Z",
            "resolution_time_hours": None,
            "resolved_at": None
        },
        "source": {
            "db": "incident_intelligence",
            "table": "tickets"
        },
        "op": "c",
        "ts_ms": 1731921600000
    }
}


TICKET_SCHEMA = {
    "type": "record",
    "name": "Ticket",
    "fields": [
        {"name": "ticket_id", "type": "string"},
        {"name": "status", "type": "string"},
    ],
}


def make_karapace_payload(record, schema_id=1234):
    """Bytes in the Confluent wire format: magic byte, 4-byte schema id, Avro body."""
    from fastavro import parse_schema, schemaless_writer

    buf = io.BytesIO()
    buf.write(b"\x00")
    buf.write(schema_id.to_bytes(4, byteorder="big"))
    schemaless_writer(buf, parse_schema(TICKET_SCHEMA), record)
    return buf.getvalue()


@pytest.fixture
def fake_registry():
    """Replaces the Schema Registry HTTP call so no test needs a running Karapace."""
    with patch("handler._fetch_schema_registry_schema", return_value=TICKET_SCHEMA) as mock:
        yield mock



class TestIterEventRecords:
    """Tests for the _iter_event_records helper function."""

    def test_empty_event_returns_nothing(self):
        """Empty event produces no records."""
        from handler import _iter_event_records

        assert list(_iter_event_records({})) == []
        assert list(_iter_event_records([])) == []
        assert list(_iter_event_records(None)) == []
        assert list(_iter_event_records("not a dict or list")) == []

    def test_list_of_records(self):
        """List of record dicts yields records."""
        from handler import _iter_event_records

        records = [
            {"value": "record1"},
            {"value": "record2"},
        ]

        result = list(_iter_event_records(records))
        assert len(result) == 2
        assert result[0] == {"value": "record1"}
        assert result[1] == {"value": "record2"}

    def test_dict_records_format(self):
        """AWS Kafka ESM format with dict of records."""
        from handler import _iter_event_records

        event = {
            "records": {
                "topic-partition-0": [
                    {"value": "record1"},
                    {"value": "record2"},
                ],
                "topic-partition-1": [
                    {"value": "record3"},
                ],
            }
        }

        result = list(_iter_event_records(event))
        assert len(result) == 3

    def test_records_list_format(self):
        """Format with records as direct list."""
        from handler import _iter_event_records

        event = {
            "records": [
                {"value": "record1"},
                {"value": "record2"},
            ]
        }

        result = list(_iter_event_records(event))
        assert len(result) == 2

    def test_aws_records_format(self):
        """AWS Lambda format with Records key."""
        from handler import _iter_event_records

        event = {
            "Records": [
                {"body": "record1"},
                {"body": "record2"},
            ]
        }

        result = list(_iter_event_records(event))
        assert len(result) == 2


class TestDecodeAvroRecord:
    """Tests for the _decode_avro_record function."""

    def test_dict_input_returns_as_is(self):
        """Dict input is returned unchanged."""
        from handler import _decode_avro_record

        record = {"key": "value"}
        assert _decode_avro_record(record) == record

    def test_bytes_with_karapace_format(self, fake_registry):
        """Bytes payload with magic byte + schema_id + avro_data is decoded."""
        from handler import _decode_avro_record

        record_data = {"ticket_id": "TKT-00000001", "status": "Open"}

        result = _decode_avro_record(make_karapace_payload(record_data))

        assert result == record_data
        fake_registry.assert_called_once_with(1234)   # schema id was read from the payload

    def test_invalid_bytes_returns_empty_dict(self):
        """Invalid bytes payload returns empty dict."""
        from handler import _decode_avro_record

        assert _decode_avro_record(b"not valid avro") == {}
        assert _decode_avro_record(b"") == {}

    def test_string_json_input(self):
        """JSON string is parsed to dict."""
        from handler import _decode_avro_record

        json_str = '{"key": "value"}'
        assert _decode_avro_record(json_str) == {"key": "value"}

    def test_empty_string_returns_empty_dict(self):
        """Empty string returns empty dict."""
        from handler import _decode_avro_record

        assert _decode_avro_record("") == {}
        assert _decode_avro_record("   ") == {}


class TestDecodePayload:
    """Tests for the _decode_payload function."""

    def test_none_input(self):
        """None input returns empty dict."""
        from handler import _decode_payload

        assert _decode_payload(None) == {}

    def test_dict_input(self):
        """Dict input is returned as-is."""
        from handler import _decode_payload

        record = {"key": "value"}
        assert _decode_payload(record) == record

    def test_json_string_input(self):
        """JSON string is parsed."""
        from handler import _decode_payload

        result = _decode_payload('{"key": "value"}')
        assert result == {"key": "value"}

    def test_base64_encoded_avro(self, fake_registry):
        """Kafka event source mappings deliver the raw Avro bytes base64-encoded."""
        from handler import _decode_payload

        record_data = {"ticket_id": "TKT-00000001", "status": "Open"}
        b64_value = base64.b64encode(make_karapace_payload(record_data)).decode()

        assert _decode_payload(b64_value) == record_data

    def test_unreadable_string_returns_empty_dict(self):
        """A string that is neither JSON nor valid Avro gives an empty dict."""
        from handler import _decode_payload

        assert _decode_payload("not json and not base64 avro!") == {}


class TestNormalizeTicketRecord:
    """Tests for the _normalize_ticket_record function."""

    def test_debezium_after_format(self):
        """Debezium record with 'after' field is normalized."""
        from handler import _normalize_ticket_record

        record = {
            "after": {
                "ticket_id": "TKT-00000001",
                "customer_name": "Test User",
            },
            "source": {"db": "test_db", "table": "tickets"},
            "op": "c",
            "ts_ms": 1731921600000
        }

        result = _normalize_ticket_record(record)

        assert result["ticket_id"] == "TKT-00000001"
        assert result["customer_name"] == "Test User"
        assert result["_op"] == "c"
        assert result["_source_db"] == "test_db"
        assert result["_source_table"] == "tickets"
        assert result["_source_ts_ms"] == 1731921600000
        assert "_ingested_at" in result

    def test_debezium_without_after(self):
        """Debezium record without 'after' returns empty dict."""
        from handler import _normalize_ticket_record

        record = {"payload": {"before": {"id": 1}}}  # only before, no after
        assert _normalize_ticket_record(record) == {}

    def test_flat_ticket_record(self):
        """Flat ticket record (without Debezium wrapper) is normalized."""
        from handler import _normalize_ticket_record

        record = {
            "ticket_id": "TKT-00000001",
            "customer_name": "Test User",
        }

        result = _normalize_ticket_record(record)

        assert result["ticket_id"] == "TKT-00000001"
        assert result["customer_name"] == "Test User"
        assert "_op" in result
        assert "_ingested_at" in result


class TestIterEventRecordsIntegration:
    """Integration tests for record iteration."""

    def test_multiple_partitions(self):
        """Records from multiple partitions are collected."""
        from handler import _iter_event_records

        event = {
            "records": {
                "incident_intelligence.tickets-0": [
                    {"value": {"id": 1}},
                    {"value": {"id": 2}},
                ],
                "incident_intelligence.tickets-1": [
                    {"value": {"id": 3}},
                ],
            }
        }

        records = list(_iter_event_records(event))
        assert len(records) == 3
        ids = [r.get("value", {}).get("id") for r in records]
        assert sorted(ids) == [1, 2, 3]


class TestHandlerIntegration:
    """Tests for the main handler function."""

    @pytest.fixture
    def s3(self, monkeypatch):
        """Fake S3 client and bucket settings. The handler builds its client per call."""
        monkeypatch.setenv("BRONZE_BUCKET", "test-bronze-bucket")
        monkeypatch.setenv("BRONZE_PREFIX", "bronze/tickets")
        with patch("handler.boto3.client") as mock_client:
            yield mock_client.return_value

    def test_handler_writes_parquet_to_s3(self, s3):
        """A Debezium record is normalised and written to S3 as a readable parquet file."""
        import pyarrow.parquet as pq
        from handler import handler

        event = {"records": {"topic-partition-0": [{"value": SAMPLE_DEBEZIUM_RECORD}]}}

        result = handler(event, MagicMock())

        assert result["statusCode"] == 200
        assert result["processed"] == 1
        assert result["storage"]["bucket"] == "test-bronze-bucket"
        assert result["storage"]["key"].startswith("bronze/tickets/")
        assert result["storage"]["key"].endswith(".parquet")

        s3.put_object.assert_called_once()
        kwargs = s3.put_object.call_args[1]
        assert kwargs["Bucket"] == "test-bronze-bucket"
        assert kwargs["Key"] == result["storage"]["key"]

        rows = pq.read_table(io.BytesIO(kwargs["Body"])).to_pylist()
        assert len(rows) == 1
        assert rows[0]["ticket_id"] == "TKT-00000001"
        assert rows[0]["_op"] == "c"
        assert rows[0]["_source_ts_ms"] == 1731921600000

    def test_handler_skips_when_no_usable_records(self, s3):
        """An empty batch writes nothing."""
        from handler import handler

        result = handler({"records": {"topic-partition-0": []}}, MagicMock())

        assert result["statusCode"] == 200
        assert result["processed"] == 0
        s3.put_object.assert_not_called()

    def test_handler_raises_when_s3_write_fails(self, s3):
        """The error is raised so Lambda retries the batch instead of dropping it."""
        from handler import handler

        s3.put_object.side_effect = Exception("AccessDenied")
        event = {"records": {"topic-partition-0": [{"value": SAMPLE_DEBEZIUM_RECORD}]}}

        with pytest.raises(Exception, match="AccessDenied"):
            handler(event, MagicMock())

    def test_handler_raises_when_schema_registry_is_down(self, s3):
        """A registry outage must fail the batch, not silently skip its records."""
        from handler import handler

        with patch("handler._fetch_schema_registry_schema", side_effect=ConnectionError("registry down")):
            event = {"records": {"topic-partition-0": [{"value": base64.b64encode(make_karapace_payload({"ticket_id": "T", "status": "Open"})).decode()}]}}
            with pytest.raises(ConnectionError, match="registry down"):
                handler(event, MagicMock())

        s3.put_object.assert_not_called()