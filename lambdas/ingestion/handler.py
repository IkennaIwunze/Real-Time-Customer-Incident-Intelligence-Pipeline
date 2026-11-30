"""
Cloud-only ingestion Lambda for the Real-Time Customer Incident Intelligence Pipeline.

This Lambda assumes it is invoked by a Kafka event source mapping in AWS, where
Kafka records are already delivered as a batch of event objects. It reads the
Avro payload from each Kafka record, decodes it via the Confluent Schema Registry,
normalizes the Debezium payload, and writes the resulting Bronze data as Parquet
files to S3.
"""

import base64
import binascii
import io
import json
import logging
import os
from datetime import datetime, timezone
from typing import Any, Dict, Iterator, List

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from fastavro import schemaless_reader
from fastavro.schema import parse_schema

logger = logging.getLogger()
logger.setLevel(logging.INFO)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _iter_event_records(event: Any) -> Iterator[Dict[str, Any]]:
    """Yield Kafka records from an AWS Lambda event payload."""
    if isinstance(event, list):
        for record in event:
            if isinstance(record, dict):
                yield record
        return

    if not isinstance(event, dict):
        return

    records = event.get("records")

    if isinstance(records, dict):
        # AWS self-managed / MSK Kafka ESM: {"records": {"topic-partition": [records]}}
        for partition_records in records.values():
            if isinstance(partition_records, list):
                for record in partition_records:
                    if isinstance(record, dict):
                        yield record
        return

    if isinstance(records, list):
        for record in records:
            if isinstance(record, dict):
                yield record
        return

    if "Records" in event and isinstance(event["Records"], list):
        for record in event["Records"]:
            if isinstance(record, dict):
                yield record
        return

    if "value" in event or "payload" in event or "data" in event:
        yield event


def _fetch_schema_registry_schema(schema_id: int) -> Dict[str, Any]:
    """Fetch the Avro schema from Aiven Karapace Schema Registry."""
    registry_url = os.environ.get("SCHEMA_REGISTRY_URL", "").rstrip("/")
    if not registry_url:
        raise ValueError("SCHEMA_REGISTRY_URL is required")

    registry_user = os.environ.get("SCHEMA_REGISTRY_USER", "avnadmin")
    registry_password = os.environ.get("SCHEMA_REGISTRY_PASSWORD")
    auth = (registry_user, registry_password) if registry_password else None

    logger.info("Fetching schema id %s from Karapace registry %s", schema_id, registry_url)
    response = requests.get(
        f"{registry_url}/schemas/ids/{schema_id}",
        auth=auth,
        timeout=30
    )
    response.raise_for_status()
    payload = response.json()
    schema_text = payload.get("schema") or payload.get("schemaString")
    if not schema_text:
        raise ValueError(f"No schema returned for id {schema_id}")
    return json.loads(schema_text)


def _decode_avro_record(raw_value: Any) -> Dict[str, Any]:
    """Decode a karapace Avro payload into a Python dict."""
    if isinstance(raw_value, dict):
        return raw_value

    if isinstance(raw_value, (bytes, bytearray)):
        payload = bytes(raw_value)
    elif isinstance(raw_value, str):
        text = raw_value.strip()
        if not text:
            return {}
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            try:
                payload = base64.b64decode(text)
            except Exception:
                logger.warning("Unable to decode Kafka value as base64 or JSON: %s", raw_value)
                return {}
    else:
        return {}

    if len(payload) < 5 or payload[0] != 0:
        return {}

    schema_id = int.from_bytes(payload[1:5], byteorder="big")
    avro_payload = payload[5:]
    schema = _fetch_schema_registry_schema(schema_id)
    parsed_schema = parse_schema(schema)
    record = schemaless_reader(io.BytesIO(avro_payload), parsed_schema)
    return record


def _decode_payload(raw_value: Any) -> Dict[str, Any]:
    """Decode Kafka message content as Avro or JSON."""
    if raw_value is None:
        return {}

    if isinstance(raw_value, dict):
        return raw_value

    if isinstance(raw_value, (bytes, bytearray)):
        decoded = _decode_avro_record(raw_value)
        if decoded:
            return decoded

    if isinstance(raw_value, str):
        text = raw_value.strip()
        if not text:
            return {}
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            try:
                decoded = base64.b64decode(text, validate=True)
            except (binascii.Error, ValueError):
                logger.warning("Unable to decode Kafka value as JSON or base64: %s", raw_value)
                return {}
            # Not wrapped in try/except on purpose: a Schema Registry outage or a corrupt
            # Avro body must fail the batch so Lambda retries it, not skip the record.
            avro_decoded = _decode_avro_record(decoded)
            if avro_decoded:
                return avro_decoded
            logger.warning("Unable to decode Kafka value as JSON or Avro: %s", raw_value)
            return {}

    return {}


def _normalize_ticket_record(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Normalize a Debezium record into a Bronze-compatible ticket dict."""
    if not isinstance(payload, dict):
        return {}

    if "payload" in payload and isinstance(payload["payload"], dict):
        return _normalize_ticket_record(payload["payload"])

    if "after" in payload:
        after = payload.get("after")
        if not isinstance(after, dict):
            return {}
        record = dict(after)
        source = payload.get("source") or {}
        op = payload.get("op", "r")
        record["_op"] = op
        record["_source_db"] = source.get("db")
        record["_source_table"] = source.get("table")
        record["_source_ts_ms"] = payload.get("ts_ms")
        record["_ingested_at"] = _utc_now_iso()
        return record

    if "ticket_id" in payload:
        record = dict(payload)
        record["_op"] = payload.get("_op", "r")
        record["_source_db"] = payload.get("_source_db")
        record["_source_table"] = payload.get("_source_table")
        record["_ingested_at"] = payload.get("_ingested_at") or _utc_now_iso()
        return record

    return {}


def _write_to_s3_parquet(records: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Write a batch of ticket records to S3 as parquet."""
    bucket = os.environ.get("BRONZE_BUCKET")
    prefix = os.environ.get("BRONZE_PREFIX", "bronze/tickets")

    if not bucket:
        raise ValueError("BRONZE_BUCKET is required")

    date_partition = datetime.now(timezone.utc).strftime("%Y/%m/%d")
    file_name = f"tickets-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%f')}.parquet"
    object_key = f"{prefix.strip('/')}/{date_partition}/{file_name}"

    s3_client = boto3.client("s3", region_name=os.environ.get("AWS_REGION", "eu-west-1"))
    table = pa.Table.from_pylist(records)
    buffer = io.BytesIO()
    pq.write_table(table, buffer)

    s3_client.put_object(
        Bucket=bucket,
        Key=object_key,
        Body=buffer.getvalue(),
        ContentType="application/octet-stream",
    )

    return {"bucket": bucket, "key": object_key}


def handler(event: Any, context: Any) -> Dict[str, Any]:
    """AWS Lambda entry point invoked with a Kafka batch."""
    processed_records: List[Dict[str, Any]] = []

    try:
        logger.info("Received event keys: %s", list(event.keys()) if isinstance(event, dict) else type(event).__name__)

        for raw_record in _iter_event_records(event):
            if not isinstance(raw_record, dict):
                continue

            value = raw_record.get("value")
            if value is None:
                value = raw_record.get("payload")
            if value is None:
                value = raw_record.get("data")

            message = _decode_payload(value)
            if not message:
                logger.info("Skipping empty Kafka record: %s", raw_record)
                continue

            normalized_record = _normalize_ticket_record(message)
            if not normalized_record:
                logger.info("Skipping non-ticket record: %s", message)
                continue

            processed_records.append(normalized_record)

        if not processed_records:
            return {"statusCode": 200, "processed": 0, "records": []}

        storage_result = _write_to_s3_parquet(processed_records)

        return {
            "statusCode": 200,
            "processed": len(processed_records),
            "storage": storage_result,
        }

    except Exception as exc:
        logger.exception("Error while ingesting Kafka records")
        raise
