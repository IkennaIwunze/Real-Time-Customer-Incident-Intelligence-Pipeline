"""
Serving Lambda for the Real-Time Customer Incident Intelligence Pipeline.

This Lambda:
1. Reads pre-aggregated dashboard data from S3 gold layer (dashboard_data.json)
2. Writes each section atomically to Redis using a pipeline for instant dashboard reads
3. Sets TTL on keys and propagates errors for retry/DLQ handling

Triggered by S3 event notification on gold/dashboard_data.json writes.

Environment variables required:
- GOLD_BUCKET: S3 bucket containing gold layer data
- GOLD_PREFIX: S3 prefix for gold data (default: gold)
- REDIS_HOST: Redis server hostname
- REDIS_PORT: Redis server port (default: 6379)
- REDIS_PASSWORD: Redis password (optional, for production)
- REDIS_DB: Redis database number (default: 0)
- REDIS_TTL_SECONDS: TTL for Redis keys in seconds (default: 86400)
"""

import datetime
import json
import logging
import os
from typing import Any, Dict, Optional

import boto3
import redis

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# AWS clients
s3_client = boto3.client("s3")


def _get_env_var(name: str, default: Optional[str] = None) -> str:
    """Get environment variable or return default/raise error."""
    value = os.environ.get(name)
    if value:
        return value
    if default is not None:
        return default
    raise ValueError(f"Environment variable {name} is required")


GOLD_BUCKET = _get_env_var("GOLD_BUCKET")
GOLD_PREFIX = _get_env_var("GOLD_PREFIX", "gold")
REDIS_HOST = _get_env_var("REDIS_HOST")
REDIS_PORT = int(_get_env_var("REDIS_PORT", "6379"))
REDIS_PASSWORD = os.environ.get("REDIS_PASSWORD")
REDIS_DB = int(_get_env_var("REDIS_DB", "0"))
REDIS_TTL_SECONDS = int(_get_env_var("REDIS_TTL_SECONDS", "86400"))


def _get_redis_client() -> redis.Redis:
    """Create Redis client with connection pooling."""
    return redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        password=REDIS_PASSWORD,
        db=REDIS_DB,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=5,
    )


def _text(value: Any) -> str:
    """Coerce a value to text, treating None as empty string."""
    if value is None:
        return ""
    return str(value)


def _fetch_dashboard_data() -> Dict[str, Any]:
    """Fetch dashboard_data.json from S3 gold layer."""
    gold_key = f"{GOLD_PREFIX.strip('/')}/dashboard_data.json"
    logger.info("Fetching dashboard data from s3://%s/%s", GOLD_BUCKET, gold_key)

    try:
        response = s3_client.get_object(Bucket=GOLD_BUCKET, Key=gold_key)
        content = response["Body"].read().decode("utf-8")
        data = json.loads(content)
        logger.info("Successfully fetched dashboard data (timestamp: %s)", data.get("timestamp"))
        return data
    except Exception as e:
        logger.error("Error fetching dashboard data from S3: %s", str(e))
        raise


def _write_to_redis(redis_client: redis.Redis, dashboard_data: Dict[str, Any]) -> Dict[str, int]:
    """
    Write dashboard data atomically to Redis using a transaction pipeline.

    Redis key design:
    - metrics:kpi → Hash storing KPI values (coerced non-None)
    - tickets:recent → JSON string (list of 20 recent tickets)
    - tickets:priority_queue → JSON string (list of up to 50 priority tickets)
    - analytics:status → Hash (status → count)
    - analytics:category → Hash (category → JSON string of {count, avg_resolution_time_hours})
    - analytics:channel → Hash (channel → count)
    - analytics:country → Hash (country → count)
    - meta:last_updated → String timestamp

    Returns dict of {key_name: records_written} for logging.
    """
    stats = {}

    with redis_client.pipeline(transaction=True) as pipe:
        # 0. Metadata timestamp (fallback to current UTC if missing)
        timestamp = dashboard_data.get("timestamp")
        if not timestamp:
            timestamp = datetime.datetime.now(datetime.timezone.utc).isoformat()
        pipe.set("meta:last_updated", timestamp)
        if REDIS_TTL_SECONDS > 0:
            pipe.expire("meta:last_updated", REDIS_TTL_SECONDS)
        stats["meta:last_updated"] = 1

        # 1. Write KPIs as hash (coerce None to empty string)
        kpis = dashboard_data.get("kpis", {})
        pipe.delete("metrics:kpi")
        if kpis:
            safe_kpis = {str(k): _text(v) for k, v in kpis.items()}
            pipe.hset("metrics:kpi", mapping=safe_kpis)
            if REDIS_TTL_SECONDS > 0:
                pipe.expire("metrics:kpi", REDIS_TTL_SECONDS)
            stats["metrics:kpi"] = len(safe_kpis)
            logger.info("Queued %d KPI metrics to metrics:kpi", len(safe_kpis))

        # 2. Write recent tickets as JSON list
        recent_tickets = dashboard_data.get("recent_tickets", [])
        pipe.delete("tickets:recent")
        if recent_tickets:
            pipe.set("tickets:recent", json.dumps(recent_tickets))
            if REDIS_TTL_SECONDS > 0:
                pipe.expire("tickets:recent", REDIS_TTL_SECONDS)
            stats["tickets:recent"] = len(recent_tickets)
            logger.info("Queued %d recent tickets to tickets:recent", len(recent_tickets))

        # 3. Write priority queue as JSON list
        priority_queue = dashboard_data.get("priority_queue", [])
        pipe.delete("tickets:priority_queue")
        if priority_queue:
            pipe.set("tickets:priority_queue", json.dumps(priority_queue))
            if REDIS_TTL_SECONDS > 0:
                pipe.expire("tickets:priority_queue", REDIS_TTL_SECONDS)
            stats["tickets:priority_queue"] = len(priority_queue)
            logger.info("Queued %d priority tickets to tickets:priority_queue", len(priority_queue))

        # 4. Write status breakdown as hash
        status_breakdown = dashboard_data.get("status_breakdown", [])
        pipe.delete("analytics:status")
        if status_breakdown:
            status_mapping = {
                _text(item.get("status")) or "Unknown": _text(item.get("count"))
                for item in status_breakdown
            }
            if status_mapping:
                pipe.hset("analytics:status", mapping=status_mapping)
                if REDIS_TTL_SECONDS > 0:
                    pipe.expire("analytics:status", REDIS_TTL_SECONDS)
                stats["analytics:status"] = len(status_mapping)
                logger.info("Queued %d status breakdowns to analytics:status", len(status_mapping))

        # 5. Write category breakdown as hash
        category_breakdown = dashboard_data.get("category_breakdown", [])
        pipe.delete("analytics:category")
        if category_breakdown:
            category_mapping = {}
            for item in category_breakdown:
                category = _text(item.get("issue_category")) or "Unknown"
                category_mapping[category] = json.dumps({
                    "count": _text(item.get("count")),
                    "avg_resolution_time_hours": _text(item.get("avg_resolution_time_hours"))
                })
            if category_mapping:
                pipe.hset("analytics:category", mapping=category_mapping)
                if REDIS_TTL_SECONDS > 0:
                    pipe.expire("analytics:category", REDIS_TTL_SECONDS)
                stats["analytics:category"] = len(category_mapping)
                logger.info("Queued %d category breakdowns to analytics:category", len(category_mapping))

        # 6. Write channel breakdown as hash
        channel_breakdown = dashboard_data.get("channel_breakdown", [])
        pipe.delete("analytics:channel")
        if channel_breakdown:
            channel_mapping = {
                _text(item.get("ticket_channel")) or "Unknown": _text(item.get("count"))
                for item in channel_breakdown
            }
            if channel_mapping:
                pipe.hset("analytics:channel", mapping=channel_mapping)
                if REDIS_TTL_SECONDS > 0:
                    pipe.expire("analytics:channel", REDIS_TTL_SECONDS)
                stats["analytics:channel"] = len(channel_mapping)
                logger.info("Queued %d channel breakdowns to analytics:channel", len(channel_mapping))

        # 7. Write country breakdown as hash
        country_breakdown = dashboard_data.get("country_breakdown", [])
        pipe.delete("analytics:country")
        if country_breakdown:
            country_mapping = {
                _text(item.get("customer_country")) or "Unknown": _text(item.get("count"))
                for item in country_breakdown
            }
            if country_mapping:
                pipe.hset("analytics:country", mapping=country_mapping)
                if REDIS_TTL_SECONDS > 0:
                    pipe.expire("analytics:country", REDIS_TTL_SECONDS)
                stats["analytics:country"] = len(country_mapping)
                logger.info("Queued %d country breakdowns to analytics:country", len(country_mapping))

        # Execute all commands atomically
        pipe.execute()
        logger.info("Successfully executed Redis transaction pipeline")

    return stats


def handler(event: Any, context: Any) -> Dict[str, Any]:
    """
    AWS Lambda entry point for serving pipeline.

    Triggered by S3 event notification on gold/dashboard_data.json writes.
    Fetches pre-aggregated data from S3 and writes atomically to Redis for instant dashboard reads.
    """
    redis_client = None
    try:
        logger.info("Serving pipeline started")

        # Fetch dashboard data from S3
        dashboard_data = _fetch_dashboard_data()

        # Connect to Redis
        redis_client = _get_redis_client()
        logger.info("Connected to Redis at %s:%d", REDIS_HOST, REDIS_PORT)

        # Write all sections atomically to Redis
        stats = _write_to_redis(redis_client, dashboard_data)

        logger.info("Serving pipeline completed successfully")
        return {
            "statusCode": 200,
            "message": "Dashboard data successfully written to Redis",
            "timestamp": dashboard_data.get("timestamp"),
            "stats": stats,
            "ttl_seconds": REDIS_TTL_SECONDS,
        }

    except Exception:
        logger.exception("Error during serving pipeline")
        raise
    finally:
        if redis_client is not None:
            try:
                redis_client.close()
            except Exception:
                pass
