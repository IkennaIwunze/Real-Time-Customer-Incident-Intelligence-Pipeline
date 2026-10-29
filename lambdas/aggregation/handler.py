"""
Aggregation Lambda for the Real-Time Customer Incident Intelligence Pipeline.

This Lambda:
1. Runs MERGE INTO to upsert bronze tickets into silver_tickets Iceberg table
2. Submits 7 aggregation queries in parallel (KPIs, breakdowns, priority queue, recent tickets)
3. Polls all queries for completion
4. Fetches results and combines into a single JSON object
5. Writes combined results to s3://gold/dashboard_data.json for Redis consumption

Environment variables required:
- ATHENA_DATABASE: Athena database name (e.g., incident_intelligence)
- ATHENA_WORKGROUP: Athena workgroup name
- ATHENA_RESULTS_BUCKET: S3 bucket for Athena query results
- GOLD_BUCKET: S3 bucket for gold layer (dashboard_data.json)
- GOLD_PREFIX: S3 prefix for gold data (default: gold)
- TIMEOUT_SECONDS: Timeout for Athena query execution (default: 300)
"""

import json
import logging
import os
import time
from typing import Any, Dict, List, Optional
from datetime import datetime, timezone

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# AWS clients
athena_client = boto3.client("athena")
s3_client = boto3.client("s3")


def _get_env_var(name: str, default: Optional[str] = None) -> str:
    """Get environment variable or return default/raise error."""
    value = os.environ.get(name)
    if value:
        return value
    if default is not None:
        return default
    raise ValueError(f"Environment variable {name} is required")


ATHENA_DATABASE = _get_env_var("ATHENA_DATABASE")
ATHENA_WORKGROUP = _get_env_var("ATHENA_WORKGROUP")
ATHENA_RESULTS_BUCKET = _get_env_var("ATHENA_RESULTS_BUCKET")
GOLD_BUCKET = _get_env_var("GOLD_BUCKET")
GOLD_PREFIX = _get_env_var("GOLD_PREFIX", "gold")
TIMEOUT_SECONDS = int(_get_env_var("TIMEOUT_SECONDS", "300"))


def _execute_query(query: str, query_name: str) -> str:
    """Execute an Athena query and return the query execution ID."""
    logger.info("Submitting query: %s", query_name)
    response = athena_client.start_query_execution(
        QueryString=query,
        QueryExecutionContext={"Database": ATHENA_DATABASE},
        WorkGroup=ATHENA_WORKGROUP,
    )
    query_execution_id = response["QueryExecutionId"]
    logger.info("Query %s submitted with ID: %s", query_name, query_execution_id)
    return query_execution_id


def _wait_for_query(query_execution_id: str, query_name: str) -> bool:
    """Wait for a single query to complete. Returns True if successful, False if failed/timeout."""
    start_time = time.time()
    while time.time() - start_time < TIMEOUT_SECONDS:
        response = athena_client.get_query_execution(QueryExecutionId=query_execution_id)
        status = response["QueryExecution"]["Status"]["State"]

        if status == "SUCCEEDED":
            logger.info("Query %s completed successfully", query_name)
            return True
        elif status in ["FAILED", "CANCELLED"]:
            reason = response["QueryExecution"]["Status"].get("StateChangeReason", "Unknown")
            logger.error("Query %s failed: %s", query_name, reason)
            return False

        time.sleep(2)

    logger.error("Query %s timed out after %d seconds", query_name, TIMEOUT_SECONDS)
    return False


def _wait_for_queries_parallel(query_ids: Dict[str, str]) -> Dict[str, bool]:
    """
    Poll multiple queries in parallel until all complete or timeout.

    Args:
        query_ids: Dict of {query_name: query_execution_id}

    Returns:
        Dict of {query_name: success_bool}
    """
    start_time = time.time()
    completed = {}

    while len(completed) < len(query_ids):
        if time.time() - start_time > TIMEOUT_SECONDS:
            logger.error("Parallel query polling timed out after %d seconds", TIMEOUT_SECONDS)
            for name in query_ids.keys():
                if name not in completed:
                    completed[name] = False
            return completed

        for query_name, query_execution_id in query_ids.items():
            if query_name in completed:
                continue

            try:
                response = athena_client.get_query_execution(QueryExecutionId=query_execution_id)
                status = response["QueryExecution"]["Status"]["State"]

                if status == "SUCCEEDED":
                    logger.info("Query %s completed successfully", query_name)
                    completed[query_name] = True
                elif status in ["FAILED", "CANCELLED"]:
                    reason = response["QueryExecution"]["Status"].get("StateChangeReason", "Unknown")
                    logger.error("Query %s failed: %s", query_name, reason)
                    completed[query_name] = False
            except Exception as e:
                logger.error("Error checking status for query %s: %s", query_name, str(e))
                completed[query_name] = False

        if len(completed) < len(query_ids):
            time.sleep(2)

    return completed


def _fetch_query_results(query_execution_id: str, query_name: str) -> List[Dict[str, Any]]:
    """
    Fetch results from an Athena query execution.

    Returns list of dicts (rows parsed as dicts with column headers as keys).
    """
    logger.info("Fetching results for query: %s", query_name)
    try:
        response = athena_client.get_query_results(QueryExecutionId=query_execution_id)
    except Exception as e:
        logger.error("Error fetching results for query %s: %s", query_name, str(e))
        return []

    if "ResultSet" not in response or "Rows" not in response["ResultSet"]:
        logger.warning("No results found for query %s", query_name)
        return []

    rows = response["ResultSet"]["Rows"]
    if len(rows) < 1:
        logger.warning("Query %s returned no data rows", query_name)
        return []

    # Parse header row and data rows
    header_row = rows[0]
    headers = [col.get("VarCharValue", "") for col in header_row.get("Data", [])]

    data_rows = []
    for row in rows[1:]:
        values = [col.get("VarCharValue", "") for col in row.get("Data", [])]
        data_dict = dict(zip(headers, values))
        data_rows.append(data_dict)

    logger.info("Query %s returned %d data rows", query_name, len(data_rows))
    return data_rows


def handler(event: Any, context: Any) -> Dict[str, Any]:
    """
    AWS Lambda entry point for aggregation pipeline.

    Triggered by S3 event notification on bronze/tickets Parquet files.
    Orchestrates MERGE INTO + 7 parallel aggregation queries, fetches results,
    and writes combined JSON to gold/dashboard_data.json.
    """
    try:
        logger.info("Aggregation pipeline started")

        # ===== STEP 1: MERGE INTO silver_tickets =====
        # Note: The USING subquery includes ROW_NUMBER() deduplication to handle
        # cases where bronze contains multiple rows for the same ticket_id (e.g.,
        # from Debezium re-snapshots). Keeps only the row with highest _source_ts_ms.
        merge_query = f"""
        MERGE INTO {ATHENA_DATABASE}.silver_tickets AS target
        USING (
            SELECT
                ticket_id,
                customer_id,
                customer_name,
                customer_email,
                customer_country,
                agent_id,
                agent_name,
                ticket_subject,
                ticket_description,
                issue_category,
                priority_level,
                ticket_channel,
                status,
                submission_date,
                resolution_time_hours,
                resolved_at,
                created_at,
                updated_at,
                source_ts_ms
            FROM (
                SELECT
                    ticket_id,
                    customer_id,
                    customer_name,
                    customer_email,
                    customer_country,
                    agent_id,
                    agent_name,
                    ticket_subject,
                    ticket_description,
                    issue_category,
                    priority_level,
                    ticket_channel,
                    status,
                    from_iso8601_timestamp(submission_date) AS submission_date,
                    resolution_time_hours,
                    from_iso8601_timestamp(resolved_at) AS resolved_at,
                    from_iso8601_timestamp(created_at) AS created_at,
                    from_iso8601_timestamp(updated_at) AS updated_at,
                    CAST(_source_ts_ms AS BIGINT) AS source_ts_ms,
                    ROW_NUMBER() OVER (
                        PARTITION BY ticket_id
                        ORDER BY CAST(_source_ts_ms AS BIGINT) DESC
                    ) AS rn
                FROM {ATHENA_DATABASE}.bronze_tickets
            )
            WHERE rn = 1
        ) AS source
        ON target.ticket_id = source.ticket_id
        WHEN MATCHED AND source.source_ts_ms > target.source_ts_ms THEN
            UPDATE SET
                customer_id = source.customer_id,
                customer_name = source.customer_name,
                customer_email = source.customer_email,
                customer_country = source.customer_country,
                agent_id = source.agent_id,
                agent_name = source.agent_name,
                ticket_subject = source.ticket_subject,
                ticket_description = source.ticket_description,
                issue_category = source.issue_category,
                priority_level = source.priority_level,
                ticket_channel = source.ticket_channel,
                status = source.status,
                submission_date = source.submission_date,
                resolution_time_hours = source.resolution_time_hours,
                resolved_at = source.resolved_at,
                created_at = source.created_at,
                updated_at = source.updated_at,
                source_ts_ms = source.source_ts_ms
        WHEN NOT MATCHED THEN
            INSERT (
                ticket_id,
                customer_id,
                customer_name,
                customer_email,
                customer_country,
                agent_id,
                agent_name,
                ticket_subject,
                ticket_description,
                issue_category,
                priority_level,
                ticket_channel,
                status,
                submission_date,
                resolution_time_hours,
                resolved_at,
                created_at,
                updated_at,
                source_ts_ms
            )
            VALUES (
                source.ticket_id,
                source.customer_id,
                source.customer_name,
                source.customer_email,
                source.customer_country,
                source.agent_id,
                source.agent_name,
                source.ticket_subject,
                source.ticket_description,
                source.issue_category,
                source.priority_level,
                source.ticket_channel,
                source.status,
                source.submission_date,
                source.resolution_time_hours,
                source.resolved_at,
                source.created_at,
                source.updated_at,
                source.source_ts_ms
            )
        """

        merge_qid = _execute_query(merge_query, "MERGE_INTO")
        if not _wait_for_query(merge_qid, "MERGE_INTO"):
            return {
                "statusCode": 500,
                "error": "MERGE INTO query failed",
            }

        logger.info("MERGE INTO completed successfully")

        # ===== STEP 2: Submit all 7 aggregation queries in parallel =====
        queries = {
            "kpis": f"""
            SELECT
                COUNT(*) AS total_tickets,
                SUM(CASE WHEN status NOT IN ('Resolved', 'Closed') THEN 1 ELSE 0 END) AS open_tickets,
                ROUND(AVG(CASE WHEN status IN ('Resolved', 'Closed') THEN resolution_time_hours END), 2) AS avg_resolution_time_hours,
                SUM(CASE WHEN priority_level = 'Critical' AND status NOT IN ('Resolved', 'Closed') THEN 1 ELSE 0 END) AS critical_unresolved
            FROM {ATHENA_DATABASE}.silver_tickets
            """,
            "status_breakdown": f"""
            SELECT status, COUNT(*) AS count
            FROM {ATHENA_DATABASE}.silver_tickets
            GROUP BY status
            ORDER BY count DESC
            """,
            "category_breakdown": f"""
            SELECT
                issue_category,
                COUNT(*) AS count,
                ROUND(AVG(CASE WHEN status IN ('Resolved', 'Closed') THEN resolution_time_hours END), 2) AS avg_resolution_time_hours
            FROM {ATHENA_DATABASE}.silver_tickets
            GROUP BY issue_category
            ORDER BY count DESC
            """,
            "channel_breakdown": f"""
            SELECT ticket_channel, COUNT(*) AS count
            FROM {ATHENA_DATABASE}.silver_tickets
            GROUP BY ticket_channel
            ORDER BY count DESC
            """,
            "country_breakdown": f"""
            SELECT customer_country, COUNT(*) AS count
            FROM {ATHENA_DATABASE}.silver_tickets
            GROUP BY customer_country
            ORDER BY count DESC
            LIMIT 20
            """,
            "priority_queue": f"""
            SELECT
                ticket_id,
                customer_name,
                customer_email,
                customer_country,
                issue_category,
                priority_level,
                agent_name,
                submission_date
            FROM {ATHENA_DATABASE}.silver_tickets
            WHERE priority_level IN ('High', 'Critical')
                AND status NOT IN ('Resolved', 'Closed')
            ORDER BY submission_date ASC
            LIMIT 50
            """,
            "recent_tickets": f"""
            SELECT
                ticket_id,
                customer_name,
                customer_country,
                issue_category,
                priority_level,
                status,
                submission_date
            FROM {ATHENA_DATABASE}.silver_tickets
            ORDER BY submission_date DESC
            LIMIT 20
            """,
        }

        query_ids = {}
        for query_name, query_sql in queries.items():
            qid = _execute_query(query_sql, query_name)
            query_ids[query_name] = qid

        logger.info("All 7 aggregation queries submitted")

        # ===== STEP 3: Poll all queries in parallel =====
        query_status = _wait_for_queries_parallel(query_ids)
        failed_queries = [name for name, success in query_status.items() if not success]
        if failed_queries:
            return {
                "statusCode": 500,
                "error": f"Aggregation queries failed: {failed_queries}",
            }

        logger.info("All 7 aggregation queries completed successfully")

        # ===== STEP 4: Fetch results from all queries =====
        results = {}
        for query_name, query_execution_id in query_ids.items():
            rows = _fetch_query_results(query_execution_id, query_name)
            results[query_name] = rows

        # ===== STEP 5: Transform results into dashboard format =====
        dashboard_data = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "kpis": results["kpis"][0] if results["kpis"] else {},
            "status_breakdown": results["status_breakdown"],
            "category_breakdown": results["category_breakdown"],
            "channel_breakdown": results["channel_breakdown"],
            "country_breakdown": results["country_breakdown"],
            "priority_queue": results["priority_queue"],
            "recent_tickets": results["recent_tickets"],
        }

        # ===== STEP 6: Write combined JSON to gold bucket =====
        gold_key = f"{GOLD_PREFIX.strip('/')}/dashboard_data.json"
        s3_client.put_object(
            Bucket=GOLD_BUCKET,
            Key=gold_key,
            Body=json.dumps(dashboard_data, indent=2, default=str),
            ContentType="application/json",
        )
        logger.info("Dashboard data written to s3://%s/%s", GOLD_BUCKET, gold_key)

        return {
            "statusCode": 200,
            "message": "Aggregation pipeline completed successfully",
            "gold_location": f"s3://{GOLD_BUCKET}/{gold_key}",
            "metrics": {
                "total_tickets": int(dashboard_data["kpis"].get("total_tickets", 0)),
                "open_tickets": int(dashboard_data["kpis"].get("open_tickets", 0)),
                "recent_tickets_count": len(dashboard_data["recent_tickets"]),
                "priority_queue_count": len(dashboard_data["priority_queue"]),
            },
        }

    except Exception as exc:
        logger.exception("Error during aggregation pipeline")
        return {
            "statusCode": 500,
            "error": str(exc),
        }
