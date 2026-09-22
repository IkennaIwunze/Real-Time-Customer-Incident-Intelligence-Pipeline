"""
Lambda handler for ticket simulation.

This Lambda function:
1. Initialises the raw MySQL schema and seeds customers/agents on first run.
2. Generates a batch of realistic ticket records.
3. Inserts them into the tickets table.
4. Returns the count of tickets created.

Environment variables required:
- MYSQL_HOST
- MYSQL_PORT
- MYSQL_USER
- MYSQL_PASSWORD
- MYSQL_DATABASE
- MYSQL_SSL_CA (path to Aiven CA certificate)
- BATCH_SIZE (optional, defaults to 10)
"""

import logging
import random
from datetime import datetime, timedelta
from decimal import Decimal

from config import (
    BATCH_SIZE,
    ISSUE_CATEGORIES,
    PRIORITY_LEVELS,
    TICKET_CHANNELS,
    TICKET_STATUSES_RESOLVED,
    TICKET_STATUSES_UNRESOLVED,
    TICKET_TEMPLATES,
)
from db_setup import get_connection, get_next_ticket_sequence, initialise_schema, seed_catalogs

logger = logging.getLogger()
logger.setLevel(logging.INFO)


def generate_ticket_batch(start_seq: int, batch_size: int, customer_ids: list, agent_ids: list) -> list:
    """
    Generate a batch of realistic ticket rows.

    Returns a list of tuples suitable for executemany INSERT.
    """
    tickets = []
    now = datetime.utcnow()

    for i in range(batch_size):
        ticket_id = f"TKT-{start_seq + i:08d}"
        customer_id = random.choice(customer_ids)

        # 20% chance the ticket is unassigned (agent_id = None)
        agent_id = None if random.random() < 0.2 else random.choice(agent_ids)

        # Pick a category and a random template from that category
        category = random.choice(ISSUE_CATEGORIES)
        templates = TICKET_TEMPLATES[category]
        subject, description = random.choice(templates)

        priority = random.choice(PRIORITY_LEVELS)
        channel = random.choice(TICKET_CHANNELS)

        # Unassigned tickets must remain unresolved
        if agent_id is None:
            is_resolved = False
        else:
            is_resolved = random.random() < 0.6

        if is_resolved:
            status = random.choice(TICKET_STATUSES_RESOLVED)
            # Submission date in the past 30 days
            submission_date = now - timedelta(days=random.randint(1, 30))
            # Resolution time between 0.5 and 120 hours
            resolution_time_hours = Decimal(random.uniform(0.5, 120.0)).quantize(Decimal("0.01"))
            resolved_at = submission_date + timedelta(hours=float(resolution_time_hours))
        else:
            status = random.choice(TICKET_STATUSES_UNRESOLVED)
            # Recent submission (last 7 days)
            submission_date = now - timedelta(days=random.randint(0, 7))
            resolution_time_hours = None
            resolved_at = None

        tickets.append((
            ticket_id,
            customer_id,
            agent_id,
            subject,
            description,
            category,
            priority,
            channel,
            status,
            submission_date,
            resolution_time_hours,
            resolved_at,
        ))

    return tickets


def handler(event, context):
    """
    AWS Lambda entry point.

    event: dict (not used currently; can be extended to control batch size, etc.)
    context: LambdaContext
    """
    conn = None
    try:
        conn = get_connection()
        logger.info("Connected to MySQL.")

        # Ensure schema and seed data exist
        initialise_schema(conn)
        seed_catalogs(conn)

        # Fetch customer and agent IDs
        cursor = conn.cursor()
        cursor.execute("SELECT customer_id FROM customers")
        customer_ids = [row[0] for row in cursor.fetchall()]
        cursor.execute("SELECT agent_id FROM agents")
        agent_ids = [row[0] for row in cursor.fetchall()]
        cursor.close()

        if not customer_ids or not agent_ids:
            raise RuntimeError("Customers or agents catalog is empty. Cannot generate tickets.")

        # Determine the next ticket sequence number
        next_seq = get_next_ticket_sequence(conn)
        logger.info("Next ticket sequence starts at: %d", next_seq)

        # Generate and insert tickets
        tickets = generate_ticket_batch(next_seq, BATCH_SIZE, customer_ids, agent_ids)
        cursor = conn.cursor()
        cursor.executemany(
            """
            INSERT INTO tickets (
                ticket_id, customer_id, agent_id, ticket_subject, ticket_description,
                issue_category, priority_level, ticket_channel, status, submission_date,
                resolution_time_hours, resolved_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            tickets,
        )
        conn.commit()
        cursor.close()

        logger.info("Inserted %d tickets (TKT-%08d to TKT-%08d).",
                    len(tickets), next_seq, next_seq + len(tickets) - 1)

        return {
            "statusCode": 200,
            "body": {
                "message": f"Successfully generated {len(tickets)} tickets.",
                "start_ticket_id": f"TKT-{next_seq:08d}",
                "end_ticket_id": f"TKT-{next_seq + len(tickets) - 1:08d}",
            }
        }

    except Exception as e:
        logger.exception("Error during ticket generation.")
        return {
            "statusCode": 500,
            "body": {"error": str(e)}
        }

    finally:
        if conn and conn.is_connected():
            conn.close()
            logger.info("MySQL connection closed.")
