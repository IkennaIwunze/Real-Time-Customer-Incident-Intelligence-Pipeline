"""
Database setup utilities for the simulation Lambda.

Responsibilities:
- Create the three raw tables (customers, agents, tickets) if they don't exist.
- Upsert the static seed catalogs for customers and agents.
- Retrieve the current max ticket sequence so the generator can continue
  from where it left off across invocations.
"""

import logging

import mysql.connector

from config import AGENTS, CUSTOMERS, DB_CONFIG, MYSQL_SSL_CA

logger = logging.getLogger(__name__)



_DDL_TICKETS = """
CREATE TABLE IF NOT EXISTS tickets (
    ticket_id             VARCHAR(32)  NOT NULL PRIMARY KEY,
    customer_id           VARCHAR(32)  NOT NULL,
    customer_name         VARCHAR(100) NOT NULL,
    customer_email        VARCHAR(255)  NOT NULL,
    customer_country      VARCHAR(100)  NOT NULL,
    agent_id              VARCHAR(32)      NULL,
    agent_name            VARCHAR(100)     NULL,
    ticket_subject        VARCHAR(255) NOT NULL,
    ticket_description    TEXT         NOT NULL,
    issue_category        VARCHAR(50)  NOT NULL,
    priority_level        VARCHAR(20)  NOT NULL,
    ticket_channel        VARCHAR(30)  NOT NULL,
    status                VARCHAR(30)  NOT NULL DEFAULT 'Open',
    submission_date       TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    resolution_time_hours DECIMAL(6,2)     NULL,
    resolved_at           TIMESTAMP(3)     NULL,
    created_at            TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at            TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
                                       ON UPDATE CURRENT_TIMESTAMP(3)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
"""


def get_connection() -> mysql.connector.MySQLConnection:
    """Return an open connection to the Aiven MySQL cluster."""
    kwargs = {**DB_CONFIG}
    if MYSQL_SSL_CA:
        kwargs["ssl_ca"] = MYSQL_SSL_CA
        kwargs["ssl_verify_cert"] = True
    return mysql.connector.connect(**kwargs)


def initialise_schema(conn: mysql.connector.MySQLConnection) -> None:
    """Create the three raw tables if they do not already exist."""
    cursor = conn.cursor()
    try:
        cursor.execute(_DDL_TICKETS)
        conn.commit()
        logger.info("Schema initialised.")
    finally:
        cursor.close()


def get_next_ticket_sequence(conn: mysql.connector.MySQLConnection) -> int:
    """
    Return the next integer to use when building a TKT- ticket_id.

    Reads the highest existing numeric suffix so the generator continues
    from where it left off across Lambda invocations.
    Returns 100000 if the tickets table is empty.
    """
    cursor = conn.cursor()
    try:
        cursor.execute(
            "SELECT MAX(CAST(SUBSTRING(ticket_id, 5) AS UNSIGNED)) FROM tickets"
        )
        row = cursor.fetchone()
        current_max = row[0] if row and row[0] is not None else 99999
        return current_max + 1
    finally:
        cursor.close()
