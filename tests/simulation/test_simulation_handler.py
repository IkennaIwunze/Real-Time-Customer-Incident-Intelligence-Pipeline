"""
Tests for the simulation Lambda handler.

These are unit tests that verify the handler logic without requiring actual
AWS services. External dependencies (MySQL) are mocked.
"""
import os
import sys
from datetime import datetime
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pytest

# Add lambdas directory to path for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "lambdas", "simulation"))

# Mock MySQL connector before importing handler
mock_mysql = MagicMock()
mock_connector = MagicMock()
mock_cursor = MagicMock()

mock_cursor.execute = MagicMock()
mock_cursor.executemany = MagicMock()
mock_cursor.fetchall = MagicMock(return_value=[])
mock_cursor.fetchone = MagicMock(return_value=(1000,))

mock_connector.cursor = MagicMock(return_value=mock_cursor)
mock_connector.commit = MagicMock()
mock_connector.is_connected = MagicMock(return_value=True)
mock_connector.close = MagicMock()

mock_mysql.connector.connect = MagicMock(return_value=mock_connector)
mock_mysql.connector.Error = Exception

sys.modules["mysql"] = mock_mysql
sys.modules["mysql.connector"] = mock_mysql.connector


from handler import generate_ticket_batch


class TestGenerateTicketBatch:
    """Tests for the generate_ticket_batch function."""

    def test_generates_correct_number_of_tickets(self):
        """Batch size is respected."""
        tickets = generate_ticket_batch(start_seq=1000, batch_size=5)
        assert len(tickets) == 5

    def test_ticket_id_format(self):
        """Ticket IDs follow TKT-XXXXXXXX format."""
        tickets = generate_ticket_batch(start_seq=1, batch_size=3)
        assert tickets[0][0] == "TKT-00000001"
        assert tickets[1][0] == "TKT-00000002"
        assert tickets[2][0] == "TKT-00000003"

    def test_ticket_has_customer_data(self):
        """Each ticket includes customer_id, customer_name, customer_email, customer_country."""
        tickets = generate_ticket_batch(start_seq=1, batch_size=1)
        ticket = tickets[0]

        # Check customer fields are present and not None
        assert ticket[1] is not None  # customer_id
        assert isinstance(ticket[2], str)  # customer_name
        assert "@" in ticket[3]  # customer_email
        assert len(ticket[4]) > 0  # customer_country

    def test_ticket_has_agent_data(self):
        """Each ticket includes agent_id and agent_name (may be None for unassigned)."""
        tickets = generate_ticket_batch(start_seq=1, batch_size=100)
        # At least some tickets should have agents (80% assigned)
        tickets_with_agents = sum(1 for t in tickets if t[5] is not None)
        assert tickets_with_agents >= 50  # Should be ~80

    def test_ticket_has_subject_and_description(self):
        """Each ticket has subject and description fields."""
        tickets = generate_ticket_batch(start_seq=1, batch_size=1)
        ticket = tickets[0]

        assert len(ticket[7]) > 0  # ticket_subject
        assert len(ticket[8]) > 0  # ticket_description

    def test_ticket_has_category(self):
        """Ticket issue_category is one of the defined categories."""
        tickets = generate_ticket_batch(start_seq=1, batch_size=100)
        valid_categories = {"Billing", "Technical", "Account", "Feature Request", "General Inquiry"}

        for ticket in tickets:
            assert ticket[9] in valid_categories

    def test_ticket_has_priority(self):
        """Ticket priority_level is one of the defined priorities."""
        tickets = generate_ticket_batch(start_seq=1, batch_size=100)
        valid_priorities = {"Low", "Medium", "High", "Critical"}

        for ticket in tickets:
            assert ticket[10] in valid_priorities

    def test_ticket_has_channel(self):
        """Ticket ticket_channel is one of the defined channels."""
        tickets = generate_ticket_batch(start_seq=1, batch_size=100)
        valid_channels = {"Web Portal", "Email", "Live Chat", "Phone", "Mobile App", "API"}

        for ticket in tickets:
            assert ticket[11] in valid_channels

    def test_resolved_tickets_have_resolution_time(self):
        """Resolved tickets have resolution_time_hours and resolved_at set."""
        tickets = generate_ticket_batch(start_seq=1, batch_size=100)
        resolved_tickets = [t for t in tickets if t[12] in ("Resolved", "Closed")]

        for ticket in resolved_tickets:
            assert ticket[14] is not None  # resolution_time_hours
            assert ticket[15] is not None  # resolved_at
            assert isinstance(ticket[14], Decimal)

    def test_unresolved_tickets_have_null_resolution(self):
        """Unresolved tickets have None for resolution_time_hours and resolved_at."""
        tickets = generate_ticket_batch(start_seq=1, batch_size=100)
        unresolved_tickets = [t for t in tickets if t[12] not in ("Resolved", "Closed")]

        for ticket in unresolved_tickets:
            assert ticket[14] is None  # resolution_time_hours
            assert ticket[15] is None  # resolved_at

    def test_status_matches_resolution_state(self):
        """Status field matches resolved/unresolved state."""
        tickets = generate_ticket_batch(start_seq=1, batch_size=100)

        resolved_statuses = {"Resolved", "Closed"}
        unresolved_statuses = {"Open", "In Progress", "Pending Customer"}

        for ticket in tickets:
            status = ticket[12]
            resolution_time = ticket[14]
            resolved_at = ticket[15]

            if status in resolved_statuses:
                assert resolution_time is not None
                assert resolved_at is not None
            elif status in unresolved_statuses:
                assert resolution_time is None
                assert resolved_at is None

    def test_submission_date_in_past(self):
        """Submission dates are in the past."""
        tickets = generate_ticket_batch(start_seq=1, batch_size=10)

        for ticket in tickets:
            submission_date = ticket[13]
            assert submission_date is not None
            assert submission_date <= datetime.utcnow()


@patch("handler.get_connection")
@patch("handler.initialise_schema")
@patch("handler.get_next_ticket_sequence")
def test_handler_success(mock_get_seq, mock_init, mock_get_conn):
    """Test handler returns success response when MySQL operations succeed."""
    # Setup mocks
    mock_conn = MagicMock()
    mock_conn.is_connected = MagicMock(return_value=True)
    mock_conn.close = MagicMock()
    mock_get_conn.return_value = mock_conn
    mock_get_seq.return_value = 1000
    mock_init.return_value = None

    # Mock cursor
    mock_cursor = MagicMock()
    mock_conn.cursor.return_value = mock_cursor

    from handler import handler

    event = {}
    context = MagicMock()
    context.aws_request_id = "test-request-id"

    result = handler(event, context)

    assert result["statusCode"] == 200
    assert "body" in result
    assert "message" in result["body"]
    assert "start_ticket_id" in result["body"]
    assert "end_ticket_id" in result["body"]


def make_connection():
    """A mock MySQL connection that reports itself as open."""
    conn = MagicMock()
    conn.is_connected.return_value = True
    return conn


@patch("handler.get_connection")
def test_handler_raises_when_connection_fails(mock_get_conn):
    """The error is raised so Lambda records a failure instead of reporting success."""
    mock_get_conn.side_effect = Exception("Connection failed")

    from handler import handler

    with pytest.raises(Exception, match="Connection failed"):
        handler({}, MagicMock())


@patch("handler.get_next_ticket_sequence", return_value=1000)
@patch("handler.initialise_schema")
@patch("handler.get_connection")
def test_handler_inserts_tickets_and_commits(mock_get_conn, mock_init, mock_get_seq):
    """The batch is inserted in one executemany call and committed."""
    conn = make_connection()
    mock_get_conn.return_value = conn

    from handler import handler, BATCH_SIZE

    result = handler({}, MagicMock())

    cursor = conn.cursor.return_value
    cursor.executemany.assert_called_once()
    assert len(cursor.executemany.call_args[0][1]) == BATCH_SIZE
    conn.commit.assert_called_once()
    assert result["body"]["start_ticket_id"] == "TKT-00001000"


@patch("handler.get_next_ticket_sequence", return_value=1000)
@patch("handler.initialise_schema")
@patch("handler.get_connection")
def test_handler_closes_connection_on_success(mock_get_conn, mock_init, mock_get_seq):
    """The MySQL connection is closed after a successful run.

    The sequence and schema helpers are patched so the run really succeeds. Without that,
    the mock connection hands back a MagicMock as the next ticket number and the run
    fails part-way, which this test used to hide.
    """
    conn = make_connection()
    mock_get_conn.return_value = conn

    from handler import handler

    result = handler({}, MagicMock())

    assert result["statusCode"] == 200
    conn.close.assert_called_once()


@patch("handler.get_connection")
def test_handler_closes_connection_on_failure(mock_get_conn):
    """The connection is closed even when the run fails, and the error is raised."""
    conn = make_connection()
    mock_get_conn.return_value = conn

    from handler import handler

    with patch("handler.initialise_schema", side_effect=Exception("Test error")):
        with pytest.raises(Exception, match="Test error"):
            handler({}, MagicMock())

    conn.close.assert_called_once()


@patch("handler.get_next_ticket_sequence", return_value=1000)
@patch("handler.initialise_schema")
@patch("handler.get_connection")
def test_handler_does_not_commit_when_insert_fails(mock_get_conn, mock_init, mock_get_seq):
    """A failed insert must not be committed."""
    conn = make_connection()
    conn.cursor.return_value.executemany.side_effect = Exception("Insert failed")
    mock_get_conn.return_value = conn

    from handler import handler

    with pytest.raises(Exception, match="Insert failed"):
        handler({}, MagicMock())

    conn.commit.assert_not_called()
    conn.close.assert_called_once()