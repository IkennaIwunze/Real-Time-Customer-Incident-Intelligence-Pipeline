"""
Pytest configuration for integration tests.

This module sets up fixtures and helpers used across all test components:
- Environment variable defaults (so tests run locally without setup)
- Fake time clock for testing timeouts without affecting logging
- Module import isolation to prevent test file name collisions
"""
import os
import time
from unittest.mock import patch

import pytest


# Fixtures for environment variables (tests can run locally without AWS setup)
@pytest.fixture(autouse=True)
def set_env_defaults():
    """Set default environment variables so tests run without AWS setup."""
    env_defaults = {
        "AWS_DEFAULT_REGION": "us-east-1",
        "ATHENA_DATABASE": "test_db",
        "ATHENA_WORKGROUP": "primary",
        "ATHENA_RESULTS_BUCKET": "test-results-bucket",
        "GOLD_BUCKET": "test-gold-bucket",
        "GOLD_PREFIX": "gold",
        "TIMEOUT_SECONDS": "30",
        "BRONZE_BUCKET": "test-bronze-bucket",
        "BRONZE_PREFIX": "bronze",
        "REDIS_HOST": "localhost",
        "REDIS_PORT": "6379",
        "SCHEMA_REGISTRY_URL": "http://localhost:8081",
        "SCHEMA_REGISTRY_USER": "avnadmin",
        "SCHEMA_REGISTRY_PASSWORD": "test-password",
        "MYSQL_HOST": "localhost",
        "MYSQL_PORT": "3306",
        "MYSQL_USER": "test",
        "MYSQL_PASSWORD": "test",
        "MYSQL_DATABASE": "test",
        "MYSQL_SSL_CA": "/dev/null",
        "BATCH_SIZE": "10",
    }
    for key, value in env_defaults.items():
        os.environ.setdefault(key, value)
    yield
    # Clean up any test-specific env vars after test
    for key in list(os.environ.keys()):
        if key.startswith("TEST_"):
            del os.environ[key]


# Fake clock for timeout testing
class FakeTime:
    """A fake time implementation that advances only on sleep."""

    def __init__(self):
        self._current = 0.0
        self._sleep_calls = []

    def time(self):
        return self._current

    def sleep(self, seconds):
        self._current += seconds
        self._sleep_calls.append(seconds)


@pytest.fixture
def fake_clock():
    """Provide a fake clock for testing timeouts."""
    clock = FakeTime()
    with patch("time.time", clock.time), patch("time.sleep", clock.sleep):
        yield clock


# Module isolation fixture to prevent test file name collisions
@pytest.fixture
def import_handler(request):
    """
    Import the handler module with a unique name to avoid collisions.

    Usage in test file:
        def test_something(import_handler):
            handler = import_handler("aggregation")
            # test handler functions
    """
    def _import_handler(component_name):
        import importlib.util
        import sys

        # Map component names to paths
        path_map = {
            "simulation": "lambdas/simulation/handler.py",
            "ingestion": "lambdas/ingestion/handler.py",
            "aggregation": "lambdas/aggregation/handler.py",
            "serving": "lambdas/serving/handler.py",
        }

        component_path = path_map.get(component_name)
        if not component_path:
            raise ValueError(f"Unknown component: {component_name}")

        full_path = os.path.join(os.path.dirname(__file__), "..", component_path)

        # Create a unique module name
        module_name = f"handler_{component_name}_{request.node.name.replace('[', '_').replace(']', '_')}"

        spec = importlib.util.spec_from_file_location(module_name, full_path)
        module = importlib.util.module_from_spec(spec)
        sys.modules[module_name] = module
        spec.loader.exec_module(module)

        return module

    return _import_handler
