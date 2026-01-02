"""Pytest configuration and shared fixtures."""

import pytest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock


@pytest.fixture
def sample_flow_run_data() -> dict:
    """Sample flow run data for testing."""
    return {
        "id": "abc-123-def-456",
        "name": "etl-pipeline-run-1",
        "flow_name": "etl-pipeline",
        "deployment_name": "production-etl",
        "state": "FAILED",
        "state_message": "Task run encountered an exception: KeyError: 'user_id'",
        "start_time": datetime(2024, 1, 15, 10, 0, 0, tzinfo=timezone.utc),
        "end_time": datetime(2024, 1, 15, 10, 5, 30, tzinfo=timezone.utc),
        "total_run_time": 330.0,
        "parameters": {"batch_size": 1000, "source": "postgres"},
        "tags": ["production", "etl", "critical"],
    }


@pytest.fixture
def sample_log_entries() -> list[dict]:
    """Sample log entries for testing."""
    return [
        {
            "timestamp": datetime(2024, 1, 15, 10, 0, 0, tzinfo=timezone.utc),
            "level": "INFO",
            "message": "Starting ETL pipeline",
            "task_run_name": None,
        },
        {
            "timestamp": datetime(2024, 1, 15, 10, 2, 0, tzinfo=timezone.utc),
            "level": "INFO",
            "message": "Fetching data from source",
            "task_run_name": "fetch-data",
        },
        {
            "timestamp": datetime(2024, 1, 15, 10, 4, 0, tzinfo=timezone.utc),
            "level": "WARNING",
            "message": "Some records missing expected fields",
            "task_run_name": "validate-data",
        },
        {
            "timestamp": datetime(2024, 1, 15, 10, 5, 25, tzinfo=timezone.utc),
            "level": "ERROR",
            "message": "KeyError: 'user_id' - Record at index 42 missing required field",
            "task_run_name": "process-users",
        },
        {
            "timestamp": datetime(2024, 1, 15, 10, 5, 30, tzinfo=timezone.utc),
            "level": "ERROR",
            "message": "Flow run failed with exception",
            "task_run_name": None,
        },
    ]


@pytest.fixture
def sample_task_runs() -> list[dict]:
    """Sample task run data for testing."""
    return [
        {
            "id": "task-1",
            "name": "fetch-data",
            "state": "COMPLETED",
            "state_message": None,
            "tags": ["io"],
        },
        {
            "id": "task-2",
            "name": "validate-data",
            "state": "COMPLETED",
            "state_message": None,
            "tags": ["validation"],
        },
        {
            "id": "task-3",
            "name": "process-users",
            "state": "FAILED",
            "state_message": "KeyError: 'user_id'",
            "tags": ["processing"],
        },
    ]


@pytest.fixture
def mock_prefect_client() -> AsyncMock:
    """Mock Prefect client for testing."""
    client = AsyncMock()
    client.read_flow_run = AsyncMock()
    client.read_logs = AsyncMock()
    client.read_task_runs = AsyncMock()
    client.read_flow_runs = AsyncMock()
    return client


@pytest.fixture
def mock_llm_provider() -> AsyncMock:
    """Mock LLM provider for testing."""
    provider = AsyncMock()
    provider.analyze = AsyncMock()
    provider.health_check = AsyncMock(return_value=True)
    return provider


@pytest.fixture
def mock_email_provider() -> AsyncMock:
    """Mock email provider for testing."""
    provider = AsyncMock()
    provider.send_analysis = AsyncMock(return_value=True)
    return provider
