"""Tests for LLM prompt generation."""

from datetime import datetime, timezone

import pytest

from prefect_doctor.core.models import (
    AnalysisContext,
    FlowRunData,
    LogEntry,
    TaskRunData,
)
from prefect_doctor.llm.prompts import (
    SYSTEM_PROMPT,
    get_analysis_prompt_template,
    render_analysis_prompt,
)


class TestPrompts:
    """Tests for prompt templates."""

    def test_system_prompt_not_empty(self):
        """Test that system prompt is defined."""
        assert SYSTEM_PROMPT
        assert len(SYSTEM_PROMPT) > 100
        assert "Prefect Doctor" in SYSTEM_PROMPT

    def test_system_prompt_contains_categories(self):
        """Test that system prompt contains error categories."""
        categories = [
            "infrastructure",
            "data",
            "code",
            "configuration",
            "dependency",
            "timeout",
            "permission",
            "network",
        ]
        for category in categories:
            assert category in SYSTEM_PROMPT.lower()

    def test_get_analysis_prompt_template(self):
        """Test getting the Jinja2 template."""
        template = get_analysis_prompt_template()
        assert template is not None

    def test_render_analysis_prompt_basic(self):
        """Test rendering a basic analysis prompt."""
        flow_run = FlowRunData(
            id="test-id",
            name="test-run",
            flow_name="test-flow",
            state="FAILED",
            state_message="Something went wrong",
            start_time=datetime(2024, 1, 15, 10, 0, 0, tzinfo=timezone.utc),
            end_time=datetime(2024, 1, 15, 10, 5, 0, tzinfo=timezone.utc),
            total_run_time=300.0,
            tags=["test"],
        )

        logs = [
            LogEntry(
                timestamp=datetime(2024, 1, 15, 10, 4, 0, tzinfo=timezone.utc),
                level="ERROR",
                message="Test error message",
            )
        ]

        task_runs = [
            TaskRunData(
                id="task-1",
                name="failing-task",
                state="FAILED",
                state_message="Task failed",
            )
        ]

        prompt = render_analysis_prompt(
            flow_run=flow_run,
            task_runs=task_runs,
            logs=logs,
        )

        # Check that key information is included
        assert "test-flow" in prompt
        assert "test-run" in prompt
        assert "FAILED" in prompt
        assert "Something went wrong" in prompt
        assert "Test error message" in prompt
        assert "failing-task" in prompt

    def test_render_analysis_prompt_with_source_code(self):
        """Test rendering prompt with source code."""
        flow_run = FlowRunData(
            id="test-id",
            name="test-run",
            flow_name="test-flow",
            state="FAILED",
        )

        source_code = """
@flow
def test_flow():
    return process_data()
"""

        prompt = render_analysis_prompt(
            flow_run=flow_run,
            task_runs=[],
            logs=[],
            source_code=source_code,
        )

        assert "Source Code Context" in prompt
        assert "@flow" in prompt
        assert "process_data" in prompt

    def test_render_analysis_prompt_with_successful_run(self):
        """Test rendering prompt with recent successful run."""
        flow_run = FlowRunData(
            id="test-id",
            name="test-run",
            flow_name="test-flow",
            state="FAILED",
        )

        successful_run = FlowRunData(
            id="success-id",
            name="successful-run",
            flow_name="test-flow",
            state="COMPLETED",
            end_time=datetime(2024, 1, 14, 10, 0, 0, tzinfo=timezone.utc),
            total_run_time=250.0,
        )

        prompt = render_analysis_prompt(
            flow_run=flow_run,
            task_runs=[],
            logs=[],
            recent_successful_run=successful_run,
        )

        assert "Recent Successful Run" in prompt
        assert "successful-run" in prompt
        assert "completed successfully" in prompt.lower()
