"""Tests for core data models."""

from datetime import datetime, timezone

import pytest

from prefect_doctor.core.models import (
    AnalysisContext,
    FlowRunData,
    FlowRunState,
    LogEntry,
    TaskRunData,
)
from prefect_doctor.llm.response_models import (
    AnalysisResult,
    ErrorCategory,
    Remediation,
    RootCause,
    Severity,
)


class TestFlowRunData:
    """Tests for FlowRunData model."""

    def test_create_flow_run_data(self, sample_flow_run_data):
        """Test creating a FlowRunData instance."""
        data = FlowRunData(**sample_flow_run_data)

        assert data.id == "abc-123-def-456"
        assert data.name == "etl-pipeline-run-1"
        assert data.flow_name == "etl-pipeline"
        assert data.state == "FAILED"
        assert data.total_run_time == 330.0
        assert "production" in data.tags

    def test_flow_run_data_optional_fields(self):
        """Test FlowRunData with minimal fields."""
        data = FlowRunData(
            id="test-id",
            name="test-run",
            flow_name="test-flow",
            state="FAILED",
        )

        assert data.deployment_name is None
        assert data.state_message is None
        assert data.parameters is None
        assert data.tags == []


class TestLogEntry:
    """Tests for LogEntry model."""

    def test_create_log_entry(self):
        """Test creating a LogEntry instance."""
        entry = LogEntry(
            timestamp=datetime.now(timezone.utc),
            level="ERROR",
            message="Something went wrong",
            task_run_name="my-task",
        )

        assert entry.level == "ERROR"
        assert entry.message == "Something went wrong"
        assert entry.task_run_name == "my-task"


class TestTaskRunData:
    """Tests for TaskRunData model."""

    def test_create_task_run_data(self, sample_task_runs):
        """Test creating TaskRunData instances."""
        for task_data in sample_task_runs:
            task = TaskRunData(**task_data)
            assert task.id is not None
            assert task.name is not None


class TestAnalysisContext:
    """Tests for AnalysisContext model."""

    def test_create_analysis_context(
        self, sample_flow_run_data, sample_log_entries, sample_task_runs
    ):
        """Test creating an AnalysisContext instance."""
        flow_run = FlowRunData(**sample_flow_run_data)
        logs = [LogEntry(**entry) for entry in sample_log_entries]
        task_runs = [TaskRunData(**task) for task in sample_task_runs]

        context = AnalysisContext(
            flow_run=flow_run,
            logs=logs,
            task_runs=task_runs,
        )

        assert context.flow_run.id == "abc-123-def-456"
        assert len(context.logs) == 5
        assert len(context.task_runs) == 3

    def test_failed_task_runs_property(
        self, sample_flow_run_data, sample_task_runs
    ):
        """Test the failed_task_runs property."""
        flow_run = FlowRunData(**sample_flow_run_data)
        task_runs = [TaskRunData(**task) for task in sample_task_runs]

        context = AnalysisContext(
            flow_run=flow_run,
            logs=[],
            task_runs=task_runs,
        )

        failed = context.failed_task_runs
        assert len(failed) == 1
        assert failed[0].name == "process-users"

    def test_error_logs_property(self, sample_flow_run_data, sample_log_entries):
        """Test the error_logs property."""
        flow_run = FlowRunData(**sample_flow_run_data)
        logs = [LogEntry(**entry) for entry in sample_log_entries]

        context = AnalysisContext(
            flow_run=flow_run,
            logs=logs,
            task_runs=[],
        )

        error_logs = context.error_logs
        assert len(error_logs) == 2
        assert all(log.level == "ERROR" for log in error_logs)


class TestAnalysisResult:
    """Tests for AnalysisResult model."""

    def test_create_analysis_result(self):
        """Test creating an AnalysisResult instance."""
        result = AnalysisResult(
            error_category=ErrorCategory.DATA,
            severity=Severity.HIGH,
            root_cause=RootCause(
                summary="Missing required field",
                detailed_explanation="The user_id field was missing from the input data.",
                evidence=["KeyError: 'user_id'"],
            ),
            affected_components=["data-processor", "user-loader"],
            remediations=[
                Remediation(
                    action="Add data validation",
                    priority=1,
                    complexity="easy",
                    code_example="if 'user_id' not in record: continue",
                ),
                Remediation(
                    action="Add error handling",
                    priority=2,
                    complexity="medium",
                ),
            ],
            prevention_suggestions=["Add schema validation"],
            similar_issues_keywords=["KeyError", "missing field"],
            confidence_score=0.85,
        )

        assert result.error_category == ErrorCategory.DATA
        assert result.severity == Severity.HIGH
        assert result.confidence_score == 0.85
        assert len(result.remediations) == 2

    def test_primary_remediation_property(self):
        """Test the primary_remediation property."""
        result = AnalysisResult(
            error_category=ErrorCategory.CODE,
            severity=Severity.MEDIUM,
            root_cause=RootCause(
                summary="Test",
                detailed_explanation="Test explanation",
            ),
            remediations=[
                Remediation(action="Low priority", priority=3, complexity="hard"),
                Remediation(action="High priority", priority=1, complexity="easy"),
                Remediation(action="Medium priority", priority=2, complexity="medium"),
            ],
            confidence_score=0.7,
        )

        primary = result.primary_remediation
        assert primary is not None
        assert primary.priority == 1
        assert primary.action == "High priority"

    def test_easy_remediations_property(self):
        """Test the easy_remediations property."""
        result = AnalysisResult(
            error_category=ErrorCategory.CODE,
            severity=Severity.LOW,
            root_cause=RootCause(
                summary="Test",
                detailed_explanation="Test explanation",
            ),
            remediations=[
                Remediation(action="Easy fix 1", priority=1, complexity="easy"),
                Remediation(action="Hard fix", priority=2, complexity="hard"),
                Remediation(action="Easy fix 2", priority=3, complexity="easy"),
            ],
            confidence_score=0.9,
        )

        easy = result.easy_remediations
        assert len(easy) == 2
        assert all(r.complexity == "easy" for r in easy)
