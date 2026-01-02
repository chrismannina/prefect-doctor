"""Core data models for Prefect Doctor."""

from datetime import datetime
from enum import Enum

from pydantic import BaseModel, Field


class FlowRunState(str, Enum):
    """Prefect flow run states that indicate failure."""

    FAILED = "FAILED"
    CRASHED = "CRASHED"
    CANCELLED = "CANCELLED"
    TIMED_OUT = "TIMED_OUT"


class TaskRunState(str, Enum):
    """Prefect task run states."""

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CRASHED = "CRASHED"
    CANCELLED = "CANCELLED"


class FlowRunData(BaseModel):
    """Data about a Prefect flow run."""

    id: str = Field(description="Unique flow run identifier")
    name: str = Field(description="Flow run name")
    flow_name: str = Field(description="Name of the flow")
    deployment_name: str | None = Field(
        default=None, description="Name of the deployment (if any)"
    )
    deployment_id: str | None = Field(
        default=None, description="Deployment ID (if any)"
    )
    state: str = Field(description="Current state of the flow run")
    state_message: str | None = Field(
        default=None, description="Message associated with the state"
    )
    start_time: datetime | None = Field(
        default=None, description="When the flow run started"
    )
    end_time: datetime | None = Field(
        default=None, description="When the flow run ended"
    )
    total_run_time: float | None = Field(
        default=None, description="Total run time in seconds"
    )
    parameters: dict | None = Field(
        default=None, description="Parameters passed to the flow"
    )
    tags: list[str] = Field(default_factory=list, description="Tags on the flow run")


class LogEntry(BaseModel):
    """A single log entry from a flow run."""

    timestamp: datetime = Field(description="When the log was created")
    level: str = Field(description="Log level (INFO, WARNING, ERROR, etc.)")
    message: str = Field(description="Log message content")
    task_run_name: str | None = Field(
        default=None, description="Task run that generated this log (if any)"
    )


class TaskRunData(BaseModel):
    """Data about a Prefect task run."""

    id: str = Field(description="Unique task run identifier")
    name: str = Field(description="Task run name")
    task_name: str | None = Field(default=None, description="Name of the task")
    state: str = Field(description="Current state of the task run")
    state_message: str | None = Field(
        default=None, description="Message associated with the state"
    )
    start_time: datetime | None = Field(
        default=None, description="When the task run started"
    )
    end_time: datetime | None = Field(
        default=None, description="When the task run ended"
    )
    total_run_time: float | None = Field(
        default=None, description="Total run time in seconds"
    )
    tags: list[str] = Field(default_factory=list, description="Tags on the task run")


class AnalysisContext(BaseModel):
    """Complete context for LLM analysis of a flow run failure."""

    flow_run: FlowRunData = Field(description="The failed flow run data")
    logs: list[LogEntry] = Field(
        default_factory=list, description="Log entries from the flow run"
    )
    task_runs: list[TaskRunData] = Field(
        default_factory=list, description="Task runs within the flow run"
    )
    source_code: str | None = Field(
        default=None, description="Source code of the flow (if available)"
    )
    recent_successful_run: FlowRunData | None = Field(
        default=None,
        description="Most recent successful run of the same deployment (for comparison)",
    )

    @property
    def failed_task_runs(self) -> list[TaskRunData]:
        """Get only the failed or crashed task runs."""
        return [
            task
            for task in self.task_runs
            if task.state in (TaskRunState.FAILED.value, TaskRunState.CRASHED.value)
        ]

    @property
    def error_logs(self) -> list[LogEntry]:
        """Get only ERROR level logs."""
        return [log for log in self.logs if log.level.upper() == "ERROR"]

    @property
    def warning_and_error_logs(self) -> list[LogEntry]:
        """Get WARNING and ERROR level logs."""
        return [log for log in self.logs if log.level.upper() in ("WARNING", "ERROR")]
