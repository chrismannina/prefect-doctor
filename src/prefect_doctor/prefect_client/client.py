"""Prefect API client wrapper for Prefect Doctor."""

from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

from prefect.client.orchestration import get_client
from prefect.client.schemas.filters import (
    FlowRunFilter,
    FlowRunFilterState,
    FlowRunFilterStateName,
    LogFilter,
    LogFilterFlowRunId,
    TaskRunFilter,
    TaskRunFilterFlowRunId,
)
from prefect.client.schemas.objects import FlowRun, Log, TaskRun
from prefect.client.schemas.sorting import FlowRunSort

from prefect_doctor.config.logging import get_logger
from prefect_doctor.core.exceptions import FlowRunNotFoundError, PrefectConnectionError
from prefect_doctor.core.models import (
    FlowRunData,
    FlowRunState,
    LogEntry,
    TaskRunData,
)

logger = get_logger(__name__)


class DoctorPrefectClient:
    """Wrapper around the Prefect client for fetching flow run data."""

    FAILURE_STATES = [
        FlowRunState.FAILED.value,
        FlowRunState.CRASHED.value,
        FlowRunState.CANCELLED.value,
        FlowRunState.TIMED_OUT.value,
    ]

    def __init__(
        self,
        api_url: str | None = None,
        api_key: str | None = None,
    ):
        """Initialize the Prefect client.

        Args:
            api_url: Prefect API URL. If not provided, uses PREFECT_API_URL env var.
            api_key: Prefect API key (for Cloud). If not provided, uses PREFECT_API_KEY env var.
        """
        self.api_url = api_url
        self.api_key = api_key

    async def _get_client(self):
        """Get an async Prefect client."""
        return get_client(api_url=self.api_url, api_key=self.api_key)

    def _flow_run_to_data(self, flow_run: FlowRun, flow_name: str | None = None, deployment_name: str | None = None) -> FlowRunData:
        """Convert a Prefect FlowRun to our FlowRunData model."""
        total_run_time = None
        if flow_run.start_time and flow_run.end_time:
            total_run_time = (flow_run.end_time - flow_run.start_time).total_seconds()

        return FlowRunData(
            id=str(flow_run.id),
            name=flow_run.name or "unnamed",
            flow_name=flow_name or "unknown",
            deployment_name=deployment_name,
            deployment_id=str(flow_run.deployment_id) if flow_run.deployment_id else None,
            state=flow_run.state.type.value if flow_run.state else "UNKNOWN",
            state_message=flow_run.state.message if flow_run.state else None,
            start_time=flow_run.start_time,
            end_time=flow_run.end_time,
            total_run_time=total_run_time,
            parameters=flow_run.parameters,
            tags=list(flow_run.tags) if flow_run.tags else [],
        )

    def _log_to_entry(self, log: Log) -> LogEntry:
        """Convert a Prefect Log to our LogEntry model."""
        return LogEntry(
            timestamp=log.timestamp,
            level=log.level_name or str(log.level),
            message=log.message,
            task_run_name=None,  # Will be populated separately if needed
        )

    def _task_run_to_data(self, task_run: TaskRun) -> TaskRunData:
        """Convert a Prefect TaskRun to our TaskRunData model."""
        total_run_time = None
        if task_run.start_time and task_run.end_time:
            total_run_time = (task_run.end_time - task_run.start_time).total_seconds()

        return TaskRunData(
            id=str(task_run.id),
            name=task_run.name or "unnamed",
            task_name=task_run.task_key,
            state=task_run.state.type.value if task_run.state else "UNKNOWN",
            state_message=task_run.state.message if task_run.state else None,
            start_time=task_run.start_time,
            end_time=task_run.end_time,
            total_run_time=total_run_time,
            tags=list(task_run.tags) if task_run.tags else [],
        )

    async def get_flow_run(self, flow_run_id: str) -> FlowRunData:
        """Fetch a flow run by ID.

        Args:
            flow_run_id: The UUID of the flow run.

        Returns:
            FlowRunData with the flow run information.

        Raises:
            FlowRunNotFoundError: If the flow run doesn't exist.
            PrefectConnectionError: If unable to connect to Prefect.
        """
        try:
            async with await self._get_client() as client:
                flow_run = await client.read_flow_run(UUID(flow_run_id))

                # Get flow name
                flow_name = "unknown"
                if flow_run.flow_id:
                    try:
                        flow = await client.read_flow(flow_run.flow_id)
                        flow_name = flow.name
                    except Exception:
                        pass

                # Get deployment name
                deployment_name = None
                if flow_run.deployment_id:
                    try:
                        deployment = await client.read_deployment(flow_run.deployment_id)
                        deployment_name = deployment.name
                    except Exception:
                        pass

                return self._flow_run_to_data(flow_run, flow_name, deployment_name)

        except ValueError as e:
            raise FlowRunNotFoundError(flow_run_id) from e
        except Exception as e:
            if "not found" in str(e).lower():
                raise FlowRunNotFoundError(flow_run_id) from e
            raise PrefectConnectionError(f"Failed to connect to Prefect: {e}") from e

    async def get_flow_run_logs(
        self,
        flow_run_id: str,
        limit: int = 500,
    ) -> list[LogEntry]:
        """Fetch logs for a flow run.

        Args:
            flow_run_id: The UUID of the flow run.
            limit: Maximum number of log entries to return.

        Returns:
            List of LogEntry objects.
        """
        try:
            async with await self._get_client() as client:
                log_filter = LogFilter(
                    flow_run_id=LogFilterFlowRunId(any_=[UUID(flow_run_id)])
                )
                logs = await client.read_logs(
                    log_filter=log_filter,
                    limit=limit,
                    sort="TIMESTAMP_ASC",
                )
                return [self._log_to_entry(log) for log in logs]

        except Exception as e:
            logger.warning(f"Failed to fetch logs for flow run {flow_run_id}: {e}")
            return []

    async def get_task_runs(self, flow_run_id: str) -> list[TaskRunData]:
        """Fetch all task runs for a flow run.

        Args:
            flow_run_id: The UUID of the flow run.

        Returns:
            List of TaskRunData objects.
        """
        try:
            async with await self._get_client() as client:
                task_filter = TaskRunFilter(
                    flow_run_id=TaskRunFilterFlowRunId(any_=[UUID(flow_run_id)])
                )
                task_runs = await client.read_task_runs(task_run_filter=task_filter)
                return [self._task_run_to_data(tr) for tr in task_runs]

        except Exception as e:
            logger.warning(f"Failed to fetch task runs for flow run {flow_run_id}: {e}")
            return []

    async def get_recent_failed_flow_runs(
        self,
        deployment_name: str | None = None,
        flow_name: str | None = None,
        limit: int = 10,
        since_hours: int = 24,
    ) -> list[FlowRunData]:
        """Fetch recent failed flow runs.

        Args:
            deployment_name: Filter by deployment name.
            flow_name: Filter by flow name.
            limit: Maximum number of flow runs to return.
            since_hours: Only look at flow runs from the last N hours.

        Returns:
            List of FlowRunData objects for failed runs.
        """
        try:
            async with await self._get_client() as client:
                # Build filter
                flow_run_filter = FlowRunFilter(
                    state=FlowRunFilterState(
                        name=FlowRunFilterStateName(any_=self.FAILURE_STATES)
                    )
                )

                # Fetch flow runs
                flow_runs = await client.read_flow_runs(
                    flow_run_filter=flow_run_filter,
                    sort=FlowRunSort.END_TIME_DESC,
                    limit=limit * 3,  # Get extra to filter by name if needed
                )

                results = []
                for flow_run in flow_runs:
                    # Check time filter
                    if flow_run.end_time:
                        cutoff = datetime.now(timezone.utc) - timedelta(hours=since_hours)
                        if flow_run.end_time < cutoff:
                            continue

                    # Get flow name
                    fr_flow_name = "unknown"
                    if flow_run.flow_id:
                        try:
                            flow = await client.read_flow(flow_run.flow_id)
                            fr_flow_name = flow.name
                        except Exception:
                            pass

                    # Get deployment name
                    fr_deployment_name = None
                    if flow_run.deployment_id:
                        try:
                            deployment = await client.read_deployment(flow_run.deployment_id)
                            fr_deployment_name = deployment.name
                        except Exception:
                            pass

                    # Apply name filters
                    if deployment_name and fr_deployment_name != deployment_name:
                        continue
                    if flow_name and fr_flow_name != flow_name:
                        continue

                    results.append(self._flow_run_to_data(flow_run, fr_flow_name, fr_deployment_name))

                    if len(results) >= limit:
                        break

                return results

        except Exception as e:
            logger.error(f"Failed to fetch recent failed flow runs: {e}")
            raise PrefectConnectionError(f"Failed to connect to Prefect: {e}") from e

    async def get_recent_successful_run(
        self,
        deployment_id: str,
        exclude_flow_run_id: str | None = None,
    ) -> FlowRunData | None:
        """Get the most recent successful run for a deployment.

        Args:
            deployment_id: The deployment UUID.
            exclude_flow_run_id: Flow run ID to exclude (usually the current failed run).

        Returns:
            FlowRunData for the most recent successful run, or None if not found.
        """
        try:
            async with await self._get_client() as client:
                flow_run_filter = FlowRunFilter(
                    state=FlowRunFilterState(
                        name=FlowRunFilterStateName(any_=["COMPLETED"])
                    )
                )

                flow_runs = await client.read_flow_runs(
                    flow_run_filter=flow_run_filter,
                    sort=FlowRunSort.END_TIME_DESC,
                    limit=5,
                )

                for flow_run in flow_runs:
                    if str(flow_run.deployment_id) != deployment_id:
                        continue
                    if exclude_flow_run_id and str(flow_run.id) == exclude_flow_run_id:
                        continue

                    # Get flow name
                    flow_name = "unknown"
                    if flow_run.flow_id:
                        try:
                            flow = await client.read_flow(flow_run.flow_id)
                            flow_name = flow.name
                        except Exception:
                            pass

                    return self._flow_run_to_data(flow_run, flow_name)

                return None

        except Exception as e:
            logger.warning(f"Failed to get recent successful run: {e}")
            return None

    async def health_check(self) -> bool:
        """Check if we can connect to the Prefect API.

        Returns:
            True if connection is successful, False otherwise.
        """
        try:
            async with await self._get_client() as client:
                # Try to read something to verify connection
                await client.read_flow_runs(limit=1)
                return True
        except Exception as e:
            logger.warning(f"Prefect health check failed: {e}")
            return False
