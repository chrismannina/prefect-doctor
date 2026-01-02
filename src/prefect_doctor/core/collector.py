"""Data collection logic for flow run analysis."""

from prefect_doctor.config.logging import get_logger
from prefect_doctor.config.settings import Settings
from prefect_doctor.core.models import AnalysisContext, FlowRunData, LogEntry, TaskRunData
from prefect_doctor.prefect_client.client import DoctorPrefectClient

logger = get_logger(__name__)


class DataCollector:
    """Collects all necessary data for flow run analysis."""

    def __init__(self, settings: Settings):
        """Initialize the data collector.

        Args:
            settings: Application settings.
        """
        self.settings = settings
        self.client = DoctorPrefectClient(
            api_url=settings.prefect.api_url,
            api_key=settings.prefect.api_key.get_secret_value()
            if settings.prefect.api_key
            else None,
        )

    async def collect_context(self, flow_run_id: str) -> AnalysisContext:
        """Collect all context needed for analyzing a flow run.

        Args:
            flow_run_id: The UUID of the flow run to analyze.

        Returns:
            AnalysisContext with all collected data.
        """
        logger.info(f"Collecting context for flow run {flow_run_id}")

        # Get the flow run data
        flow_run = await self.client.get_flow_run(flow_run_id)
        logger.debug(f"Got flow run: {flow_run.name} ({flow_run.state})")

        # Get logs
        logs = await self.client.get_flow_run_logs(
            flow_run_id,
            limit=self.settings.max_log_lines,
        )
        logger.debug(f"Got {len(logs)} log entries")

        # Get task runs
        task_runs = await self.client.get_task_runs(flow_run_id)
        logger.debug(f"Got {len(task_runs)} task runs")

        # Enrich logs with task run names if possible
        task_run_map = {tr.id: tr.name for tr in task_runs}
        logs = self._enrich_logs_with_task_names(logs, task_run_map)

        # Get recent successful run for comparison (if configured)
        recent_successful = None
        if self.settings.include_successful_comparison and flow_run.deployment_id:
            recent_successful = await self.client.get_recent_successful_run(
                flow_run.deployment_id,
                exclude_flow_run_id=flow_run_id,
            )
            if recent_successful:
                logger.debug(f"Found recent successful run: {recent_successful.name}")

        # Get source code (if configured and available)
        source_code = None
        if self.settings.include_source_code:
            source_code = await self._try_get_source_code(flow_run)

        return AnalysisContext(
            flow_run=flow_run,
            logs=logs,
            task_runs=task_runs,
            source_code=source_code,
            recent_successful_run=recent_successful,
        )

    def _enrich_logs_with_task_names(
        self,
        logs: list[LogEntry],
        task_run_map: dict[str, str],
    ) -> list[LogEntry]:
        """Add task run names to log entries where possible.

        This is a best-effort operation - Prefect logs don't always include
        task run IDs, so we try to infer from context.
        """
        # For now, return logs as-is since the Prefect log API
        # doesn't directly link logs to task runs in a way we can easily map
        return logs

    async def _try_get_source_code(self, flow_run: FlowRunData) -> str | None:
        """Try to retrieve the source code for the flow.

        This is best-effort - source code may not be available depending
        on how the flow is deployed.
        """
        # TODO: Implement source code retrieval
        # This would depend on the deployment type:
        # - For git-based deployments, we could fetch from the repo
        # - For storage-based deployments, we might access the stored code
        # For now, return None
        return None

    async def collect_multiple(
        self,
        flow_run_ids: list[str],
    ) -> list[AnalysisContext]:
        """Collect context for multiple flow runs.

        Args:
            flow_run_ids: List of flow run UUIDs to analyze.

        Returns:
            List of AnalysisContext objects.
        """
        contexts = []
        for flow_run_id in flow_run_ids:
            try:
                context = await self.collect_context(flow_run_id)
                contexts.append(context)
            except Exception as e:
                logger.error(f"Failed to collect context for {flow_run_id}: {e}")
                continue
        return contexts

    async def find_recent_failures(
        self,
        deployment_name: str | None = None,
        flow_name: str | None = None,
        limit: int = 10,
        since_hours: int = 24,
    ) -> list[FlowRunData]:
        """Find recent failed flow runs.

        Args:
            deployment_name: Filter by deployment name.
            flow_name: Filter by flow name.
            limit: Maximum number to return.
            since_hours: Only look at last N hours.

        Returns:
            List of FlowRunData for failed runs.
        """
        return await self.client.get_recent_failed_flow_runs(
            deployment_name=deployment_name,
            flow_name=flow_name,
            limit=limit,
            since_hours=since_hours,
        )

    async def health_check(self) -> bool:
        """Check if we can connect to Prefect.

        Returns:
            True if connection is successful.
        """
        return await self.client.health_check()
