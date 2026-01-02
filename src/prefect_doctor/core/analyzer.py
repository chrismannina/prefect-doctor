"""Main analyzer orchestration for Prefect Doctor."""

from prefect_doctor.config.logging import get_logger
from prefect_doctor.config.settings import (
    EmailProviderType,
    LLMProviderType,
    Settings,
)
from prefect_doctor.core.collector import DataCollector
from prefect_doctor.core.exceptions import AnalysisError, ConfigurationError
from prefect_doctor.core.models import AnalysisContext
from prefect_doctor.email.base import EmailProvider
from prefect_doctor.email.smtp_provider import SMTPProvider
from prefect_doctor.llm.azure_provider import AzureOpenAIProvider
from prefect_doctor.llm.base import LLMProvider
from prefect_doctor.llm.openai_provider import OpenAIProvider
from prefect_doctor.llm.response_models import AnalysisResult

logger = get_logger(__name__)


class FlowRunAnalyzer:
    """Main orchestrator for flow run analysis.

    This class ties together data collection, LLM analysis, and email
    notification into a single cohesive workflow.
    """

    def __init__(self, settings: Settings):
        """Initialize the analyzer with the given settings.

        Args:
            settings: Application settings.
        """
        self.settings = settings
        self.collector = DataCollector(settings)
        self.llm_provider = self._create_llm_provider()
        self.email_provider = self._create_email_provider()

    def _create_llm_provider(self) -> LLMProvider:
        """Create the appropriate LLM provider based on settings."""
        if self.settings.llm_provider == LLMProviderType.OPENAI:
            return OpenAIProvider(
                api_key=self.settings.openai.api_key.get_secret_value(),
                model=self.settings.openai.model,
                temperature=self.settings.openai.temperature,
                max_tokens=self.settings.openai.max_tokens,
            )
        elif self.settings.llm_provider == LLMProviderType.AZURE_OPENAI:
            return AzureOpenAIProvider(
                api_key=self.settings.azure_openai.api_key.get_secret_value(),
                endpoint=self.settings.azure_openai.endpoint,
                deployment_name=self.settings.azure_openai.deployment_name,
                api_version=self.settings.azure_openai.api_version,
                temperature=self.settings.azure_openai.temperature,
                max_tokens=self.settings.azure_openai.max_tokens,
            )
        else:
            raise ConfigurationError(
                f"Unknown LLM provider: {self.settings.llm_provider}"
            )

    def _create_email_provider(self) -> EmailProvider:
        """Create the appropriate email provider based on settings."""
        if self.settings.email_provider == EmailProviderType.SMTP:
            return SMTPProvider(
                host=self.settings.smtp.host,
                port=self.settings.smtp.port,
                from_address=self.settings.smtp.from_address,
                username=self.settings.smtp.username,
                password=self.settings.smtp.password.get_secret_value()
                if self.settings.smtp.password
                else None,
                use_tls=self.settings.smtp.use_tls,
            )
        elif self.settings.email_provider == EmailProviderType.SENDGRID:
            # TODO: Implement SendGrid provider
            raise ConfigurationError(
                "SendGrid provider not yet implemented. Please use SMTP."
            )
        else:
            raise ConfigurationError(
                f"Unknown email provider: {self.settings.email_provider}"
            )

    async def collect_context(self, flow_run_id: str) -> AnalysisContext:
        """Collect all context needed for analyzing a flow run.

        Args:
            flow_run_id: The UUID of the flow run.

        Returns:
            AnalysisContext with collected data.

        Raises:
            FlowRunNotFoundError: If the flow run doesn't exist.
            DataCollectionError: If data collection fails.
        """
        return await self.collector.collect_context(flow_run_id)

    async def analyze(self, context: AnalysisContext) -> AnalysisResult:
        """Perform LLM analysis on the collected context.

        Args:
            context: The analysis context.

        Returns:
            AnalysisResult from the LLM.

        Raises:
            LLMConnectionError: If unable to connect to LLM.
            LLMAnalysisError: If analysis fails.
        """
        logger.info(
            f"Analyzing flow run {context.flow_run.name} "
            f"using {self.llm_provider.provider_name}"
        )
        return await self.llm_provider.analyze(context)

    async def send_notification(
        self,
        context: AnalysisContext,
        result: AnalysisResult,
        recipients: list[str] | None = None,
    ) -> bool:
        """Send email notification with the analysis results.

        Args:
            context: The analysis context.
            result: The analysis result.
            recipients: Email recipients (defaults to settings.default_recipients).

        Returns:
            True if email was sent successfully.

        Raises:
            EmailConnectionError: If unable to connect to email server.
            EmailSendError: If sending fails.
        """
        recipients = recipients or self.settings.default_recipients
        if not recipients:
            logger.warning("No email recipients configured, skipping notification")
            return False

        return await self.email_provider.send_analysis(
            recipients=recipients,
            context=context,
            result=result,
        )

    async def analyze_flow_run(
        self,
        flow_run_id: str,
        send_email: bool = True,
        recipients: list[str] | None = None,
    ) -> tuple[AnalysisContext, AnalysisResult]:
        """Complete workflow: collect context, analyze, and optionally notify.

        This is the main entry point for analyzing a flow run.

        Args:
            flow_run_id: The UUID of the flow run.
            send_email: Whether to send email notification.
            recipients: Email recipients (defaults to settings.default_recipients).

        Returns:
            Tuple of (AnalysisContext, AnalysisResult).

        Raises:
            Various exceptions from collection, analysis, or notification.
        """
        # Collect context
        context = await self.collect_context(flow_run_id)

        # Analyze
        result = await self.analyze(context)

        # Send notification if requested
        if send_email:
            await self.send_notification(context, result, recipients)

        return context, result

    async def analyze_recent_failures(
        self,
        deployment_name: str | None = None,
        flow_name: str | None = None,
        limit: int = 1,
        send_email: bool = True,
        recipients: list[str] | None = None,
    ) -> list[tuple[AnalysisContext, AnalysisResult]]:
        """Analyze recent failed flow runs.

        Args:
            deployment_name: Filter by deployment name.
            flow_name: Filter by flow name.
            limit: Maximum number of failures to analyze.
            send_email: Whether to send email notifications.
            recipients: Email recipients.

        Returns:
            List of (AnalysisContext, AnalysisResult) tuples.
        """
        # Find recent failures
        failures = await self.collector.find_recent_failures(
            deployment_name=deployment_name,
            flow_name=flow_name,
            limit=limit,
        )

        if not failures:
            logger.info("No recent failures found")
            return []

        logger.info(f"Found {len(failures)} recent failure(s)")

        results = []
        for failure in failures:
            try:
                context, result = await self.analyze_flow_run(
                    flow_run_id=failure.id,
                    send_email=send_email,
                    recipients=recipients,
                )
                results.append((context, result))
            except Exception as e:
                logger.error(f"Failed to analyze {failure.id}: {e}")
                continue

        return results

    async def check_prefect_connection(self) -> bool:
        """Check if we can connect to Prefect.

        Returns:
            True if connection is successful.
        """
        return await self.collector.health_check()

    async def check_llm_connection(self) -> bool:
        """Check if we can connect to the LLM provider.

        Returns:
            True if connection is successful.
        """
        return await self.llm_provider.health_check()

    async def check_email_connection(self) -> bool:
        """Check if we can connect to the email server.

        Returns:
            True if connection is successful.
        """
        return await self.email_provider.health_check()

    async def health_check(self) -> dict[str, bool]:
        """Check all service connections.

        Returns:
            Dict with status of each service.
        """
        return {
            "prefect": await self.check_prefect_connection(),
            "llm": await self.check_llm_connection(),
            "email": await self.check_email_connection(),
        }
