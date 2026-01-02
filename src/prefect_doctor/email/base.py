"""Abstract base class for email providers."""

from abc import ABC, abstractmethod

from prefect_doctor.core.models import AnalysisContext
from prefect_doctor.llm.response_models import AnalysisResult


class EmailProvider(ABC):
    """Abstract base class for email providers."""

    @abstractmethod
    async def send_analysis(
        self,
        recipients: list[str],
        context: AnalysisContext,
        result: AnalysisResult,
        subject_prefix: str = "[Prefect Doctor]",
    ) -> bool:
        """Send an analysis report via email.

        Args:
            recipients: List of email addresses to send to.
            context: The analysis context (flow run data, logs, etc.).
            result: The LLM analysis result.
            subject_prefix: Prefix for the email subject.

        Returns:
            True if email was sent successfully.

        Raises:
            EmailConnectionError: If unable to connect to email server.
            EmailSendError: If sending fails.
        """
        pass

    @abstractmethod
    async def health_check(self) -> bool:
        """Check connectivity to the email server.

        Returns:
            True if connection is successful.
        """
        pass

    @property
    @abstractmethod
    def provider_name(self) -> str:
        """Return the name of this provider."""
        pass
