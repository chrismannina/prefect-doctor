"""Abstract base class for LLM providers."""

from abc import ABC, abstractmethod

from prefect_doctor.core.models import AnalysisContext
from prefect_doctor.llm.response_models import AnalysisResult


class LLMProvider(ABC):
    """Abstract base class for LLM providers."""

    @abstractmethod
    async def analyze(self, context: AnalysisContext) -> AnalysisResult:
        """Perform flow failure analysis using the LLM.

        Args:
            context: The analysis context containing flow run data, logs, etc.

        Returns:
            AnalysisResult with the LLM's analysis.

        Raises:
            LLMConnectionError: If unable to connect to the LLM provider.
            LLMAnalysisError: If the analysis fails.
            LLMRateLimitError: If rate limited.
        """
        pass

    @abstractmethod
    async def health_check(self) -> bool:
        """Verify connectivity to the LLM provider.

        Returns:
            True if connection is successful, False otherwise.
        """
        pass

    @property
    @abstractmethod
    def provider_name(self) -> str:
        """Return the name of this provider."""
        pass
