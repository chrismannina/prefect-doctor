"""Azure OpenAI LLM provider implementation."""

from openai import AsyncAzureOpenAI, APIConnectionError, RateLimitError, APIStatusError

from prefect_doctor.config.logging import get_logger
from prefect_doctor.core.exceptions import (
    LLMAnalysisError,
    LLMConnectionError,
    LLMRateLimitError,
)
from prefect_doctor.core.models import AnalysisContext
from prefect_doctor.llm.base import LLMProvider
from prefect_doctor.llm.prompts import SYSTEM_PROMPT, render_analysis_prompt
from prefect_doctor.llm.response_models import AnalysisResult

logger = get_logger(__name__)


class AzureOpenAIProvider(LLMProvider):
    """Azure OpenAI LLM provider."""

    def __init__(
        self,
        api_key: str,
        endpoint: str,
        deployment_name: str,
        api_version: str = "2024-08-01-preview",
        temperature: float = 0.1,
        max_tokens: int = 4096,
    ):
        """Initialize the Azure OpenAI provider.

        Args:
            api_key: Azure OpenAI API key.
            endpoint: Azure OpenAI endpoint URL.
            deployment_name: Name of the deployed model.
            api_version: API version to use.
            temperature: Sampling temperature.
            max_tokens: Maximum tokens in response.
        """
        self.client = AsyncAzureOpenAI(
            api_key=api_key,
            api_version=api_version,
            azure_endpoint=endpoint,
        )
        self.deployment_name = deployment_name
        self.temperature = temperature
        self.max_tokens = max_tokens

    @property
    def provider_name(self) -> str:
        """Return the provider name."""
        return "Azure OpenAI"

    async def analyze(self, context: AnalysisContext) -> AnalysisResult:
        """Perform flow failure analysis using Azure OpenAI.

        Args:
            context: The analysis context.

        Returns:
            AnalysisResult with the analysis.

        Raises:
            LLMConnectionError: If unable to connect to Azure OpenAI.
            LLMAnalysisError: If the analysis fails.
            LLMRateLimitError: If rate limited.
        """
        # Render the user prompt
        user_prompt = render_analysis_prompt(
            flow_run=context.flow_run,
            task_runs=context.task_runs,
            logs=context.logs,
            source_code=context.source_code,
            recent_successful_run=context.recent_successful_run,
        )

        logger.debug(f"Sending analysis request to Azure OpenAI ({self.deployment_name})")

        try:
            # Use structured output with Pydantic model
            response = await self.client.beta.chat.completions.parse(
                model=self.deployment_name,
                messages=[
                    {"role": "system", "content": SYSTEM_PROMPT},
                    {"role": "user", "content": user_prompt},
                ],
                response_format=AnalysisResult,
                temperature=self.temperature,
                max_tokens=self.max_tokens,
            )

            result = response.choices[0].message.parsed

            if result is None:
                raise LLMAnalysisError(
                    "Azure OpenAI returned empty response. The model may have refused "
                    "to answer or encountered an error."
                )

            logger.info(
                f"Analysis complete: {result.error_category.value} / "
                f"{result.severity.value} (confidence: {result.confidence_score:.0%})"
            )

            return result

        except APIConnectionError as e:
            logger.error(f"Failed to connect to Azure OpenAI: {e}")
            raise LLMConnectionError(f"Failed to connect to Azure OpenAI: {e}") from e

        except RateLimitError as e:
            logger.warning(f"Azure OpenAI rate limit hit: {e}")
            retry_after = None
            if hasattr(e, "response") and e.response:
                retry_after_header = e.response.headers.get("retry-after")
                if retry_after_header:
                    try:
                        retry_after = float(retry_after_header)
                    except ValueError:
                        pass
            raise LLMRateLimitError(retry_after=retry_after) from e

        except APIStatusError as e:
            logger.error(f"Azure OpenAI API error: {e}")
            raise LLMAnalysisError(f"Azure OpenAI API error: {e}") from e

        except Exception as e:
            logger.error(f"Unexpected error during analysis: {e}")
            raise LLMAnalysisError(f"Analysis failed: {e}") from e

    async def health_check(self) -> bool:
        """Check connectivity to Azure OpenAI.

        Returns:
            True if connection is successful.
        """
        try:
            # Try a simple completion as health check
            await self.client.chat.completions.create(
                model=self.deployment_name,
                messages=[{"role": "user", "content": "ping"}],
                max_tokens=5,
            )
            return True
        except Exception as e:
            logger.warning(f"Azure OpenAI health check failed: {e}")
            return False
