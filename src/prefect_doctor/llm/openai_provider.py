"""OpenAI LLM provider implementation."""

from openai import AsyncOpenAI, APIConnectionError, RateLimitError, APIStatusError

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


class OpenAIProvider(LLMProvider):
    """OpenAI LLM provider using the OpenAI API."""

    def __init__(
        self,
        api_key: str,
        model: str = "gpt-4o",
        temperature: float = 0.1,
        max_tokens: int = 4096,
    ):
        """Initialize the OpenAI provider.

        Args:
            api_key: OpenAI API key.
            model: Model to use (default: gpt-4o).
            temperature: Sampling temperature (default: 0.1 for deterministic output).
            max_tokens: Maximum tokens in response.
        """
        self.client = AsyncOpenAI(api_key=api_key)
        self.model = model
        self.temperature = temperature
        self.max_tokens = max_tokens

    @property
    def provider_name(self) -> str:
        """Return the provider name."""
        return "OpenAI"

    async def analyze(self, context: AnalysisContext) -> AnalysisResult:
        """Perform flow failure analysis using OpenAI.

        Args:
            context: The analysis context.

        Returns:
            AnalysisResult with the analysis.

        Raises:
            LLMConnectionError: If unable to connect to OpenAI.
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

        logger.debug(f"Sending analysis request to OpenAI ({self.model})")

        try:
            # Use structured output with Pydantic model
            response = await self.client.beta.chat.completions.parse(
                model=self.model,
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
                    "OpenAI returned empty response. The model may have refused "
                    "to answer or encountered an error."
                )

            logger.info(
                f"Analysis complete: {result.error_category.value} / "
                f"{result.severity.value} (confidence: {result.confidence_score:.0%})"
            )

            return result

        except APIConnectionError as e:
            logger.error(f"Failed to connect to OpenAI: {e}")
            raise LLMConnectionError(f"Failed to connect to OpenAI: {e}") from e

        except RateLimitError as e:
            logger.warning(f"OpenAI rate limit hit: {e}")
            # Try to extract retry-after if available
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
            logger.error(f"OpenAI API error: {e}")
            raise LLMAnalysisError(f"OpenAI API error: {e}") from e

        except Exception as e:
            logger.error(f"Unexpected error during analysis: {e}")
            raise LLMAnalysisError(f"Analysis failed: {e}") from e

    async def health_check(self) -> bool:
        """Check connectivity to OpenAI.

        Returns:
            True if connection is successful.
        """
        try:
            # List models as a simple health check
            await self.client.models.list()
            return True
        except Exception as e:
            logger.warning(f"OpenAI health check failed: {e}")
            return False
