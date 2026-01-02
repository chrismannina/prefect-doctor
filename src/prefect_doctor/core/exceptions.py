"""Custom exceptions for Prefect Doctor."""


class PrefectDoctorError(Exception):
    """Base exception for all Prefect Doctor errors."""

    pass


class ConfigurationError(PrefectDoctorError):
    """Raised when there's a configuration problem."""

    pass


class PrefectConnectionError(PrefectDoctorError):
    """Raised when unable to connect to Prefect API."""

    pass


class FlowRunNotFoundError(PrefectDoctorError):
    """Raised when a flow run cannot be found."""

    def __init__(self, flow_run_id: str):
        self.flow_run_id = flow_run_id
        super().__init__(f"Flow run not found: {flow_run_id}")


class LLMError(PrefectDoctorError):
    """Base exception for LLM-related errors."""

    pass


class LLMConnectionError(LLMError):
    """Raised when unable to connect to LLM provider."""

    pass


class LLMAnalysisError(LLMError):
    """Raised when LLM analysis fails."""

    pass


class LLMRateLimitError(LLMError):
    """Raised when LLM rate limit is hit."""

    def __init__(self, retry_after: float | None = None):
        self.retry_after = retry_after
        message = "LLM rate limit exceeded"
        if retry_after:
            message += f" (retry after {retry_after}s)"
        super().__init__(message)


class EmailError(PrefectDoctorError):
    """Base exception for email-related errors."""

    pass


class EmailConnectionError(EmailError):
    """Raised when unable to connect to email server."""

    pass


class EmailSendError(EmailError):
    """Raised when sending email fails."""

    def __init__(self, recipients: list[str], reason: str):
        self.recipients = recipients
        self.reason = reason
        super().__init__(f"Failed to send email to {recipients}: {reason}")


class AnalysisError(PrefectDoctorError):
    """Raised when analysis fails."""

    pass


class DataCollectionError(PrefectDoctorError):
    """Raised when collecting flow run data fails."""

    pass
