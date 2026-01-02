"""Structured response models for LLM analysis output."""

from enum import Enum

from pydantic import BaseModel, Field


class Severity(str, Enum):
    """Severity level of the failure."""

    CRITICAL = "critical"
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"


class ErrorCategory(str, Enum):
    """Category of error that caused the failure."""

    INFRASTRUCTURE = "infrastructure"
    DATA = "data"
    CODE = "code"
    CONFIGURATION = "configuration"
    DEPENDENCY = "dependency"
    TIMEOUT = "timeout"
    PERMISSION = "permission"
    NETWORK = "network"
    UNKNOWN = "unknown"


class RootCause(BaseModel):
    """Root cause analysis of the failure."""

    summary: str = Field(
        description="Brief one-line summary of the root cause",
        min_length=1,
    )
    detailed_explanation: str = Field(
        description="Detailed technical explanation of what went wrong and why",
        min_length=1,
    )
    evidence: list[str] = Field(
        description="Specific log lines or data points that support this analysis",
        default_factory=list,
    )


class Remediation(BaseModel):
    """A recommended action to fix or prevent the issue."""

    action: str = Field(
        description="Specific action to take to remediate the issue",
        min_length=1,
    )
    priority: int = Field(
        description="Priority ranking (1 = highest priority, 5 = lowest)",
        ge=1,
        le=5,
    )
    complexity: str = Field(
        description="Implementation complexity: 'easy', 'medium', or 'hard'",
    )
    code_example: str | None = Field(
        default=None,
        description="Example code snippet if applicable",
    )


class AnalysisResult(BaseModel):
    """Complete analysis result from the LLM."""

    error_category: ErrorCategory = Field(
        description="Category of error that caused the failure"
    )
    severity: Severity = Field(description="Severity level of the failure")
    root_cause: RootCause = Field(description="Root cause analysis")
    affected_components: list[str] = Field(
        description="List of components/systems affected by this failure",
        default_factory=list,
    )
    remediations: list[Remediation] = Field(
        description="Prioritized list of remediation actions",
        min_length=1,
    )
    prevention_suggestions: list[str] = Field(
        description="Suggestions to prevent similar failures in the future",
        default_factory=list,
    )
    similar_issues_keywords: list[str] = Field(
        description="Keywords to search for similar issues in documentation or issue trackers",
        default_factory=list,
    )
    confidence_score: float = Field(
        description="Confidence in this analysis (0.0 to 1.0)",
        ge=0.0,
        le=1.0,
    )
    analysis_notes: str | None = Field(
        default=None,
        description="Additional notes or caveats about the analysis",
    )

    @property
    def primary_remediation(self) -> Remediation | None:
        """Get the highest priority remediation."""
        if not self.remediations:
            return None
        return min(self.remediations, key=lambda r: r.priority)

    @property
    def easy_remediations(self) -> list[Remediation]:
        """Get remediations marked as 'easy' complexity."""
        return [r for r in self.remediations if r.complexity.lower() == "easy"]
