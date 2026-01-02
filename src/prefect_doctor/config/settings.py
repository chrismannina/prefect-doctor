"""Configuration management using pydantic-settings."""

from enum import Enum
from functools import lru_cache
from pathlib import Path
from typing import Self

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class LLMProviderType(str, Enum):
    """Supported LLM providers."""

    OPENAI = "openai"
    AZURE_OPENAI = "azure_openai"


class EmailProviderType(str, Enum):
    """Supported email providers."""

    SMTP = "smtp"
    SENDGRID = "sendgrid"


class OpenAISettings(BaseSettings):
    """OpenAI-specific settings."""

    model_config = SettingsConfigDict(env_prefix="OPENAI_")

    api_key: SecretStr = Field(default=SecretStr(""))
    model: str = Field(default="gpt-4o")
    temperature: float = Field(default=0.1, ge=0, le=2)
    max_tokens: int = Field(default=4096, ge=1)


class AzureOpenAISettings(BaseSettings):
    """Azure OpenAI-specific settings."""

    model_config = SettingsConfigDict(env_prefix="AZURE_OPENAI_")

    api_key: SecretStr = Field(default=SecretStr(""))
    endpoint: str = Field(default="")
    deployment_name: str = Field(default="")
    api_version: str = Field(default="2024-08-01-preview")
    temperature: float = Field(default=0.1, ge=0, le=2)
    max_tokens: int = Field(default=4096, ge=1)


class SMTPSettings(BaseSettings):
    """SMTP email settings."""

    model_config = SettingsConfigDict(env_prefix="SMTP_")

    host: str = Field(default="")
    port: int = Field(default=587)
    username: str | None = Field(default=None)
    password: SecretStr | None = Field(default=None)
    use_tls: bool = Field(default=True)
    from_address: str = Field(default="")


class SendGridSettings(BaseSettings):
    """SendGrid email settings."""

    model_config = SettingsConfigDict(env_prefix="SENDGRID_")

    api_key: SecretStr = Field(default=SecretStr(""))
    from_address: str = Field(default="")


class PrefectSettings(BaseSettings):
    """Prefect connection settings."""

    model_config = SettingsConfigDict(env_prefix="PREFECT_")

    api_url: str | None = Field(default=None)
    api_key: SecretStr | None = Field(default=None)


class WebhookSettings(BaseSettings):
    """Webhook server settings (for future use)."""

    model_config = SettingsConfigDict(env_prefix="WEBHOOK_")

    host: str = Field(default="0.0.0.0")
    port: int = Field(default=8000)
    secret: SecretStr | None = Field(default=None)
    allowed_origins: list[str] = Field(default_factory=lambda: ["*"])


class Settings(BaseSettings):
    """Main application settings."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_nested_delimiter="__",
        extra="ignore",
        case_sensitive=False,
    )

    # Provider selection
    llm_provider: LLMProviderType = Field(default=LLMProviderType.OPENAI)
    email_provider: EmailProviderType = Field(default=EmailProviderType.SMTP)

    # Default email recipients
    default_recipients: list[str] = Field(default_factory=list)

    # Analysis settings
    include_source_code: bool = Field(default=True)
    include_successful_comparison: bool = Field(default=True)
    max_log_lines: int = Field(default=500, ge=1)

    # Nested settings
    openai: OpenAISettings = Field(default_factory=OpenAISettings)
    azure_openai: AzureOpenAISettings = Field(default_factory=AzureOpenAISettings)
    smtp: SMTPSettings = Field(default_factory=SMTPSettings)
    sendgrid: SendGridSettings = Field(default_factory=SendGridSettings)
    prefect: PrefectSettings = Field(default_factory=PrefectSettings)
    webhook: WebhookSettings = Field(default_factory=WebhookSettings)

    @model_validator(mode="after")
    def validate_provider_settings(self) -> Self:
        """Validate that required settings are present for selected providers."""
        # Validate LLM provider settings
        if self.llm_provider == LLMProviderType.OPENAI:
            if not self.openai.api_key.get_secret_value():
                raise ValueError(
                    "OPENAI_API_KEY is required when llm_provider is 'openai'. "
                    "Set it via environment variable or config file."
                )

        if self.llm_provider == LLMProviderType.AZURE_OPENAI:
            missing = []
            if not self.azure_openai.api_key.get_secret_value():
                missing.append("AZURE_OPENAI_API_KEY")
            if not self.azure_openai.endpoint:
                missing.append("AZURE_OPENAI_ENDPOINT")
            if not self.azure_openai.deployment_name:
                missing.append("AZURE_OPENAI_DEPLOYMENT_NAME")
            if missing:
                raise ValueError(
                    f"Azure OpenAI requires: {', '.join(missing)}. "
                    "Set them via environment variables or config file."
                )

        # Validate email provider settings
        if self.email_provider == EmailProviderType.SMTP:
            if not self.smtp.host:
                raise ValueError(
                    "SMTP_HOST is required when email_provider is 'smtp'. "
                    "Set it via environment variable or config file."
                )
            if not self.smtp.from_address:
                raise ValueError(
                    "SMTP_FROM_ADDRESS is required when email_provider is 'smtp'. "
                    "Set it via environment variable or config file."
                )

        if self.email_provider == EmailProviderType.SENDGRID:
            if not self.sendgrid.api_key.get_secret_value():
                raise ValueError(
                    "SENDGRID_API_KEY is required when email_provider is 'sendgrid'. "
                    "Set it via environment variable or config file."
                )
            if not self.sendgrid.from_address:
                raise ValueError(
                    "SENDGRID_FROM_ADDRESS is required when email_provider is 'sendgrid'. "
                    "Set it via environment variable or config file."
                )

        return self

    @classmethod
    def from_yaml(cls, path: str | Path) -> "Settings":
        """Load settings from a YAML file, merged with environment variables."""
        import yaml

        path = Path(path)
        if not path.exists():
            raise FileNotFoundError(f"Config file not found: {path}")

        with open(path) as f:
            yaml_config = yaml.safe_load(f) or {}

        return cls(**yaml_config)


@lru_cache
def get_settings() -> Settings:
    """Get cached settings instance.

    Attempts to load from config.yaml if it exists, otherwise uses
    environment variables only.
    """
    config_path = Path("config.yaml")
    if config_path.exists():
        return Settings.from_yaml(config_path)
    return Settings()


def clear_settings_cache() -> None:
    """Clear the settings cache. Useful for testing."""
    get_settings.cache_clear()
