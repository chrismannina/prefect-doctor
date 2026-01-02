"""SMTP email provider implementation."""

import smtplib
import ssl
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path

from jinja2 import Environment, FileSystemLoader

from prefect_doctor.config.logging import get_logger
from prefect_doctor.core.exceptions import EmailConnectionError, EmailSendError
from prefect_doctor.core.models import AnalysisContext
from prefect_doctor.email.base import EmailProvider
from prefect_doctor.llm.response_models import AnalysisResult

logger = get_logger(__name__)

# Template directory
TEMPLATE_DIR = Path(__file__).parent / "templates"


class SMTPProvider(EmailProvider):
    """SMTP email provider."""

    def __init__(
        self,
        host: str,
        port: int,
        from_address: str,
        username: str | None = None,
        password: str | None = None,
        use_tls: bool = True,
    ):
        """Initialize the SMTP provider.

        Args:
            host: SMTP server hostname.
            port: SMTP server port.
            from_address: Email address to send from.
            username: SMTP username (optional).
            password: SMTP password (optional).
            use_tls: Whether to use TLS.
        """
        self.host = host
        self.port = port
        self.from_address = from_address
        self.username = username
        self.password = password
        self.use_tls = use_tls

        # Set up Jinja2 environment for templates
        self.jinja_env = Environment(
            loader=FileSystemLoader(TEMPLATE_DIR),
            autoescape=True,
        )

    @property
    def provider_name(self) -> str:
        """Return the provider name."""
        return "SMTP"

    def _render_html(self, context: AnalysisContext, result: AnalysisResult) -> str:
        """Render the HTML email template."""
        template = self.jinja_env.get_template("analysis_report.html")
        return template.render(context=context, result=result)

    def _render_text(self, context: AnalysisContext, result: AnalysisResult) -> str:
        """Render the plain text email template."""
        template = self.jinja_env.get_template("analysis_report.txt")
        return template.render(context=context, result=result)

    def _create_message(
        self,
        recipients: list[str],
        context: AnalysisContext,
        result: AnalysisResult,
        subject_prefix: str,
    ) -> MIMEMultipart:
        """Create the email message with both HTML and text parts."""
        # Create subject line
        severity_emoji = {
            "critical": "🔴",
            "high": "🟠",
            "medium": "🟡",
            "low": "🟢",
        }
        emoji = severity_emoji.get(result.severity.value, "⚪")
        subject = (
            f"{subject_prefix} {emoji} {result.severity.value.upper()}: "
            f"{context.flow_run.flow_name} - {result.root_cause.summary[:50]}"
        )

        # Create message
        msg = MIMEMultipart("alternative")
        msg["Subject"] = subject
        msg["From"] = self.from_address
        msg["To"] = ", ".join(recipients)

        # Attach plain text and HTML parts
        text_content = self._render_text(context, result)
        html_content = self._render_html(context, result)

        msg.attach(MIMEText(text_content, "plain", "utf-8"))
        msg.attach(MIMEText(html_content, "html", "utf-8"))

        return msg

    async def send_analysis(
        self,
        recipients: list[str],
        context: AnalysisContext,
        result: AnalysisResult,
        subject_prefix: str = "[Prefect Doctor]",
    ) -> bool:
        """Send an analysis report via SMTP.

        Args:
            recipients: List of email addresses.
            context: Analysis context.
            result: Analysis result.
            subject_prefix: Email subject prefix.

        Returns:
            True if sent successfully.

        Raises:
            EmailConnectionError: If unable to connect.
            EmailSendError: If sending fails.
        """
        if not recipients:
            logger.warning("No recipients specified, skipping email")
            return False

        logger.info(f"Sending analysis email to {len(recipients)} recipients")

        try:
            # Create the message
            msg = self._create_message(recipients, context, result, subject_prefix)

            # Connect and send
            if self.use_tls:
                context_ssl = ssl.create_default_context()
                with smtplib.SMTP(self.host, self.port) as server:
                    server.starttls(context=context_ssl)
                    if self.username and self.password:
                        server.login(self.username, self.password)
                    server.sendmail(self.from_address, recipients, msg.as_string())
            else:
                with smtplib.SMTP(self.host, self.port) as server:
                    if self.username and self.password:
                        server.login(self.username, self.password)
                    server.sendmail(self.from_address, recipients, msg.as_string())

            logger.info(f"Email sent successfully to {recipients}")
            return True

        except smtplib.SMTPConnectError as e:
            logger.error(f"Failed to connect to SMTP server: {e}")
            raise EmailConnectionError(f"Failed to connect to {self.host}:{self.port}") from e

        except smtplib.SMTPAuthenticationError as e:
            logger.error(f"SMTP authentication failed: {e}")
            raise EmailConnectionError("SMTP authentication failed") from e

        except smtplib.SMTPException as e:
            logger.error(f"Failed to send email: {e}")
            raise EmailSendError(recipients, str(e)) from e

        except Exception as e:
            logger.error(f"Unexpected error sending email: {e}")
            raise EmailSendError(recipients, str(e)) from e

    async def health_check(self) -> bool:
        """Check connectivity to SMTP server.

        Returns:
            True if connection is successful.
        """
        try:
            with smtplib.SMTP(self.host, self.port, timeout=10) as server:
                if self.use_tls:
                    context_ssl = ssl.create_default_context()
                    server.starttls(context=context_ssl)
                server.noop()
                return True
        except Exception as e:
            logger.warning(f"SMTP health check failed: {e}")
            return False
