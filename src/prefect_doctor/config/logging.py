"""Logging configuration for Prefect Doctor."""

import logging
import sys
from typing import Literal

from rich.console import Console
from rich.logging import RichHandler

LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]

# Shared console instance for consistent output
console = Console()


def setup_logging(
    level: LogLevel = "INFO",
    rich_tracebacks: bool = True,
) -> logging.Logger:
    """Configure logging for Prefect Doctor.

    Args:
        level: Logging level.
        rich_tracebacks: Whether to use rich for traceback formatting.

    Returns:
        Configured logger instance.
    """
    # Create handler with rich formatting
    handler = RichHandler(
        console=console,
        show_time=True,
        show_path=False,
        rich_tracebacks=rich_tracebacks,
        tracebacks_show_locals=False,
        markup=True,
    )

    # Configure format
    handler.setFormatter(logging.Formatter("%(message)s"))

    # Get the prefect_doctor logger
    logger = logging.getLogger("prefect_doctor")
    logger.setLevel(getattr(logging, level))

    # Remove existing handlers to avoid duplicates
    logger.handlers.clear()
    logger.addHandler(handler)

    # Don't propagate to root logger
    logger.propagate = False

    return logger


def get_logger(name: str | None = None) -> logging.Logger:
    """Get a logger instance.

    Args:
        name: Optional name to append to 'prefect_doctor'.

    Returns:
        Logger instance.
    """
    if name:
        return logging.getLogger(f"prefect_doctor.{name}")
    return logging.getLogger("prefect_doctor")


# Initialize default logging on module import
_default_logger = setup_logging()
