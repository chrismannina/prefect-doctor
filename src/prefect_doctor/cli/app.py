"""CLI application for Prefect Doctor."""

import typer
from rich.console import Console

from prefect_doctor.cli.commands import analyze, config

# Create the main app
app = typer.Typer(
    name="prefect-doctor",
    help="LLM-powered Prefect flow failure analysis and remediation.",
    no_args_is_help=True,
    rich_markup_mode="rich",
)

# Shared console for output
console = Console()

# Add command groups
app.add_typer(analyze.app, name="analyze", help="Analyze flow run failures")
app.add_typer(config.app, name="config", help="Configuration management")


@app.callback()
def main(
    verbose: bool = typer.Option(
        False,
        "--verbose",
        "-v",
        help="Enable verbose output",
    ),
):
    """Prefect Doctor - LLM-powered flow failure analysis."""
    if verbose:
        from prefect_doctor.config.logging import setup_logging

        setup_logging(level="DEBUG")


@app.command()
def version():
    """Show the version of Prefect Doctor."""
    from prefect_doctor import __version__

    console.print(f"Prefect Doctor v{__version__}")


if __name__ == "__main__":
    app()
