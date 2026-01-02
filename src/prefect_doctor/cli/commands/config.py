"""Configuration management commands for Prefect Doctor CLI."""

import asyncio
from pathlib import Path
from typing import Annotated

import typer
from rich.console import Console
from rich.table import Table

app = typer.Typer(help="Configuration management")
console = Console()


@app.command("validate")
def validate(
    config_file: Annotated[
        str | None,
        typer.Option("--config", "-c", help="Path to config file"),
    ] = None,
):
    """Validate configuration file and environment."""
    from prefect_doctor.config.settings import Settings, clear_settings_cache

    clear_settings_cache()

    try:
        if config_file:
            settings = Settings.from_yaml(config_file)
            console.print(f"[green]Configuration file '{config_file}' is valid![/green]")
        else:
            # Check if config.yaml exists
            if Path("config.yaml").exists():
                settings = Settings.from_yaml("config.yaml")
                console.print("[green]Configuration file 'config.yaml' is valid![/green]")
            else:
                from prefect_doctor.config.settings import get_settings

                settings = get_settings()
                console.print(
                    "[green]Configuration from environment variables is valid![/green]"
                )

        # Show configuration summary
        console.print()
        console.print("[bold]Configuration Summary:[/bold]")
        console.print(f"  LLM Provider: {settings.llm_provider.value}")
        console.print(f"  Email Provider: {settings.email_provider.value}")
        console.print(f"  Default Recipients: {len(settings.default_recipients)}")

    except FileNotFoundError as e:
        console.print(f"[red]Configuration file not found:[/red] {e}")
        raise typer.Exit(1)

    except Exception as e:
        console.print(f"[red]Configuration error:[/red] {e}")
        raise typer.Exit(1)


@app.command("show")
def show():
    """Show current configuration (secrets redacted)."""
    from prefect_doctor.config.settings import clear_settings_cache

    clear_settings_cache()

    try:
        from prefect_doctor.config.settings import get_settings

        settings = get_settings()
    except Exception as e:
        console.print(f"[red]Configuration error:[/red] {e}")
        console.print("\n[yellow]Tip: Run 'prefect-doctor config validate' for details.[/yellow]")
        raise typer.Exit(1)

    table = Table(title="Current Configuration")
    table.add_column("Setting", style="cyan")
    table.add_column("Value", style="green")

    # General settings
    table.add_row("LLM Provider", settings.llm_provider.value)
    table.add_row("Email Provider", settings.email_provider.value)
    table.add_row(
        "Default Recipients",
        ", ".join(settings.default_recipients) if settings.default_recipients else "[dim]none[/dim]",
    )
    table.add_row("Max Log Lines", str(settings.max_log_lines))
    table.add_row("Include Source Code", str(settings.include_source_code))
    table.add_row("Include Successful Comparison", str(settings.include_successful_comparison))

    # LLM settings
    table.add_row("", "")  # Spacer
    table.add_row("[bold]LLM Settings[/bold]", "")
    if settings.llm_provider.value == "openai":
        table.add_row("  Model", settings.openai.model)
        table.add_row("  Temperature", str(settings.openai.temperature))
        table.add_row(
            "  API Key",
            "[dim]****" + settings.openai.api_key.get_secret_value()[-4:] + "[/dim]"
            if settings.openai.api_key.get_secret_value()
            else "[red]not set[/red]",
        )
    else:
        table.add_row("  Endpoint", settings.azure_openai.endpoint or "[red]not set[/red]")
        table.add_row("  Deployment", settings.azure_openai.deployment_name or "[red]not set[/red]")
        table.add_row(
            "  API Key",
            "[dim]****" + settings.azure_openai.api_key.get_secret_value()[-4:] + "[/dim]"
            if settings.azure_openai.api_key.get_secret_value()
            else "[red]not set[/red]",
        )

    # Email settings
    table.add_row("", "")  # Spacer
    table.add_row("[bold]Email Settings[/bold]", "")
    if settings.email_provider.value == "smtp":
        table.add_row("  Host", settings.smtp.host or "[red]not set[/red]")
        table.add_row("  Port", str(settings.smtp.port))
        table.add_row("  From Address", settings.smtp.from_address or "[red]not set[/red]")
        table.add_row("  Use TLS", str(settings.smtp.use_tls))
        table.add_row(
            "  Username",
            settings.smtp.username or "[dim]not set[/dim]",
        )
    else:
        table.add_row("  From Address", settings.sendgrid.from_address or "[red]not set[/red]")

    # Prefect settings
    table.add_row("", "")  # Spacer
    table.add_row("[bold]Prefect Settings[/bold]", "")
    table.add_row(
        "  API URL",
        settings.prefect.api_url or "[dim]default (PREFECT_API_URL)[/dim]",
    )
    table.add_row(
        "  API Key",
        "[dim]****" + settings.prefect.api_key.get_secret_value()[-4:] + "[/dim]"
        if settings.prefect.api_key and settings.prefect.api_key.get_secret_value()
        else "[dim]not set (local)[/dim]",
    )

    console.print(table)


@app.command("check")
def check():
    """Check connectivity to all services."""
    asyncio.run(_check())


async def _check() -> None:
    """Async implementation of check command."""
    from prefect_doctor.config.settings import get_settings
    from prefect_doctor.core.analyzer import FlowRunAnalyzer

    try:
        settings = get_settings()
    except Exception as e:
        console.print(f"[red]Configuration error:[/red] {e}")
        raise typer.Exit(1)

    console.print("[bold]Checking service connectivity...[/bold]\n")

    analyzer = FlowRunAnalyzer(settings)
    results = await analyzer.health_check()

    table = Table(show_header=True)
    table.add_column("Service", style="cyan")
    table.add_column("Status")

    for service, healthy in results.items():
        status = "[green]Connected[/green]" if healthy else "[red]Failed[/red]"
        table.add_row(service.title(), status)

    console.print(table)

    # Overall status
    all_healthy = all(results.values())
    if all_healthy:
        console.print("\n[green]All services are healthy![/green]")
    else:
        console.print("\n[yellow]Some services are not reachable.[/yellow]")
        console.print("Check your configuration and network connectivity.")
        raise typer.Exit(1)


@app.command("init")
def init(
    output: Annotated[
        str,
        typer.Option("--output", "-o", help="Output file path"),
    ] = "config.yaml",
    force: Annotated[
        bool,
        typer.Option("--force", "-f", help="Overwrite existing file"),
    ] = False,
):
    """Generate a sample configuration file."""
    import shutil
    from importlib.resources import files

    output_path = Path(output)

    if output_path.exists() and not force:
        console.print(
            f"[yellow]File '{output}' already exists. Use --force to overwrite.[/yellow]"
        )
        raise typer.Exit(1)

    # Copy from package resources
    try:
        # Try to find config.example.yaml in package or current directory
        example_locations = [
            Path(__file__).parent.parent.parent.parent.parent / "config.example.yaml",
            Path("config.example.yaml"),
        ]

        source = None
        for loc in example_locations:
            if loc.exists():
                source = loc
                break

        if source:
            shutil.copy(source, output_path)
            console.print(f"[green]Created '{output}' from example.[/green]")
        else:
            # Generate a basic config
            config_content = """# Prefect Doctor Configuration
# See documentation for all options: https://github.com/chrismannina/prefect-doctor

llm_provider: openai  # or azure_openai
email_provider: smtp  # or sendgrid

default_recipients:
  - your-email@company.com

openai:
  model: gpt-4o
  temperature: 0.1

smtp:
  host: smtp.gmail.com
  port: 587
  use_tls: true
  from_address: alerts@yourdomain.com
"""
            output_path.write_text(config_content)
            console.print(f"[green]Created '{output}' with default settings.[/green]")

        console.print("\n[yellow]Remember to:[/yellow]")
        console.print("  1. Set your API keys in environment variables or .env file")
        console.print("  2. Update email settings with your SMTP server details")
        console.print("  3. Add your email recipients")

    except Exception as e:
        console.print(f"[red]Error creating config file:[/red] {e}")
        raise typer.Exit(1)
