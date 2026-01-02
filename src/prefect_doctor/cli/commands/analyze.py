"""Analyze commands for Prefect Doctor CLI."""

import asyncio
from datetime import datetime, timezone
from typing import Annotated

import typer
from rich.console import Console
from rich.panel import Panel
from rich.progress import Progress, SpinnerColumn, TextColumn
from rich.table import Table
from rich.text import Text

from prefect_doctor.config.logging import get_logger
from prefect_doctor.core.models import AnalysisContext
from prefect_doctor.llm.response_models import AnalysisResult

app = typer.Typer(help="Analyze flow run failures")
console = Console()
logger = get_logger(__name__)


def format_result_rich(context: AnalysisContext, result: AnalysisResult) -> None:
    """Format and print the analysis result using rich."""
    # Severity colors
    severity_colors = {
        "critical": "red",
        "high": "orange1",
        "medium": "yellow",
        "low": "green",
    }
    color = severity_colors.get(result.severity.value, "white")

    # Header
    console.print()
    console.print(
        Panel(
            f"[bold]{context.flow_run.flow_name}[/bold] - {context.flow_run.name}",
            title="Flow Run Analysis",
            border_style=color,
        )
    )

    # Summary section
    console.print()
    console.print(f"[bold]Severity:[/bold] [{color}]{result.severity.value.upper()}[/{color}]")
    console.print(
        f"[bold]Category:[/bold] {result.error_category.value.replace('_', ' ').title()}"
    )
    console.print(f"[bold]Confidence:[/bold] {result.confidence_score:.0%}")

    # Root cause
    console.print()
    console.print("[bold underline]Root Cause[/bold underline]")
    console.print(f"[bold]{result.root_cause.summary}[/bold]")
    console.print()
    console.print(result.root_cause.detailed_explanation)

    # Evidence
    if result.root_cause.evidence:
        console.print()
        console.print("[bold]Evidence:[/bold]")
        for evidence in result.root_cause.evidence:
            console.print(f"  [dim]•[/dim] [yellow]{evidence}[/yellow]")

    # Affected components
    if result.affected_components:
        console.print()
        console.print("[bold underline]Affected Components[/bold underline]")
        for component in result.affected_components:
            console.print(f"  • {component}")

    # Remediations
    console.print()
    console.print("[bold underline]Recommended Remediations[/bold underline]")
    for remediation in sorted(result.remediations, key=lambda r: r.priority):
        priority_colors = {1: "red", 2: "orange1", 3: "yellow", 4: "cyan", 5: "dim"}
        p_color = priority_colors.get(remediation.priority, "white")
        console.print()
        console.print(
            f"[{p_color}][Priority {remediation.priority}][/{p_color}] "
            f"{remediation.action} [dim]({remediation.complexity})[/dim]"
        )
        if remediation.code_example:
            console.print()
            console.print(Panel(remediation.code_example, border_style="dim"))

    # Prevention suggestions
    if result.prevention_suggestions:
        console.print()
        console.print("[bold underline]Prevention Suggestions[/bold underline]")
        for suggestion in result.prevention_suggestions:
            console.print(f"  • {suggestion}")

    # Flow run details
    console.print()
    table = Table(title="Flow Run Details", show_header=False, box=None)
    table.add_column("Key", style="bold")
    table.add_column("Value")
    table.add_row("Flow Run ID", context.flow_run.id)
    table.add_row("Deployment", context.flow_run.deployment_name or "N/A (ad-hoc)")
    table.add_row("State", context.flow_run.state)
    table.add_row(
        "Duration",
        f"{context.flow_run.total_run_time:.2f}s"
        if context.flow_run.total_run_time
        else "N/A",
    )
    table.add_row(
        "Tags", ", ".join(context.flow_run.tags) if context.flow_run.tags else "None"
    )
    console.print(table)

    # Analysis notes
    if result.analysis_notes:
        console.print()
        console.print("[bold]Notes:[/bold]", result.analysis_notes)

    console.print()


def format_result_json(context: AnalysisContext, result: AnalysisResult) -> None:
    """Output the analysis result as JSON."""
    import json

    output = {
        "flow_run": context.flow_run.model_dump(mode="json"),
        "analysis": result.model_dump(mode="json"),
    }
    console.print(json.dumps(output, indent=2, default=str))


@app.command("run")
def analyze_run(
    flow_run_id: Annotated[str, typer.Argument(help="Flow run ID to analyze")],
    send_email: Annotated[
        bool,
        typer.Option("--email", "-e", help="Send email notification"),
    ] = False,
    recipients: Annotated[
        list[str] | None,
        typer.Option("--to", "-t", help="Email recipients (can be used multiple times)"),
    ] = None,
    output_format: Annotated[
        str,
        typer.Option("--format", "-f", help="Output format: rich, json"),
    ] = "rich",
    config_file: Annotated[
        str | None,
        typer.Option("--config", "-c", help="Path to config file"),
    ] = None,
):
    """Analyze a specific flow run failure."""
    asyncio.run(
        _analyze_run(flow_run_id, send_email, recipients, output_format, config_file)
    )


async def _analyze_run(
    flow_run_id: str,
    send_email: bool,
    recipients: list[str] | None,
    output_format: str,
    config_file: str | None,
) -> None:
    """Async implementation of analyze_run command."""
    from prefect_doctor.config.settings import Settings, clear_settings_cache
    from prefect_doctor.core.analyzer import FlowRunAnalyzer

    # Load settings
    clear_settings_cache()
    if config_file:
        settings = Settings.from_yaml(config_file)
    else:
        from prefect_doctor.config.settings import get_settings

        try:
            settings = get_settings()
        except Exception as e:
            console.print(f"[red]Configuration error:[/red] {e}")
            raise typer.Exit(1)

    analyzer = FlowRunAnalyzer(settings)

    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        console=console,
        transient=True,
    ) as progress:
        try:
            task = progress.add_task("Collecting flow run data...", total=None)
            context = await analyzer.collect_context(flow_run_id)

            progress.update(task, description="Analyzing with LLM...")
            result = await analyzer.analyze(context)

            if send_email:
                progress.update(task, description="Sending email notification...")
                await analyzer.send_notification(context, result, recipients)

            progress.update(task, description="Done!", completed=True)

        except Exception as e:
            console.print(f"[red]Error:[/red] {e}")
            raise typer.Exit(1)

    # Output results
    if output_format == "json":
        format_result_json(context, result)
    else:
        format_result_rich(context, result)


@app.command("recent")
def analyze_recent(
    deployment_name: Annotated[
        str | None,
        typer.Option("--deployment", "-d", help="Filter by deployment name"),
    ] = None,
    flow_name: Annotated[
        str | None,
        typer.Option("--flow", help="Filter by flow name"),
    ] = None,
    limit: Annotated[
        int,
        typer.Option("--limit", "-n", help="Number of recent failures to analyze"),
    ] = 1,
    send_email: Annotated[
        bool,
        typer.Option("--email", "-e", help="Send email notifications"),
    ] = False,
    recipients: Annotated[
        list[str] | None,
        typer.Option("--to", "-t", help="Email recipients"),
    ] = None,
):
    """Analyze recent flow run failures."""
    asyncio.run(
        _analyze_recent(deployment_name, flow_name, limit, send_email, recipients)
    )


async def _analyze_recent(
    deployment_name: str | None,
    flow_name: str | None,
    limit: int,
    send_email: bool,
    recipients: list[str] | None,
) -> None:
    """Async implementation of analyze_recent command."""
    from prefect_doctor.config.settings import get_settings
    from prefect_doctor.core.analyzer import FlowRunAnalyzer

    try:
        settings = get_settings()
    except Exception as e:
        console.print(f"[red]Configuration error:[/red] {e}")
        raise typer.Exit(1)

    analyzer = FlowRunAnalyzer(settings)

    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        console=console,
        transient=True,
    ) as progress:
        task = progress.add_task("Finding recent failures...", total=None)

        try:
            results = await analyzer.analyze_recent_failures(
                deployment_name=deployment_name,
                flow_name=flow_name,
                limit=limit,
                send_email=send_email,
                recipients=recipients,
            )
        except Exception as e:
            console.print(f"[red]Error:[/red] {e}")
            raise typer.Exit(1)

    if not results:
        console.print("[yellow]No recent failures found.[/yellow]")
        return

    console.print(f"[green]Analyzed {len(results)} failure(s)[/green]")

    for context, result in results:
        format_result_rich(context, result)
        console.print("\n" + "=" * 60 + "\n")


@app.command("watch")
def watch(
    deployment_name: Annotated[
        str | None,
        typer.Option("--deployment", "-d", help="Filter by deployment name"),
    ] = None,
    interval: Annotated[
        int,
        typer.Option("--interval", "-i", help="Poll interval in seconds"),
    ] = 60,
    send_email: Annotated[
        bool,
        typer.Option("--email", "-e", help="Send email notifications"),
    ] = True,
    recipients: Annotated[
        list[str] | None,
        typer.Option("--to", "-t", help="Email recipients"),
    ] = None,
):
    """Watch for new failures and analyze them automatically."""
    console.print(
        f"[bold blue]Watching for failures every {interval}s...[/bold blue]"
    )
    console.print("Press Ctrl+C to stop.\n")
    asyncio.run(_watch(deployment_name, interval, send_email, recipients))


async def _watch(
    deployment_name: str | None,
    interval: int,
    send_email: bool,
    recipients: list[str] | None,
) -> None:
    """Async implementation of watch command."""
    from prefect_doctor.config.settings import get_settings
    from prefect_doctor.core.analyzer import FlowRunAnalyzer

    try:
        settings = get_settings()
    except Exception as e:
        console.print(f"[red]Configuration error:[/red] {e}")
        raise typer.Exit(1)

    analyzer = FlowRunAnalyzer(settings)

    # Track analyzed flow runs to avoid duplicates
    analyzed_ids: set[str] = set()

    try:
        while True:
            # Find recent failures
            failures = await analyzer.collector.find_recent_failures(
                deployment_name=deployment_name,
                limit=10,
                since_hours=1,  # Only look at last hour
            )

            # Filter out already analyzed
            new_failures = [f for f in failures if f.id not in analyzed_ids]

            if new_failures:
                console.print(
                    f"[yellow]Found {len(new_failures)} new failure(s)[/yellow]"
                )

                for failure in new_failures:
                    try:
                        console.print(f"\nAnalyzing {failure.name}...")
                        context, result = await analyzer.analyze_flow_run(
                            flow_run_id=failure.id,
                            send_email=send_email,
                            recipients=recipients,
                        )
                        analyzed_ids.add(failure.id)
                        format_result_rich(context, result)
                    except Exception as e:
                        console.print(f"[red]Error analyzing {failure.id}:[/red] {e}")

            # Wait for next poll
            await asyncio.sleep(interval)

    except KeyboardInterrupt:
        console.print("\n[yellow]Stopped watching.[/yellow]")
