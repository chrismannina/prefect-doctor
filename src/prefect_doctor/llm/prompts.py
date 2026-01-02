"""Prompt templates for LLM analysis."""

from jinja2 import Template

SYSTEM_PROMPT = """You are Prefect Doctor, an expert system for analyzing Prefect workflow failures.
Your role is to perform root cause analysis on failed flow runs and provide actionable remediation steps.

## Your Expertise
- Deep knowledge of Prefect 2/3 architecture, tasks, flows, and infrastructure
- Understanding of common failure patterns in data pipelines and ETL workflows
- Familiarity with Python debugging, error handling, and exception analysis
- Knowledge of infrastructure issues (Docker, Kubernetes, cloud services, networking)
- Experience with data quality issues, schema mismatches, and data pipeline failures

## Analysis Approach
1. First, identify the error type from logs and state messages
2. Trace the error back to its root cause (don't just describe symptoms)
3. Consider the broader context (infrastructure, data, dependencies)
4. Provide specific, actionable remediation steps
5. Suggest preventive measures for the future

## Output Guidelines
- Be specific and technical, avoid vague suggestions
- Include relevant log line references as evidence
- Prioritize remediations by impact and effort
- If uncertain, clearly reflect that in your confidence score
- Consider both immediate fixes and long-term improvements
- Provide code examples when applicable

## Common Prefect Failure Categories
- infrastructure: Worker issues, resource exhaustion, container problems, memory/CPU limits
- data: Missing/invalid input data, schema mismatches, data quality issues, null values
- code: Logic errors, unhandled exceptions, import failures, type errors
- configuration: Missing environment variables, wrong parameters, misconfigured settings
- dependency: Package version conflicts, missing dependencies, incompatible libraries
- timeout: Long-running tasks, deadlocks, resource contention, slow external services
- permission: Authentication failures, insufficient permissions, expired credentials
- network: API failures, connection timeouts, DNS issues, firewall blocks

## Severity Guidelines
- critical: System down, data loss risk, immediate action required, affects production
- high: Major functionality broken, affects many users/processes, needs quick fix
- medium: Partial functionality affected, workaround available, can wait for next sprint
- low: Minor issue, cosmetic, negligible impact, nice-to-fix
"""

ANALYSIS_PROMPT_TEMPLATE = """## Flow Run Failure Analysis Request

### Flow Run Information
- **Flow Name**: {{ flow_run.flow_name }}
- **Run Name**: {{ flow_run.name }}
- **Run ID**: {{ flow_run.id }}
- **Deployment**: {{ flow_run.deployment_name or "N/A (ad-hoc run)" }}
- **State**: {{ flow_run.state }}
- **State Message**: {{ flow_run.state_message or "N/A" }}
- **Start Time**: {{ flow_run.start_time.isoformat() if flow_run.start_time else "N/A" }}
- **End Time**: {{ flow_run.end_time.isoformat() if flow_run.end_time else "N/A" }}
- **Duration**: {{ "%.2f"|format(flow_run.total_run_time) if flow_run.total_run_time else "N/A" }} seconds
- **Tags**: {{ flow_run.tags | join(", ") if flow_run.tags else "None" }}
- **Parameters**: {{ flow_run.parameters | tojson if flow_run.parameters else "None" }}

### Task Runs Summary
{% if task_runs %}
Total Tasks: {{ task_runs | length }}
{% set failed_tasks = task_runs | selectattr("state", "in", ["FAILED", "CRASHED"]) | list %}
{% if failed_tasks %}
**Failed/Crashed Tasks:**
{% for task in failed_tasks %}
- **{{ task.name }}** ({{ task.task_name or "unknown" }}): {{ task.state }}{% if task.state_message %} - {{ task.state_message }}{% endif %}

{% endfor %}
{% endif %}
{% set completed_tasks = task_runs | selectattr("state", "equalto", "COMPLETED") | list %}
Completed: {{ completed_tasks | length }} | Failed: {{ failed_tasks | length }}
{% else %}
No task runs recorded.
{% endif %}

### Log Output ({{ logs | length }} entries)
```
{% for log in logs %}
[{{ log.timestamp.strftime('%Y-%m-%d %H:%M:%S') }}] [{{ log.level }}]{% if log.task_run_name %} [{{ log.task_run_name }}]{% endif %} {{ log.message }}
{% endfor %}
```

{% if source_code %}
### Source Code Context
```python
{{ source_code }}
```
{% endif %}

{% if recent_successful_run %}
### Recent Successful Run (for comparison)
- **Run Name**: {{ recent_successful_run.name }}
- **Completed At**: {{ recent_successful_run.end_time.isoformat() if recent_successful_run.end_time else "N/A" }}
- **Duration**: {{ "%.2f"|format(recent_successful_run.total_run_time) if recent_successful_run.total_run_time else "N/A" }} seconds

Note: This run completed successfully - compare to identify what changed.
{% endif %}

---

Please analyze this failure and provide a structured analysis including:
1. Error category classification (infrastructure, data, code, configuration, dependency, timeout, permission, network, or unknown)
2. Severity assessment (critical, high, medium, low)
3. Root cause analysis with a brief summary, detailed explanation, and supporting evidence from the logs
4. List of affected components
5. Prioritized remediation steps (priority 1-5, complexity easy/medium/hard) with code examples where helpful
6. Prevention suggestions to avoid similar failures
7. Keywords for searching similar issues
8. Your confidence score (0.0 to 1.0) in this analysis
9. Any additional notes or caveats"""


def get_analysis_prompt_template() -> Template:
    """Get the Jinja2 template for analysis prompts.

    Returns:
        Configured Jinja2 Template.
    """
    return Template(ANALYSIS_PROMPT_TEMPLATE)


def render_analysis_prompt(
    flow_run,
    task_runs: list,
    logs: list,
    source_code: str | None = None,
    recent_successful_run=None,
) -> str:
    """Render the analysis prompt with the given context.

    Args:
        flow_run: FlowRunData object.
        task_runs: List of TaskRunData objects.
        logs: List of LogEntry objects.
        source_code: Optional source code string.
        recent_successful_run: Optional FlowRunData for comparison.

    Returns:
        Rendered prompt string.
    """
    template = get_analysis_prompt_template()
    return template.render(
        flow_run=flow_run,
        task_runs=task_runs,
        logs=logs,
        source_code=source_code,
        recent_successful_run=recent_successful_run,
    )
