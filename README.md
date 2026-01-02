# Prefect Doctor

LLM-powered Prefect flow failure analysis and remediation.

[![PyPI version](https://badge.fury.io/py/prefect-doctor.svg)](https://badge.fury.io/py/prefect-doctor)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/downloads/)

Prefect Doctor automatically analyzes failed Prefect flow runs using LLMs (OpenAI or Azure OpenAI) and provides:

- **Root cause analysis** with supporting evidence from logs
- **Severity classification** (critical, high, medium, low)
- **Error categorization** (infrastructure, data, code, configuration, etc.)
- **Prioritized remediation steps** with code examples
- **Prevention suggestions** for future runs
- **Email notifications** with detailed analysis reports

## Installation

```bash
pip install prefect-doctor
```

For development:

```bash
pip install prefect-doctor[dev]
```

## Quick Start

### 1. Configure Your Environment

Copy the example configuration files:

```bash
cp .env.example .env
cp config.example.yaml config.yaml
```

Edit `.env` with your API keys:

```bash
# Required: LLM provider
OPENAI_API_KEY=sk-your-api-key

# Required: Email (for notifications)
SMTP_HOST=smtp.gmail.com
SMTP_PORT=587
SMTP_USERNAME=your-email@gmail.com
SMTP_PASSWORD=your-app-password
SMTP_FROM_ADDRESS=alerts@yourdomain.com

# Optional: Prefect Cloud
PREFECT_API_KEY=pnu_your-key
PREFECT_API_URL=https://api.prefect.cloud/api/accounts/.../workspaces/...
```

### 2. Analyze a Failed Flow Run

```bash
# Analyze a specific flow run
prefect-doctor analyze run <flow-run-id>

# Analyze and send email notification
prefect-doctor analyze run <flow-run-id> --email

# Analyze with custom recipients
prefect-doctor analyze run <flow-run-id> --email --to oncall@company.com
```

### 3. Analyze Recent Failures

```bash
# Analyze the most recent failure
prefect-doctor analyze recent

# Analyze recent failures for a specific deployment
prefect-doctor analyze recent --deployment my-deployment --limit 5

# Watch for new failures (polling mode)
prefect-doctor analyze watch --interval 60 --email
```

## Configuration

Prefect Doctor can be configured via environment variables, a YAML config file, or both.

### Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `LLM_PROVIDER` | LLM provider (`openai` or `azure_openai`) | `openai` |
| `OPENAI_API_KEY` | OpenAI API key | - |
| `OPENAI_MODEL` | OpenAI model | `gpt-4o` |
| `AZURE_OPENAI_API_KEY` | Azure OpenAI API key | - |
| `AZURE_OPENAI_ENDPOINT` | Azure OpenAI endpoint URL | - |
| `AZURE_OPENAI_DEPLOYMENT_NAME` | Azure deployment name | - |
| `EMAIL_PROVIDER` | Email provider (`smtp` or `sendgrid`) | `smtp` |
| `SMTP_HOST` | SMTP server host | - |
| `SMTP_PORT` | SMTP server port | `587` |
| `SMTP_USERNAME` | SMTP username | - |
| `SMTP_PASSWORD` | SMTP password | - |
| `SMTP_FROM_ADDRESS` | From email address | - |
| `DEFAULT_RECIPIENTS` | Comma-separated email recipients | - |
| `PREFECT_API_URL` | Prefect API URL | - |
| `PREFECT_API_KEY` | Prefect Cloud API key | - |
| `MAX_LOG_LINES` | Max log lines to analyze | `500` |

### YAML Configuration

See `config.example.yaml` for a complete example:

```yaml
llm_provider: openai
email_provider: smtp

default_recipients:
  - oncall@company.com

openai:
  model: gpt-4o
  temperature: 0.1

smtp:
  host: smtp.gmail.com
  port: 587
  use_tls: true
  from_address: alerts@yourdomain.com
```

## CLI Reference

### `prefect-doctor analyze run`

Analyze a specific flow run by ID.

```bash
prefect-doctor analyze run <flow-run-id> [OPTIONS]

Options:
  -e, --email              Send email notification
  -t, --to TEXT            Email recipients (can be used multiple times)
  -f, --format TEXT        Output format: rich, json, markdown [default: rich]
  -c, --config PATH        Path to config file
```

### `prefect-doctor analyze recent`

Analyze recent flow run failures.

```bash
prefect-doctor analyze recent [OPTIONS]

Options:
  -d, --deployment TEXT    Filter by deployment name
  --flow TEXT              Filter by flow name
  -n, --limit INTEGER      Number of failures to analyze [default: 1]
  -e, --email              Send email notification
```

### `prefect-doctor analyze watch`

Watch for new failures and analyze them automatically.

```bash
prefect-doctor analyze watch [OPTIONS]

Options:
  -d, --deployment TEXT    Filter by deployment name
  -i, --interval INTEGER   Poll interval in seconds [default: 60]
  -e, --email              Send email notifications [default: True]
```

### `prefect-doctor config`

Configuration management commands.

```bash
# Validate configuration
prefect-doctor config validate

# Show current configuration (secrets redacted)
prefect-doctor config show
```

## Analysis Output

Prefect Doctor provides structured analysis including:

### Error Categories

- **infrastructure** - Worker issues, resource exhaustion, container problems
- **data** - Missing/invalid input data, schema mismatches
- **code** - Logic errors, unhandled exceptions, import failures
- **configuration** - Missing environment variables, wrong parameters
- **dependency** - Package version conflicts, missing dependencies
- **timeout** - Long-running tasks, deadlocks
- **permission** - Authentication failures, insufficient permissions
- **network** - API failures, connection timeouts, DNS issues

### Severity Levels

- **critical** - System down, data loss risk, immediate action required
- **high** - Major functionality broken, affects many users
- **medium** - Partial functionality affected, workaround available
- **low** - Minor issue, cosmetic, low impact

### Example Output

```
Flow Run Analysis: etl-pipeline-run-1
================================================================================

Severity: HIGH
Category: DATA

Root Cause:
  Missing 'user_id' field in input data from source system.
  The process-users task failed when attempting to access the 'user_id'
  field which was not present in 42 records.

Evidence:
  - KeyError: 'user_id' - Record at index 42 missing required field
  - Some records missing expected fields

Remediations:
  1. [Priority 1 - Easy] Add data validation before processing
     if 'user_id' not in record:
         logger.warning(f"Skipping record {idx}: missing user_id")
         continue

  2. [Priority 2 - Medium] Add schema validation at data ingestion
     Use pydantic or pandera to validate incoming data schema

Prevention:
  - Add data quality checks in the source system
  - Implement dead-letter queue for malformed records
  - Add monitoring alerts for data quality metrics

Confidence: 85%
```

## Using with Azure OpenAI

To use Azure OpenAI instead of OpenAI:

```bash
# .env
LLM_PROVIDER=azure_openai
AZURE_OPENAI_API_KEY=your-azure-key
AZURE_OPENAI_ENDPOINT=https://your-resource.openai.azure.com/
AZURE_OPENAI_DEPLOYMENT_NAME=gpt-4o
```

Or in `config.yaml`:

```yaml
llm_provider: azure_openai

azure_openai:
  endpoint: https://your-resource.openai.azure.com/
  deployment_name: gpt-4o
  api_version: "2024-08-01-preview"
```

## Contributing

Contributions are welcome! Please see [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines.

## License

Apache License 2.0 - see [LICENSE](LICENSE) for details.
