# Contributing to Prefect Doctor

Thank you for your interest in contributing to Prefect Doctor! This document provides guidelines and instructions for contributing.

## Development Setup

### Prerequisites

- Python 3.10 or higher
- Git
- A Prefect server (local or Cloud) for testing

### Setting Up Your Development Environment

1. **Clone the repository**

```bash
git clone https://github.com/chrismannina/prefect-doctor.git
cd prefect-doctor
```

2. **Create a virtual environment**

```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

3. **Install development dependencies**

```bash
pip install -e ".[dev]"
```

4. **Set up pre-commit hooks**

```bash
pre-commit install
```

5. **Copy the example configuration**

```bash
cp .env.example .env
cp config.example.yaml config.yaml
```

Edit these files with your API keys for testing.

## Running Tests

```bash
# Run all tests
pytest

# Run with coverage
pytest --cov=prefect_doctor --cov-report=html

# Run specific test file
pytest tests/unit/test_models.py

# Run tests matching a pattern
pytest -k "test_create"
```

## Code Style

We use the following tools to maintain code quality:

- **Ruff** for linting and formatting
- **MyPy** for type checking

```bash
# Run linting
ruff check src tests

# Run formatting
ruff format src tests

# Run type checking
mypy src
```

## Making Changes

### Branch Naming

Use descriptive branch names:

- `feature/add-sendgrid-support`
- `fix/email-template-encoding`
- `docs/update-readme`

### Commit Messages

Write clear, concise commit messages:

- Use the present tense ("Add feature" not "Added feature")
- Use the imperative mood ("Move cursor to..." not "Moves cursor to...")
- Limit the first line to 72 characters
- Reference issues and pull requests when relevant

Example:
```
Add SendGrid email provider support

- Implement SendGridProvider class
- Add configuration options for SendGrid
- Update documentation with SendGrid setup instructions

Fixes #123
```

### Pull Request Process

1. **Create a feature branch** from `main`
2. **Make your changes** with appropriate tests
3. **Ensure all tests pass** and code style checks pass
4. **Update documentation** if needed
5. **Submit a pull request** with a clear description

### Pull Request Template

When submitting a PR, please include:

- **Summary**: Brief description of changes
- **Motivation**: Why these changes are needed
- **Test Plan**: How you tested the changes
- **Screenshots**: If applicable (especially for CLI output changes)

## Adding New Features

### Adding a New LLM Provider

1. Create a new file in `src/prefect_doctor/llm/`
2. Implement the `LLMProvider` abstract base class
3. Add configuration options to `settings.py`
4. Update the provider factory in `analyzer.py`
5. Add tests in `tests/unit/test_llm_providers.py`
6. Update documentation

### Adding a New Email Provider

1. Create a new file in `src/prefect_doctor/email/`
2. Implement the `EmailProvider` abstract base class
3. Add configuration options to `settings.py`
4. Update the provider factory in `analyzer.py`
5. Add tests
6. Update documentation

## Documentation

- Keep the README up to date with any user-facing changes
- Add docstrings to all public functions and classes
- Use Google-style docstrings

Example:
```python
def analyze_flow_run(self, flow_run_id: str) -> AnalysisResult:
    """Analyze a failed flow run.

    Args:
        flow_run_id: The UUID of the flow run to analyze.

    Returns:
        AnalysisResult containing the analysis details.

    Raises:
        FlowRunNotFoundError: If the flow run doesn't exist.
        LLMAnalysisError: If the analysis fails.
    """
```

## Reporting Issues

When reporting issues, please include:

- Python version
- Prefect version
- Prefect Doctor version
- Operating system
- Steps to reproduce
- Expected behavior
- Actual behavior
- Error messages and stack traces

## Code of Conduct

- Be respectful and inclusive
- Welcome newcomers
- Focus on constructive feedback
- Assume good intentions

## Questions?

Feel free to open an issue with the "question" label if you need help or clarification.

Thank you for contributing!
